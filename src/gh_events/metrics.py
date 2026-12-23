"""Measure Spark actions: wall time plus stage, task and SQL metrics from the Spark UI REST API.

Every measured block runs under its own job group. Afterwards the collector asks the REST API
(`/api/v1/applications/<app>/...`) for the jobs in that group, their stages, task-time quantiles
for each stage, and the SQL plan metrics (join operators, files and bytes scanned). The same
numbers the Spark UI shows, saved as JSON so they can be diffed between runs.

If the UI is disabled (unit tests can do this) only wall time is recorded.
"""

from __future__ import annotations

import json
import re
import statistics
import time
import urllib.error
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_SIZE_UNITS = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "TiB": 1024**4}
_NUMBER = re.compile(r"^-?[\d,]+(?:\.\d+)?$")
_SIZE = re.compile(r"^(-?[\d,]+(?:\.\d+)?)\s*(B|KiB|MiB|GiB|TiB)$")
_DURATION = re.compile(r"^(-?[\d,]+(?:\.\d+)?)\s*(ms|s|m|h)$")
_DURATION_MS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}

# SQL metrics worth keeping, by plan node name.
_SCAN_METRICS = ("number of files read", "size of files read", "number of partitions read", "number of output rows")
_JOIN_NODES = ("SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin")
_JOIN_RE = re.compile(r"\b(" + "|".join(_JOIN_NODES) + r")\b")


def parse_metric_value(value: str) -> float | None:
    """Parse a Spark SQL metric string ("24", "1.5 GiB", "3.2 s", or "total (min, med, max)\\n12 MiB (...)").

    Sizes become bytes and durations milliseconds. For aggregated metrics the total is returned.
    """
    text = value.strip()
    if text.startswith("total"):
        lines = text.split("\n", 1)
        if len(lines) < 2:
            return None
        text = lines[1].split("(")[0].strip()
    if _NUMBER.match(text):
        return float(text.replace(",", ""))
    if m := _SIZE.match(text):
        return float(m[1].replace(",", "")) * _SIZE_UNITS[m[2]]
    if m := _DURATION.match(text):
        return float(m[1].replace(",", "")) * _DURATION_MS[m[2]]
    return None


def _extract_joins_from_plan_description(plan_desc: str) -> list[str]:
    """Fallback for AQE plans where join operators are omitted from `/sql` `nodes`."""
    section = plan_desc.split("== Physical Plan ==", 1)[-1]
    if "isFinalPlan=true" in section:
        # Take the final executed section when both initial and final AQE plans appear.
        idx = section.rfind("AdaptiveSparkPlan isFinalPlan=true")
        if idx != -1:
            section = section[idx:]
    return _JOIN_RE.findall(section)


def summarise_sql(executions: list[dict]) -> dict:
    """Pull join strategies and scan metrics out of `/sql?details=true` entries."""
    joins: list[str] = []
    scans: list[dict] = []
    skew: dict[str, float] = {}
    for execution in executions:
        exec_joins: list[str] = []
        for node in execution.get("nodes", []):
            name = node.get("nodeName", "")
            for join_name in _JOIN_NODES:
                if join_name in name:
                    exec_joins.append(join_name)
            # AQEShuffleRead reports how many skewed partitions it split, and into how many reads.
            for metric in node.get("metrics", []):
                if "skew" in metric["name"]:
                    value = parse_metric_value(metric["value"]) or 0.0
                    skew[metric["name"]] = skew.get(metric["name"], 0.0) + value
            if name.startswith("Scan "):
                metrics = {m["name"]: parse_metric_value(m["value"]) for m in node.get("metrics", [])}
                scans.append({"node": name, **{k: metrics.get(k) for k in _SCAN_METRICS if k in metrics}})
        if not exec_joins and isinstance(execution.get("planDescription"), str):
            exec_joins = _extract_joins_from_plan_description(execution["planDescription"])
        joins.extend(exec_joins)
    return {
        "join_operators": sorted(set(joins)),
        "files_read": _sum(scans, "number of files read"),
        "bytes_read": _sum(scans, "size of files read"),
        "partitions_read": _sum(scans, "number of partitions read"),
        "aqe_skew": skew,
        "scans": scans,
    }


def _sum(rows: list[dict], key: str) -> float | None:
    values = [r[key] for r in rows if r.get(key) is not None]
    return sum(values) if values else None


def summarise_stages(stages: list[dict]) -> dict:
    """Totals across the stages one measured block ran, and the stage with the most shuffle input."""
    done = [s for s in stages if s.get("status") == "COMPLETE"]
    totals = {
        "stages": len(done),
        "tasks": sum(s.get("numCompleteTasks", 0) for s in done),
        "executor_run_ms": sum(s.get("executorRunTime", 0) for s in done),
        "input_bytes": sum(s.get("inputBytes", 0) for s in done),
        "output_bytes": sum(s.get("outputBytes", 0) for s in done),
        "shuffle_read_bytes": sum(s.get("shuffleReadBytes", 0) for s in done),
        "shuffle_write_bytes": sum(s.get("shuffleWriteBytes", 0) for s in done),
        "spill_disk_bytes": sum(s.get("diskBytesSpilled", 0) for s in done),
    }
    heaviest = max(done, key=lambda s: s.get("shuffleReadBytes", 0), default=None)
    if heaviest and heaviest.get("shuffleReadBytes", 0) > 0:
        totals["heaviest_shuffle_stage"] = _stage_view(heaviest)
    totals["per_stage"] = [_stage_view(s) for s in done]
    return totals


def _stage_view(stage: dict) -> dict:
    view = {
        "stage_id": stage.get("stageId"),
        "name": (stage.get("name") or "")[:80],
        "tasks": stage.get("numCompleteTasks"),
        "executor_run_ms": stage.get("executorRunTime"),
        "shuffle_read_bytes": stage.get("shuffleReadBytes"),
        "shuffle_write_bytes": stage.get("shuffleWriteBytes"),
    }
    quantiles = stage.get("_task_quantiles")
    if quantiles:
        view.update(quantiles)
    return view


def task_quantiles(summary: dict) -> dict:
    """Turn a `/taskSummary?quantiles=0.5,0.9,1.0` response into p50/p90/max task run time and a skew ratio."""
    run = summary.get("executorRunTime") or []
    if len(run) != 3:
        return {}
    p50, p90, p100 = run
    return {
        "task_ms_p50": p50,
        "task_ms_p90": p90,
        "task_ms_max": p100,
        "skew_ratio_max_over_p50": round(p100 / p50, 2) if p50 else None,
    }


class SparkMetrics:
    """Reads metrics for one job group from the Spark UI REST API."""

    def __init__(self, spark) -> None:
        self.spark = spark
        sc = spark.sparkContext
        self.base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}" if sc.uiWebUrl else None

    def _get(self, path: str) -> Any:
        if not self.base:
            return None
        try:
            with urllib.request.urlopen(f"{self.base}{path}", timeout=30) as response:
                return json.load(response)
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
            return None

    def collect(self, group: str) -> dict:
        if not self.base:
            return {}
        jobs = self._wait_for_jobs(group)
        job_ids = {j["jobId"] for j in jobs}
        stage_ids = sorted({sid for j in jobs for sid in j.get("stageIds", [])})
        stages = []
        for sid in stage_ids:
            attempts = self._get(f"/stages/{sid}") or []
            for attempt in attempts:
                if attempt.get("status") != "COMPLETE":
                    continue
                summary = self._get(f"/stages/{sid}/{attempt['attemptId']}/taskSummary?quantiles=0.5,0.9,1.0")
                attempt["_task_quantiles"] = task_quantiles(summary or {})
                stages.append(attempt)
        executions = self._get("/sql?details=true&planDescription=true&offset=0&length=100000") or []
        mine = [
            e
            for e in executions
            if job_ids & set(e.get("successJobIds", []) + e.get("failedJobIds", []) + e.get("runningJobIds", []))
        ]
        return {"jobs": len(jobs), **summarise_stages(stages), "sql": summarise_sql(mine)}

    def _wait_for_jobs(self, group: str, timeout_s: float = 20.0) -> list[dict]:
        """The UI updates from an async listener bus; wait until the group's jobs are all finished."""
        deadline = time.monotonic() + timeout_s
        jobs: list[dict] = []
        while time.monotonic() < deadline:
            jobs = [j for j in (self._get("/jobs") or []) if j.get("jobGroup") == group]
            if jobs and all(j.get("status") in ("SUCCEEDED", "FAILED") for j in jobs):
                time.sleep(0.5)  # let the stage-completed events land too
                return jobs
            time.sleep(0.5)
        return jobs


@contextmanager
def measured(spark, label: str, sink: dict | None = None):
    """Run the block under job group `label`; fill `result` with wall time and Spark metrics."""
    sc = spark.sparkContext
    result: dict[str, Any] = {"label": label}
    sc.setJobGroup(label, label, interruptOnCancel=False)
    started = time.perf_counter()
    try:
        yield result
    finally:
        result["wall_s"] = round(time.perf_counter() - started, 3)
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        result.update(SparkMetrics(spark).collect(label))
        if sink is not None:
            sink[label] = result


def dir_stats(path: str | Path) -> dict:
    """File count and size distribution of a Parquet dataset on the local filesystem."""
    root = Path(path)
    sizes = sorted(p.stat().st_size for p in root.rglob("*.parquet")) if root.exists() else []
    partitions = {p.parent for p in root.rglob("*.parquet")} if root.exists() else set()
    if not sizes:
        return {"files": 0, "bytes": 0, "partitions": 0}
    return {
        "files": len(sizes),
        "bytes": sum(sizes),
        "partitions": len(partitions),
        "avg_file_mb": round(sum(sizes) / len(sizes) / 1e6, 3),
        "median_file_mb": round(statistics.median(sizes) / 1e6, 3),
        "max_file_mb": round(sizes[-1] / 1e6, 3),
        "files_under_1mb": sum(1 for s in sizes if s < 1_000_000),
    }
