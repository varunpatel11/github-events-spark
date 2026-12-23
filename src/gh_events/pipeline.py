"""Run bronze -> silver -> gold with data-quality gates, and record what each step cost."""

from __future__ import annotations

import json
import os
import platform
from datetime import datetime, timedelta
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from gh_events import gold
from gh_events.bronze import bronze_counts, write_bronze
from gh_events.config import LakePaths, is_hour_file, parse_file_name
from gh_events.metrics import dir_stats, measured
from gh_events.quality import bronze_checks, enforce, gold_checks, silver_checks
from gh_events.schema import RAW_EVENT_SCHEMA, diff_schema
from gh_events.silver import SILVER_PARTITIONS, deduplicate, flag_bots, flatten, write_partitioned
from gh_events.spark_session import runtime_info


def host_info() -> dict:
    mem_kb = None
    meminfo = Path("/proc/meminfo")
    if meminfo.exists():
        for line in meminfo.read_text().splitlines():
            if line.startswith("MemTotal:"):
                mem_kb = int(line.split()[1])
    return {
        "cpus": os.cpu_count(),
        "memory_gb": round(mem_kb / 1024 / 1024, 1) if mem_kb else None,
        "os": platform.platform(),
        "python": platform.python_version(),
        "github_run_id": os.environ.get("GITHUB_RUN_ID"),
        "github_sha": os.environ.get("GITHUB_SHA"),
        "runner": os.environ.get("RUNNER_NAME"),
        # GitHub-hosted runners export the image name as ImageOS (e.g. ubuntu24) and its version.
        "runner_os_image": os.environ.get("ImageOS"),  # noqa: SIM112
        "runner_image_version": os.environ.get("ImageVersion"),  # noqa: SIM112
    }


def requested_window(manifest: dict | None, raw_dir: Path) -> tuple[str, str] | None:
    """[first hour, last hour + 1) of the input files, as ISO strings."""
    names = [f["file"] for f in manifest["files"]] if manifest else [p.name for p in raw_dir.glob("*.json*")]
    slots = []
    for name in names:
        try:
            day, hour = parse_file_name(name)
        except ValueError:
            continue
        slots.append(datetime.fromisoformat(day) + timedelta(hours=hour))
    if not slots:
        return None
    return min(slots).isoformat(), (max(slots) + timedelta(hours=1)).isoformat()


def drift_probe(spark: SparkSession, raw_dir: Path, sampling_ratio: float = 0.05) -> dict:
    """Infer a schema from a sample of the first hour file and diff it against the declared schema."""
    files = sorted(p for p in raw_dir.iterdir() if is_hour_file(p.name))
    if not files:
        return {}
    inferred = (
        spark.read.option("samplingRatio", sampling_ratio).option("dropFieldIfAllNull", True).json(str(files[0])).schema
    )
    return {
        "probed_file": files[0].name,
        "sampling_ratio": sampling_ratio,
        **diff_schema(RAW_EVENT_SCHEMA.jsonValue(), inferred.jsonValue()),
    }


def run_pipeline(
    spark: SparkSession,
    raw_dir: Path,
    lake: LakePaths,
    manifest: dict | None = None,
    max_records_per_file: int = 2_000_000,
    max_corrupt_pct: float = 0.1,
    top_n: int = 100,
    report_path: Path | None = None,
) -> dict:
    steps: dict = {}
    checks = []
    report: dict = {
        "kind": "pipeline",
        "host": host_info(),
        "spark": runtime_info(spark),
        "steps": steps,
    }
    if manifest:
        report["dataset"] = {
            "start": manifest["start"],
            "hours": manifest["hours"],
            "files": len(manifest["files"]),
            "compressed_bytes": manifest["total_bytes"],
            "uncompressed_bytes": manifest["total_uncompressed_bytes"],
            "source_records": manifest["total_records"],
            "download_seconds": manifest.get("download_seconds"),
        }
    try:
        with measured(spark, "bronze_write", steps):
            write_bronze(spark, str(raw_dir), str(lake.bronze))
        steps["bronze_write"]["output"] = dir_stats(lake.bronze)

        bronze = spark.read.parquet(str(lake.bronze))
        with measured(spark, "bronze_counts", steps):
            counts = bronze_counts(bronze)
        report["bronze_counts"] = counts
        checks += bronze_checks(counts, manifest, max_corrupt_pct)
        enforce(checks)  # no point building silver on a bronze that lost rows

        with measured(spark, "silver_write", steps):
            # Persist deduped rows so flag_bots' high-volume self-join reads bronze once, not twice.
            deduped = deduplicate(flatten(bronze)).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                write_partitioned(
                    flag_bots(deduped),
                    str(lake.silver),
                    SILVER_PARTITIONS,
                    "compact",
                    max_records_per_file=max_records_per_file,
                )
            finally:
                deduped.unpersist()
        steps["silver_write"]["output"] = dir_stats(lake.silver)

        silver = spark.read.parquet(str(lake.silver))
        window = requested_window(manifest, raw_dir)
        with measured(spark, "silver_checks", steps):
            checks += silver_checks(silver, counts, window)
        enforce(checks)

        # Persist human events so all 5 gold tables + gold_checks share one scan of silver.
        human_events = gold.humans(silver).persist(StorageLevel.MEMORY_AND_DISK)
        tables = {}
        try:
            with measured(spark, "gold_write", steps):
                for name, build in gold.GOLD_TABLES.items():
                    df = build(human_events, top_n) if name == "top_repos" else build(human_events)
                    df.coalesce(1).write.mode("overwrite").parquet(str(lake.gold(name)))
            for name in gold.GOLD_TABLES:
                tables[name] = spark.read.parquet(str(lake.gold(name)))
            with measured(spark, "gold_checks", steps):
                silver_humans = human_events.count()
                checks += gold_checks(silver_humans, tables)
        finally:
            human_events.unpersist()
        report["row_counts"] = {
            "bronze": counts["rows"],
            "silver": silver.count(),
            "silver_humans": silver_humans,
            **{f"gold.{name}": df.count() for name, df in tables.items()},
        }
        report["gold_preview"] = preview(tables)
        with measured(spark, "drift_probe", steps):
            report["schema_drift"] = drift_probe(spark, raw_dir)
        enforce(checks)
        report["status"] = "passed"
    except Exception as exc:
        report["status"] = "failed"
        report["error"] = f"{type(exc).__name__}: {exc}"[:2000]
        raise
    finally:
        report["checks"] = [c.as_dict() for c in checks]
        if report_path:
            report_path.parent.mkdir(parents=True, exist_ok=True)
            report_path.write_text(json.dumps(report, indent=2, default=str))
    return report


def preview(tables: dict) -> dict:
    """A few rows of each gold table, so the report shows what the pipeline actually produced."""
    out = {
        "daily_activity": tables["daily_activity"].orderBy("event_date").limit(10),
        "pr_merge_latency": tables["pr_merge_latency"].orderBy("event_date").limit(10),
        "push_to_pr_funnel": tables["push_to_pr_funnel"].orderBy("event_date").limit(10),
        "top_repos_by_stars": tables["top_repos"]
        .where("stars_rank <= 5")
        .orderBy("event_date", "stars_rank", "repo_id")
        .select("event_date", "stars_rank", "repo_name", "stars", "forks")
        .limit(20),
    }
    return {name: [row.asDict() for row in df.collect()] for name, df in out.items()}
