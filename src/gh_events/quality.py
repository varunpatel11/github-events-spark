"""Data-quality checks. Each returns CheckResults; `enforce` raises if any error-severity check failed.

Reconciliation, end to end:
    manifest records (counted while downloading)  == bronze rows
    bronze rows == corrupt + rejected + duplicates + silver rows
    silver human rows == sum(gold.hourly_activity.events) == sum(gold.daily_activity.events)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class CheckResult:
    name: str
    passed: bool
    observed: Any
    expected: Any = None
    severity: str = "error"  # "error" fails the job; "warn" and "info" are reported only

    def as_dict(self) -> dict:
        return asdict(self)


class DataQualityError(RuntimeError):
    def __init__(self, failed: list[CheckResult]):
        self.failed = failed
        names = ", ".join(f"{c.name} (observed {c.observed}, expected {c.expected})" for c in failed)
        super().__init__(f"{len(failed)} data-quality check(s) failed: {names}")


def enforce(results: list[CheckResult]) -> None:
    failed = [r for r in results if not r.passed and r.severity == "error"]
    if failed:
        raise DataQualityError(failed)


def bronze_checks(counts: dict, manifest: dict | None, max_corrupt_pct: float = 0.1) -> list[CheckResult]:
    results = []
    if manifest is not None:
        results.append(
            CheckResult(
                "bronze_rows_match_source_records",
                counts["rows"] == manifest["total_records"],
                counts["rows"],
                manifest["total_records"],
            )
        )
        results.append(
            CheckResult(
                "bronze_has_every_source_file",
                counts["source_files"] == len(manifest["files"]),
                counts["source_files"],
                len(manifest["files"]),
            )
        )
    corrupt_pct = 100.0 * counts["corrupt_rows"] / counts["rows"] if counts["rows"] else 0.0
    results.append(
        CheckResult(
            "bronze_corrupt_pct", corrupt_pct <= max_corrupt_pct, round(corrupt_pct, 4), f"<= {max_corrupt_pct}"
        )
    )
    results.append(CheckResult("bronze_not_empty", counts["rows"] > 0, counts["rows"], "> 0"))
    return results


def silver_checks(silver: DataFrame, counts: dict, window: tuple[str, str] | None = None) -> list[CheckResult]:
    """Uniqueness, nulls, reconciliation with bronze, and (warn only) events outside the requested window."""
    required = ["event_id", "event_type", "created_at", "event_date", "event_hour", "actor_id", "repo_id"]
    aggs = [
        F.count(F.lit(1)).alias("rows"),
        F.count_distinct("event_id").alias("distinct_ids"),
        F.sum(F.col("is_bot").cast("int")).alias("bot_rows"),
        F.min("event_hour").alias("min_hour"),
        F.max("event_hour").alias("max_hour"),
        *[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in required],
    ]
    if window:
        start, end = window
        outside = (F.col("created_at") < F.lit(start).cast("timestamp")) | (
            F.col("created_at") >= F.lit(end).cast("timestamp")
        )
        aggs.append(F.sum(outside.cast("int")).alias("outside_window"))
    row = silver.agg(*aggs).first().asDict()
    rows = int(row["rows"])

    expected_rows = counts["rows"] - counts["corrupt_rows"] - counts["rejected_rows"] - counts["duplicate_rows"]
    results = [
        CheckResult("silver_event_id_unique", rows == row["distinct_ids"], row["distinct_ids"], rows),
        CheckResult("silver_reconciles_with_bronze", rows == expected_rows, rows, expected_rows),
        CheckResult(
            "silver_hour_in_range",
            0 <= row["min_hour"] <= row["max_hour"] <= 23,
            [row["min_hour"], row["max_hour"]],
            "[0, 23]",
        ),
    ]
    results += [CheckResult(f"silver_no_null_{c}", row[f"null_{c}"] == 0, row[f"null_{c}"], 0) for c in required]
    if window:
        outside_pct = 100.0 * (row["outside_window"] or 0) / rows if rows else 0.0
        results.append(
            CheckResult("silver_events_outside_window_pct", outside_pct < 1.0, round(outside_pct, 4), "< 1", "warn")
        )
    results.append(CheckResult("silver_bot_rows", True, int(row["bot_rows"] or 0), None, "info"))
    return results


def gold_checks(silver_humans: int, tables: dict[str, DataFrame]) -> list[CheckResult]:
    hourly_sum = tables["hourly_activity"].agg(F.sum("events")).first()[0] or 0
    daily_sum = tables["daily_activity"].agg(F.sum("events")).first()[0] or 0
    top = tables["top_repos"]
    top_dupes = top.groupBy("event_date", "repo_id").count().where("count > 1").count()
    latency = tables["pr_merge_latency"].agg(F.sum("negative_latency"), F.sum("merged_prs")).first()
    return [
        CheckResult("gold_hourly_reconciles_with_silver", hourly_sum == silver_humans, hourly_sum, silver_humans),
        CheckResult("gold_daily_reconciles_with_silver", daily_sum == silver_humans, daily_sum, silver_humans),
        CheckResult("gold_top_repos_unique_per_day", top_dupes == 0, top_dupes, 0),
        CheckResult("gold_top_repos_not_empty", top.limit(1).count() == 1, top.limit(1).count(), 1),
        CheckResult("gold_pr_latency_non_negative", (latency[0] or 0) == 0, latency[0] or 0, 0, "warn"),
        CheckResult("gold_merged_prs_found", (latency[1] or 0) > 0, latency[1] or 0, "> 0", "warn"),
    ]
