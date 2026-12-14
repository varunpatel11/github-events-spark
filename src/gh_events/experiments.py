"""Before/after experiments on the silver table. Every variant is measured with the same metrics.

1. skew_join          events JOIN dim_actor on actor_id. A few bot accounts own a large share of all
                      events, so one shuffle partition is much bigger than the rest.
                      baseline sort-merge join (AQE off) vs AQE skew-join vs manual salting.
2. broadcast_join     events JOIN a small top-repos dimension: sort-merge vs broadcast hash join.
3. small_files        silver written straight after a 200-partition shuffle vs repartitioned by the
                      partition columns with a records-per-file cap; then the same query on both.
4. partition_pruning  one hour of data selected by partition columns vs by the event timestamp.

Each join variant ends in count + bit_xor(xxhash64(...)) instead of a plain count, so the variants
must produce exactly the same rows to report the same checksum; the experiment asserts that.
"""

from __future__ import annotations

import math
import shutil
from collections.abc import Callable
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gh_events.metrics import dir_stats, measured
from gh_events.silver import SILVER_PARTITIONS, write_partitioned

NO_BROADCAST = {
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
}


@contextmanager
def sql_conf(spark: SparkSession, settings: dict[str, str]):
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, value)


def checksum(df: DataFrame, *cols: str) -> tuple[int, int]:
    """Row count and an order-independent fingerprint of the rows; forces the full plan to run."""
    row = df.agg(F.count(F.lit(1)).alias("n"), F.bit_xor(F.xxhash64(*cols)).alias("x")).first()
    return int(row["n"]), int(row["x"] or 0)


def run_variants(
    spark: SparkSession,
    experiment: str,
    variants: dict[str, tuple[dict[str, str], Callable[[], object]]],
    repeats: int,
) -> dict:
    """Run each variant `repeats` times, interleaved (A B A B) so caches warm up evenly."""
    results: dict[str, dict] = {name: {"conf": conf, "runs": []} for name, (conf, _) in variants.items()}
    for attempt in range(repeats):
        for name, (conf, action) in variants.items():
            with sql_conf(spark, conf), measured(spark, f"{experiment}:{name}:{attempt}") as run:
                run["result"] = action()
            results[name]["runs"].append(run)
    for summary in results.values():
        walls = [r["wall_s"] for r in summary["runs"]]
        summary["best_wall_s"] = min(walls)
        summary["wall_s_all"] = walls
        summary["result"] = summary["runs"][0]["result"]
    return results


def _speedup(before: dict, after: dict) -> float:
    return round(before["best_wall_s"] / after["best_wall_s"], 2) if after["best_wall_s"] else 0.0


# ---------------------------------------------------------------- 1. skew


def key_skew_profile(df: DataFrame, key: str, partitions: int, label_col: str | None = None, top: int = 10) -> dict:
    """How `key` will spread over `partitions` hash partitions, before running the join.

    pmod(hash(key), n) is exactly how Spark's HashPartitioning assigns rows (Murmur3, seed 42),
    so this predicts each shuffle partition's row count.
    """
    total = df.count()
    per_key = df.groupBy(key).agg(
        F.count(F.lit(1)).alias("rows"), *([F.max(label_col).alias("label")] if label_col else [])
    )
    top_rows = per_key.orderBy(F.col("rows").desc()).limit(top).collect()
    loads = (
        df.groupBy(F.expr(f"pmod(hash({key}), {partitions})").alias("p"))
        .count()
        .agg(F.max("count").alias("max"), F.percentile_approx("count", 0.5).alias("median"))
        .first()
    )
    return {
        "rows": total,
        "distinct_keys": per_key.count(),
        "top_keys": [
            {
                "key": r[key],
                "label": r["label"] if label_col else None,
                "rows": r["rows"],
                "share_pct": round(100.0 * r["rows"] / total, 2),
            }
            for r in top_rows
        ],
        "partitions": partitions,
        "predicted_partition_rows_max": loads["max"],
        "predicted_partition_rows_median": loads["median"],
        "predicted_skew_ratio": round(loads["max"] / loads["median"], 1) if loads["median"] else None,
    }


def salted_join(fact: DataFrame, dim: DataFrame, key: str, hot: DataFrame) -> DataFrame:
    """Inner join that splits each hot key over `n_salts` buckets (hot: key, n_salts).

    Fact rows of a hot key get a random salt in [0, n_salts); the dim row for that key is copied
    n_salts times, once per salt. Cold keys keep salt 0 and are joined as before. Both sides look
    up n_salts through a broadcast of the (small) hot-key table.
    """
    hot_b = F.broadcast(hot)
    n = F.coalesce(F.col("n_salts"), F.lit(1))
    salted_fact = fact.join(hot_b, key, "left").withColumn("salt", F.floor(F.rand(seed=7) * n).cast("int"))
    salted_dim = dim.join(hot_b, key, "left").withColumn("salt", F.explode(F.sequence(F.lit(0), n - 1)))
    return salted_fact.drop("n_salts").join(salted_dim.drop("n_salts"), [key, "salt"]).drop("salt")


def hot_keys(df: DataFrame, key: str, partitions: int, max_salts: int = 64) -> DataFrame:
    """Keys with more rows than an average partition; each gets ceil(rows / average) salts."""
    total = df.count()
    target = max(1, total // partitions)
    return (
        df.groupBy(key)
        .count()
        .where(F.col("count") > target)
        .select(key, F.least(F.lit(max_salts), F.ceil(F.col("count") / F.lit(target))).cast("int").alias("n_salts"))
    )


def skew_join(spark: SparkSession, silver: DataFrame, scratch: Path, partitions: int, repeats: int) -> dict:
    events = silver.select("event_id", "actor_id", "repo_id", "event_type", "created_at")
    dim_path = scratch / "dim_actor"
    (
        silver.groupBy("actor_id")
        .agg(
            F.max("actor_login").alias("login"),
            F.max("is_bot").alias("is_bot"),
            F.min("created_at").alias("first_seen"),
            F.count(F.lit(1)).alias("events"),
            F.count_distinct("repo_id").alias("repos"),
        )
        .write.mode("overwrite")
        .parquet(str(dim_path))
    )
    dim = spark.read.parquet(str(dim_path))

    with measured(spark, "skew_join:profile") as profile_run:
        profile = key_skew_profile(
            silver.select("actor_id", "actor_login"), "actor_id", partitions, label_col="actor_login"
        )
    with measured(spark, "skew_join:find_hot_keys") as hot_run:
        hot_path = scratch / "hot_actors"
        hot_keys(events, "actor_id", partitions).write.mode("overwrite").parquet(str(hot_path))
        hot = spark.read.parquet(str(hot_path))
        hot_count = hot.count()

    cols = ("event_id", "actor_id", "login", "events")
    base = {**NO_BROADCAST, "spark.sql.shuffle.partitions": str(partitions)}
    variants = {
        "sort_merge_no_aqe": (
            {**base, "spark.sql.adaptive.enabled": "false"},
            lambda: checksum(events.join(dim, "actor_id"), *cols),
        ),
        "aqe_skew_join": (
            {
                **base,
                "spark.sql.adaptive.enabled": "true",
                "spark.sql.adaptive.skewJoin.enabled": "true",
                # Defaults (5x median and 256 MB) are sized for cluster partitions; this dataset's
                # partitions are a few MB, so the absolute floor is lowered to let AQE see the skew.
                "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "5",
                "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "4m",
                "spark.sql.adaptive.advisoryPartitionSizeInBytes": "4m",
                # Keep the partition count equal to the baseline so only skew handling differs.
                "spark.sql.adaptive.coalescePartitions.enabled": "false",
            },
            lambda: checksum(events.join(dim, "actor_id"), *cols),
        ),
        "salted_no_aqe": (
            {**base, "spark.sql.adaptive.enabled": "false"},
            lambda: checksum(salted_join(events, dim, "actor_id", hot), *cols),
        ),
    }
    results = run_variants(spark, "skew_join", variants, repeats)
    reference = results["sort_merge_no_aqe"]["result"]
    for name, summary in results.items():
        if summary["result"] != reference:
            raise AssertionError(f"skew_join variant {name} returned {summary['result']}, expected {reference}")
    return {
        "question": "events JOIN dim_actor on actor_id, where a few bot accounts dominate",
        "profile": profile,
        "profile_wall_s": profile_run["wall_s"],
        "hot_keys": hot_count,
        "hot_key_detection_wall_s": hot_run["wall_s"],
        "variants": results,
        "speedup_aqe_vs_baseline": _speedup(results["sort_merge_no_aqe"], results["aqe_skew_join"]),
        "speedup_salted_vs_baseline": _speedup(results["sort_merge_no_aqe"], results["salted_no_aqe"]),
    }


# ---------------------------------------------------------------- 2. broadcast


def broadcast_join(spark: SparkSession, silver: DataFrame, scratch: Path, top_repos: int, repeats: int) -> dict:
    events = silver.select("event_id", "repo_id", "event_type")
    dim_path = scratch / "dim_top_repos"
    (
        silver.groupBy("repo_id")
        .agg(F.max("repo_name").alias("repo_name"), F.count(F.lit(1)).alias("events"))
        .orderBy(F.col("events").desc(), "repo_id")
        .limit(top_repos)
        .write.mode("overwrite")
        .parquet(str(dim_path))
    )
    dim = spark.read.parquet(str(dim_path))
    cols = ("event_id", "repo_id", "repo_name")
    variants = {
        "sort_merge": (NO_BROADCAST, lambda: checksum(events.join(dim, "repo_id"), *cols)),
        "broadcast_hash": (NO_BROADCAST, lambda: checksum(events.join(F.broadcast(dim), "repo_id"), *cols)),
    }
    results = run_variants(spark, "broadcast_join", variants, repeats)
    if results["sort_merge"]["result"] != results["broadcast_hash"]["result"]:
        raise AssertionError("broadcast and sort-merge joins returned different rows")
    return {
        "question": f"events JOIN top {top_repos} repos by activity",
        "dim_rows": dim.count(),
        "dim_bytes": dir_stats(dim_path)["bytes"],
        "variants": results,
        "speedup_broadcast_vs_sort_merge": _speedup(results["sort_merge"], results["broadcast_hash"]),
    }


# ---------------------------------------------------------------- 3. small files


def small_files(
    spark: SparkSession,
    silver: DataFrame,
    silver_path: Path,
    scratch: Path,
    partitions: int,
    target_mb: int,
    repeats: int,
) -> dict:
    rows = silver.count()
    silver_bytes = dir_stats(silver_path)["bytes"]
    bytes_per_row = silver_bytes / rows if rows else 1.0
    max_records = max(1, math.floor(target_mb * 1_000_000 / bytes_per_row))
    outputs = {"naive": scratch / "silver_naive", "compact": scratch / "silver_compact"}

    writes = {}
    for attempt in range(repeats):
        for strategy, path in outputs.items():
            label = f"small_files:write_{strategy}:{attempt}"
            conf = {"spark.sql.shuffle.partitions": str(partitions)}
            with sql_conf(spark, conf), measured(spark, label) as run:
                write_partitioned(
                    silver,
                    str(path),
                    SILVER_PARTITIONS,
                    strategy,
                    max_records_per_file=max_records if strategy == "compact" else None,
                    naive_partitions=partitions,
                )
            writes.setdefault(strategy, []).append(run)

    def query(path: Path) -> Callable[[], object]:
        def action():
            df = spark.read.parquet(str(path))
            return sorted((r["event_type"], r["count"]) for r in df.groupBy("event_type").count().collect())

        return action

    reads = run_variants(spark, "small_files_read", {k: ({}, query(p)) for k, p in outputs.items()}, repeats)
    if reads["naive"]["result"] != reads["compact"]["result"]:
        raise AssertionError("naive and compact layouts returned different results")
    layouts = {k: dir_stats(p) for k, p in outputs.items()}
    for path in outputs.values():
        shutil.rmtree(path, ignore_errors=True)
    return {
        "question": "write silver partitioned by date/hour after a shuffle, then read it back",
        "target_file_mb": target_mb,
        "bytes_per_row": round(bytes_per_row, 1),
        "max_records_per_file": max_records,
        "layouts": layouts,
        "writes": {k: {"best_wall_s": min(r["wall_s"] for r in runs), "runs": runs} for k, runs in writes.items()},
        "reads": reads,
        "speedup_read_compact_vs_naive": _speedup(reads["naive"], reads["compact"]),
        "file_count_reduction": round(layouts["naive"]["files"] / max(1, layouts["compact"]["files"]), 1),
    }


# ---------------------------------------------------------------- 4. pruning


def partition_pruning(spark: SparkSession, silver_path: Path, repeats: int) -> dict:
    silver = spark.read.parquet(str(silver_path))
    target = silver.groupBy("event_date", "event_hour").count().orderBy(F.col("count").desc()).first()
    day, hour = target["event_date"], target["event_hour"]
    start = F.make_timestamp(F.lit(day.year), F.lit(day.month), F.lit(day.day), F.lit(hour), F.lit(0), F.lit(0))

    def by_partition():
        df = spark.read.parquet(str(silver_path)).where(
            (F.col("event_date") == F.lit(day)) & (F.col("event_hour") == F.lit(hour))
        )
        return checksum(df, "event_id")

    def by_timestamp():
        df = spark.read.parquet(str(silver_path)).where(
            (F.col("created_at") >= start) & (F.col("created_at") < start + F.expr("INTERVAL 1 HOUR"))
        )
        return checksum(df, "event_id")

    results = run_variants(
        spark,
        "partition_pruning",
        {"timestamp_filter": ({}, by_timestamp), "partition_filter": ({}, by_partition)},
        repeats,
    )
    if results["timestamp_filter"]["result"] != results["partition_filter"]["result"]:
        raise AssertionError("partition and timestamp filters selected different rows")
    return {
        "question": f"count events in one hour ({day} {hour:02d}:00 UTC)",
        "variants": results,
        "speedup_partition_vs_timestamp_filter": _speedup(results["timestamp_filter"], results["partition_filter"]),
    }


def run_all(
    spark: SparkSession,
    silver_path: Path,
    scratch: Path,
    partitions: int = 200,
    top_repos: int = 20_000,
    target_file_mb: int = 128,
    repeats: int = 2,
    only: list[str] | None = None,
) -> dict:
    scratch.mkdir(parents=True, exist_ok=True)
    silver = spark.read.parquet(str(silver_path))
    plan = {
        "skew_join": lambda: skew_join(spark, silver, scratch, partitions, repeats),
        "broadcast_join": lambda: broadcast_join(spark, silver, scratch, top_repos, repeats),
        "small_files": lambda: small_files(spark, silver, silver_path, scratch, partitions, target_file_mb, repeats),
        "partition_pruning": lambda: partition_pruning(spark, silver_path, repeats),
    }
    out = {}
    for name, run in plan.items():
        if only and name not in only:
            continue
        out[name] = run()
    shutil.rmtree(scratch, ignore_errors=True)
    return out
