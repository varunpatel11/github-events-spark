"""Silver: typed, flattened, deduplicated events with a bot flag, partitioned by event date and hour."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from gh_events.bots import APP_SUFFIX_RE, HIGH_VOLUME_EVENTS_PER_HOUR, NAME_PATTERN_RE
from gh_events.bronze import event_id, parsed, required_present

SILVER_PARTITIONS = ["event_date", "event_hour"]


def flatten(bronze: DataFrame) -> DataFrame:
    """Keep parsed rows that have every key column, and project the typed silver columns."""
    pr = "payload.pull_request"
    return bronze.where(parsed() & required_present()).select(
        event_id().alias("event_id"),
        F.col("type").alias("event_type"),
        "created_at",
        F.to_date("created_at").alias("event_date"),
        F.hour("created_at").alias("event_hour"),
        F.col("actor.id").alias("actor_id"),
        F.col("actor.login").alias("actor_login"),
        F.col("repo.id").alias("repo_id"),
        F.col("repo.name").alias("repo_name"),
        F.substring_index("repo.name", "/", 1).alias("repo_owner"),
        F.col("org.login").alias("org_login"),
        F.col("public").alias("is_public"),
        F.col("payload.action").alias("action"),
        F.col("payload.ref_type").alias("ref_type"),
        F.col("payload.size").alias("push_commits"),
        F.col("payload.distinct_size").alias("push_distinct_commits"),
        F.coalesce(F.col("payload.number"), F.col(f"{pr}.number")).alias("pr_number"),
        F.col(f"{pr}.merged").alias("pr_merged"),
        F.col(f"{pr}.created_at").alias("pr_created_at"),
        F.col(f"{pr}.merged_at").alias("pr_merged_at"),
        F.col(f"{pr}.additions").alias("pr_additions"),
        F.col(f"{pr}.deletions").alias("pr_deletions"),
        "src_file",
    )


def deduplicate(events: DataFrame) -> DataFrame:
    """Keep one row per event_id. Deterministic: the copy from the earliest source file wins.

    A plain dropDuplicates(["event_id"]) keeps an arbitrary copy, so two runs over the same input
    could write different rows; row_number over an explicit order cannot.
    """
    first = Window.partitionBy("event_id").orderBy(F.col("src_file").asc(), F.col("created_at").asc())
    return events.withColumn("_copy", F.row_number().over(first)).where(F.col("_copy") == 1).drop("_copy")


def flag_bots(events: DataFrame, high_volume_threshold: int = HIGH_VOLUME_EVENTS_PER_HOUR) -> DataFrame:
    """Add is_bot and bot_reason (see bots.py for the rule)."""
    high_volume = (
        events.groupBy("actor_id", "event_date", "event_hour")
        .count()
        .where(F.col("count") > high_volume_threshold)
        .select("actor_id", "event_date")
        .distinct()
        .withColumn("_high_volume", F.lit(True))
    )
    reason = (
        F.when(F.col("actor_login").rlike(APP_SUFFIX_RE), F.lit("app_suffix"))
        .when(F.col("actor_login").rlike(NAME_PATTERN_RE), F.lit("name_pattern"))
        .when(F.col("_high_volume"), F.lit("high_volume"))
    )
    # A few hundred actor-days at most: broadcast, so the big side is not shuffled again.
    return (
        events.join(F.broadcast(high_volume), ["actor_id", "event_date"], "left")
        .withColumn("bot_reason", reason)
        .withColumn("is_bot", F.col("bot_reason").isNotNull())
        .drop("_high_volume")
    )


def build_silver(bronze: DataFrame, high_volume_threshold: int = HIGH_VOLUME_EVENTS_PER_HOUR) -> DataFrame:
    return flag_bots(deduplicate(flatten(bronze)), high_volume_threshold)


def write_partitioned(
    df: DataFrame,
    path: str,
    partition_cols: list[str],
    strategy: str = "compact",
    max_records_per_file: int | None = None,
    naive_partitions: int = 200,
) -> None:
    """Write a date/hour partitioned dataset.

    naive:   whatever partitioning the upstream shuffle left (simulated with a round-robin
             repartition). Every task holds rows for every hour, so each of N tasks writes one
             file into each of H hour folders: up to N x H small files.
    compact: hash-repartition on the partition columns first, so all rows of one hour land in
             one task and become one file; maxRecordsPerFile caps a file near the target size.
    """
    if strategy == "naive":
        df = df.repartition(naive_partitions)
    elif strategy == "compact":
        df = df.repartition(*partition_cols)
    else:
        raise ValueError(f"unknown strategy {strategy}")
    writer = df.write.mode("overwrite").partitionBy(*partition_cols)
    if max_records_per_file:
        writer = writer.option("maxRecordsPerFile", max_records_per_file)
    writer.parquet(path)
