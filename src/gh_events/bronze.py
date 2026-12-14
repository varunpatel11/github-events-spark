"""Bronze: raw GH Archive JSON to Parquet, one partition per source hour, nothing dropped.

- Explicit schema (see schema.py), PERMISSIVE mode: a line that does not parse is kept with its
  raw text in `_corrupt_record` instead of failing the job or vanishing. Silver drops those rows
  and the data-quality step counts them.
- Partitioned by the hour of the *source file* (`src_date`, `src_hour`), not event time, so a
  re-run of one hour file overwrites exactly one bronze partition (dynamic partition overwrite).
- Gzip is not splittable, so Spark reads one file per task. Each task writes one Parquet file to
  its own hour partition: no shuffle and no small-file fan-out at this layer.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gh_events.config import RAW_GLOB, SPARK_FILE_DATE_RE
from gh_events.schema import CORRUPT_COLUMN, RAW_EVENT_SCHEMA

BRONZE_PARTITIONS = ["src_date", "src_hour"]


def read_raw(spark: SparkSession, raw_path: str) -> DataFrame:
    raw = (
        spark.read.schema(RAW_EVENT_SCHEMA)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .option("pathGlobFilter", RAW_GLOB)
        .json(raw_path)
    )
    file_name = F.col("_metadata.file_name")
    return raw.select(
        "*",
        file_name.alias("src_file"),
        F.regexp_extract(file_name, SPARK_FILE_DATE_RE, 1).cast("date").alias("src_date"),
        F.regexp_extract(file_name, SPARK_FILE_DATE_RE, 2).cast("int").alias("src_hour"),
        F.current_timestamp().alias("ingested_at"),
    )


def write_bronze(spark: SparkSession, raw_path: str, bronze_path: str) -> None:
    read_raw(spark, raw_path).write.mode("overwrite").partitionBy(*BRONZE_PARTITIONS).parquet(bronze_path)


def event_id():
    """GH Archive ids are numeric strings. try_cast turns a malformed id into null, never an exception."""
    return F.expr("try_cast(id AS BIGINT)")


def parsed():
    return F.col(CORRUPT_COLUMN).isNull()


def required_present():
    """Rows silver can key and partition. Anything else is rejected and counted."""
    return (
        event_id().isNotNull()
        & F.col("type").isNotNull()
        & F.col("created_at").isNotNull()
        & F.col("actor.id").isNotNull()
        & F.col("repo.id").isNotNull()
    )


def bronze_counts(bronze: DataFrame) -> dict:
    """One pass over bronze: totals the silver reconciliation needs."""
    valid = parsed()
    accepted = valid & required_present()
    row = bronze.agg(
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(~valid, 1).otherwise(0)).alias("corrupt_rows"),
        F.sum(F.when(valid & ~required_present(), 1).otherwise(0)).alias("rejected_rows"),
        F.sum(F.when(accepted, 1).otherwise(0)).alias("accepted_rows"),
        F.count_distinct(F.when(accepted, event_id())).alias("accepted_distinct_ids"),
        F.count_distinct("src_file").alias("source_files"),
    ).first()
    counts = {k: int(v or 0) for k, v in row.asDict().items()}
    counts["duplicate_rows"] = counts["accepted_rows"] - counts["accepted_distinct_ids"]
    return counts
