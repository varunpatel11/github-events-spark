"""One place that builds the SparkSession, so CI tests and the benchmark use the same settings."""

from __future__ import annotations

from pyspark.sql import SparkSession

BASE_CONF = {
    # Every timestamp in GH Archive is UTC; derive dates and hours in UTC regardless of the host.
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.parquet.compression.codec": "zstd",
    # Re-running a day overwrites only the date/hour partitions it writes: idempotent backfills.
    "spark.sql.sources.partitionOverwriteMode": "dynamic",
    "spark.sql.adaptive.enabled": "true",
    "spark.ui.showConsoleProgress": "false",
    # The metrics collector reads stage and SQL metrics from the UI's REST API after each step.
    "spark.ui.retainedJobs": "5000",
    "spark.ui.retainedStages": "5000",
    "spark.sql.ui.retainedExecutions": "5000",
}


def build_spark(
    app_name: str = "github-events-spark",
    master: str = "local[*]",
    driver_memory: str | None = None,
    shuffle_partitions: int | None = None,
    local_dir: str | None = None,
    ui: bool = True,
    extra: dict[str, str] | None = None,
) -> SparkSession:
    conf = dict(BASE_CONF)
    conf["spark.ui.enabled"] = str(ui).lower()
    if driver_memory:
        # Local mode runs everything in the driver JVM; this has to be set before the JVM starts.
        conf["spark.driver.memory"] = driver_memory
    if shuffle_partitions:
        conf["spark.sql.shuffle.partitions"] = str(shuffle_partitions)
    if local_dir:
        conf["spark.local.dir"] = local_dir
    conf.update(extra or {})

    builder = SparkSession.builder.appName(app_name).master(master)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def runtime_info(spark: SparkSession) -> dict:
    jvm = spark.sparkContext._jvm  # PySpark classic exposes JVM system properties only through py4j
    return {
        "spark_version": spark.version,
        "java_version": jvm.System.getProperty("java.version"),
        "master": spark.sparkContext.master,
        "default_parallelism": spark.sparkContext.defaultParallelism,
        "driver_memory": spark.conf.get("spark.driver.memory", "1g"),
        "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
    }
