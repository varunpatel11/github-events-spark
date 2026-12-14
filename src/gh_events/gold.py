"""Gold: analytics tables over human (non-bot) silver events. Each function returns a DataFrame."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

HUMANS = ~F.col("is_bot")


def _ratio(numerator, denominator, scale: float = 1.0, digits: int = 2):
    """numerator * scale / denominator, null when the denominator is 0 (ANSI mode would raise)."""
    return F.round(F.try_divide(numerator * F.lit(scale), denominator), digits)


def humans(silver: DataFrame) -> DataFrame:
    return silver.where(HUMANS)


def daily_activity(events: DataFrame) -> DataFrame:
    """Events, distinct active actors and repos per day, with the day-over-day change (lag)."""
    by_day = Window.orderBy("event_date")
    return (
        events.groupBy("event_date")
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.count_distinct("actor_id").alias("active_actors"),
            F.count_distinct("repo_id").alias("active_repos"),
        )
        .withColumn("events_per_actor", _ratio(F.col("events"), F.col("active_actors")))
        .withColumn("active_actors_prev_day", F.lag("active_actors").over(by_day))
        .withColumn(
            "active_actors_dod_pct",
            _ratio(F.col("active_actors") - F.col("active_actors_prev_day"), F.col("active_actors_prev_day"), 100.0),
        )
    )


def hourly_activity(events: DataFrame) -> DataFrame:
    """Events per hour and type, the hour's share of that type's day, and a trailing 3-hour average."""
    per_type_day = Window.partitionBy("event_date", "event_type")
    trailing_3h = Window.partitionBy("event_type").orderBy("event_date", "event_hour").rowsBetween(-2, 0)
    within_hour = Window.partitionBy("event_date", "event_hour").orderBy(F.col("events").desc(), "event_type")
    return (
        events.groupBy("event_date", "event_hour", "event_type")
        .agg(F.count(F.lit(1)).alias("events"))
        .withColumn("share_of_type_day_pct", _ratio(F.col("events"), F.sum("events").over(per_type_day), 100.0, 3))
        .withColumn("events_trailing_3h_avg", F.round(F.avg("events").over(trailing_3h), 1))
        .withColumn("rank_in_hour", F.row_number().over(within_hour))
    )


def top_repos(events: DataFrame, top_n: int = 100) -> DataFrame:
    """Per day: stars (WatchEvent started), forks, PRs opened; ranked by stars and by forks.

    Keeps a repo if it is top-N on either ranking. `stars_prev_day` uses lag over each repo's days.
    """
    per_repo_day = events.groupBy("event_date", "repo_id").agg(
        F.max("repo_name").alias("repo_name"),
        F.sum(F.when((F.col("event_type") == "WatchEvent") & (F.col("action") == "started"), 1).otherwise(0)).alias(
            "stars"
        ),
        F.sum(F.when(F.col("event_type") == "ForkEvent", 1).otherwise(0)).alias("forks"),
        F.sum(
            F.when((F.col("event_type") == "PullRequestEvent") & (F.col("action") == "opened"), 1).otherwise(0)
        ).alias("prs_opened"),
        F.count_distinct("actor_id").alias("distinct_actors"),
    )
    by_stars = Window.partitionBy("event_date").orderBy(F.col("stars").desc(), F.col("repo_id"))
    by_forks = Window.partitionBy("event_date").orderBy(F.col("forks").desc(), F.col("repo_id"))
    repo_days = Window.partitionBy("repo_id").orderBy("event_date")
    return (
        per_repo_day.withColumn("stars_rank", F.dense_rank().over(by_stars))
        .withColumn("forks_rank", F.dense_rank().over(by_forks))
        .withColumn("stars_prev_day", F.lag("stars").over(repo_days))
        .where((F.col("stars_rank") <= top_n) | (F.col("forks_rank") <= top_n))
    )


def pr_merge_latency(events: DataFrame) -> DataFrame:
    """Per day: merged PRs (closed events with merged_at), latency percentiles and buckets, in hours."""
    merged = events.where(
        (F.col("event_type") == "PullRequestEvent")
        & (F.col("action") == "closed")
        & F.col("pr_merged_at").isNotNull()
        & F.col("pr_created_at").isNotNull()
    ).withColumn(
        "latency_h",
        (F.unix_timestamp("pr_merged_at") - F.unix_timestamp("pr_created_at")) / 3600.0,
    )
    return merged.groupBy("event_date").agg(
        F.count(F.lit(1)).alias("merged_prs"),
        F.round(F.percentile_approx("latency_h", 0.5, 10000), 3).alias("p50_hours"),
        F.round(F.percentile_approx("latency_h", 0.9, 10000), 2).alias("p90_hours"),
        F.round(F.percentile_approx("latency_h", 0.99, 10000), 1).alias("p99_hours"),
        F.sum(F.when(F.col("latency_h") < 1, 1).otherwise(0)).alias("merged_within_1h"),
        F.sum(F.when((F.col("latency_h") >= 1) & (F.col("latency_h") < 24), 1).otherwise(0)).alias("merged_1h_to_1d"),
        F.sum(F.when((F.col("latency_h") >= 24) & (F.col("latency_h") < 168), 1).otherwise(0)).alias("merged_1d_to_7d"),
        F.sum(F.when(F.col("latency_h") >= 168, 1).otherwise(0)).alias("merged_after_7d"),
        F.sum(F.when(F.col("latency_h") < 0, 1).otherwise(0)).alias("negative_latency"),
    )


def push_to_pr_funnel(events: DataFrame) -> DataFrame:
    """Per day: repos with a push, of those how many had a PR opened, of those how many merged one."""
    per_repo = events.groupBy("event_date", "repo_id").agg(
        F.max(F.col("event_type") == "PushEvent").alias("pushed"),
        F.max((F.col("event_type") == "PullRequestEvent") & (F.col("action") == "opened")).alias("pr_opened"),
        F.max(
            (F.col("event_type") == "PullRequestEvent")
            & (F.col("action") == "closed")
            & F.col("pr_merged_at").isNotNull()
        ).alias("pr_merged"),
    )
    pushed = F.col("pushed")
    opened = pushed & F.col("pr_opened")
    merged = opened & F.col("pr_merged")
    return (
        per_repo.groupBy("event_date")
        .agg(
            F.sum(pushed.cast("int")).alias("repos_pushed"),
            F.sum(opened.cast("int")).alias("repos_pushed_and_opened_pr"),
            F.sum(merged.cast("int")).alias("repos_pushed_opened_and_merged_pr"),
        )
        .withColumn("push_to_pr_pct", _ratio(F.col("repos_pushed_and_opened_pr"), F.col("repos_pushed"), 100.0))
        .withColumn(
            "pr_to_merge_pct",
            _ratio(F.col("repos_pushed_opened_and_merged_pr"), F.col("repos_pushed_and_opened_pr"), 100.0),
        )
    )


GOLD_TABLES = {
    "daily_activity": daily_activity,
    "hourly_activity": hourly_activity,
    "top_repos": top_repos,
    "pr_merge_latency": pr_merge_latency,
    "push_to_pr_funnel": push_to_pr_funnel,
}
