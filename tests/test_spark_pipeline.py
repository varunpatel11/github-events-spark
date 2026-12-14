"""End-to-end and unit tests that need a JVM. CI runs them; `pytest -m "not spark"` skips them."""

from __future__ import annotations

import json
from datetime import date

import pytest

from gh_events.bots import classify_login
from gh_events.config import LakePaths
from gh_events.download import count_local, write_manifest
from gh_events.quality import DataQualityError, enforce, silver_checks

pytestmark = pytest.mark.spark


@pytest.fixture
def manifest(raw_dir):
    files = [count_local(p) for p in sorted(raw_dir.glob("*.json*"))]
    return write_manifest(raw_dir, "2025-01-15", files, 0.0, 0)


def test_pipeline_end_to_end(spark, raw_dir, manifest, tmp_path):
    from gh_events.pipeline import run_pipeline

    lake = LakePaths(tmp_path / "lake")
    report = run_pipeline(
        spark, raw_dir, lake, manifest=manifest, max_corrupt_pct=1.0, report_path=tmp_path / "pipeline.json"
    )

    assert report["status"] == "passed"
    assert all(c["passed"] for c in report["checks"] if c["severity"] == "error")
    counts = report["bronze_counts"]
    # 2000 sample events + 11 edge-case lines
    assert counts["rows"] == manifest["total_records"] == 2011
    assert counts["corrupt_rows"] == 1  # the truncated line
    assert counts["rejected_rows"] == 2  # no actor; non-numeric id
    assert counts["duplicate_rows"] >= 1  # the repeated edge-case event
    assert report["row_counts"]["silver"] == 2011 - 1 - 2 - counts["duplicate_rows"]
    assert report["schema_drift"]["probed_file"].endswith(".json.gz")
    assert json.loads((tmp_path / "pipeline.json").read_text())["status"] == "passed"
    # the REST metrics path worked: stages and shuffle numbers were collected
    assert report["steps"]["silver_write"]["stages"] >= 1
    assert report["steps"]["silver_write"]["shuffle_write_bytes"] > 0


def test_silver_semantics_on_edge_cases(spark, raw_dir, manifest, tmp_path):
    from gh_events.pipeline import run_pipeline

    lake = LakePaths(tmp_path / "lake")
    run_pipeline(spark, raw_dir, lake, manifest=manifest, max_corrupt_pct=1.0)
    silver = spark.read.parquet(str(lake.silver))
    edge = {r["event_id"]: r for r in silver.where("src_file = '2025-01-15-14.json'").collect()}

    assert sorted(edge) == [
        900000000001,
        900000000003,
        900000000004,
        900000000005,
        900000000006,
        900000000009,
        900000000010,
    ]
    assert edge[900000000003]["bot_reason"] == "app_suffix"
    assert edge[900000000004]["bot_reason"] == "name_pattern"
    assert edge[900000000005]["is_bot"] is False
    assert edge[900000000009]["event_type"] == "ForkEvent"  # numeric JSON id accepted
    assert edge[900000000005]["event_hour"] == 14
    assert str(edge[900000000005]["event_date"]) == "2025-01-15"

    latency = spark.read.parquet(str(lake.gold("pr_merge_latency"))).first()
    assert latency["merged_prs"] >= 1
    assert latency["negative_latency"] == 0
    top = spark.read.parquet(str(lake.gold("top_repos")))
    widgets = top.where("repo_name = 'acme/widgets'").first()
    assert widgets["stars"] >= 1 and widgets["forks"] >= 1


def test_bot_rule_matches_python_reference(spark):
    from pyspark.sql import functions as F

    from gh_events.bots import APP_SUFFIX_RE, NAME_PATTERN_RE

    logins = ["dependabot[bot]", "k8s-ci-robot", "some_org_BOT", "abbot", "octocat", "robotics-fan", "bot"]
    df = spark.createDataFrame([(x,) for x in logins], "login string").select(
        "login",
        F.when(F.col("login").rlike(APP_SUFFIX_RE), "app_suffix")
        .when(F.col("login").rlike(NAME_PATTERN_RE), "name_pattern")
        .alias("reason"),
    )
    assert {r["login"]: r["reason"] for r in df.collect()} == {x: classify_login(x) for x in logins}


def test_high_volume_rule_flags_actor_for_the_day(spark):
    from gh_events.silver import flag_bots

    rows = [(i, 1, "busy-human", date(2025, 1, 15), 3) for i in range(5)]
    rows += [(10, 1, "busy-human", date(2025, 1, 15), 9), (11, 2, "calm", date(2025, 1, 15), 3)]
    df = spark.createDataFrame(
        rows, "event_id long, actor_id long, actor_login string, event_date date, event_hour int"
    )
    flagged = {r["event_id"]: r["bot_reason"] for r in flag_bots(df, high_volume_threshold=3).collect()}
    assert flagged[10] == "high_volume"  # quiet hour, but the same actor-day crossed the threshold at 03:00
    assert flagged[11] is None


def test_dedup_keeps_earliest_source_file(spark):
    from pyspark.sql import functions as F

    from gh_events.silver import deduplicate

    df = spark.createDataFrame(
        [(1, "2025-01-15-2.json.gz", "late"), (1, "2025-01-15-1.json.gz", "early"), (2, "x", "only")],
        "event_id long, src_file string, tag string",
    ).withColumn("created_at", F.lit(None).cast("timestamp"))
    kept = {r["event_id"]: r["tag"] for r in deduplicate(df).collect()}
    assert kept == {1: "early", 2: "only"}


def test_silver_checks_fail_on_duplicates(spark):
    df = spark.createDataFrame(
        [(1, "PushEvent", 1, 1, False), (1, "PushEvent", 1, 1, False)],
        "event_id long, event_type string, actor_id long, repo_id long, is_bot boolean",
    ).selectExpr(
        "*", "timestamp'2025-01-15 01:00:00' as created_at", "date'2025-01-15' as event_date", "1 as event_hour"
    )
    counts = {"rows": 2, "corrupt_rows": 0, "rejected_rows": 0, "duplicate_rows": 0}
    results = silver_checks(df, counts)
    failed = {r.name for r in results if not r.passed}
    assert "silver_event_id_unique" in failed
    with pytest.raises(DataQualityError, match="silver_event_id_unique"):
        enforce(results)
