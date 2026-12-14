"""The experiments must return identical rows for every variant; on tiny data only correctness is tested."""

from __future__ import annotations

import pytest

from gh_events.config import LakePaths

pytestmark = pytest.mark.spark


def test_salted_join_returns_the_same_rows_as_a_plain_join(spark):
    from gh_events.experiments import checksum, hot_keys, salted_join

    fact = spark.createDataFrame([(i, 1 if i % 10 else 2 + i % 7) for i in range(1000)], "event_id long, actor_id long")
    dim = spark.createDataFrame([(k, f"user{k}") for k in range(1, 9)], "actor_id long, login string")
    hot = hot_keys(fact, "actor_id", partitions=8)
    assert {r["actor_id"]: r["n_salts"] for r in hot.collect()} == {1: 8}  # 900 rows vs 125 per partition
    plain = checksum(fact.join(dim, "actor_id"), "event_id", "actor_id", "login")
    salted = checksum(salted_join(fact, dim, "actor_id", hot), "event_id", "actor_id", "login")
    assert plain == salted
    assert plain[0] == 1000


def test_key_skew_profile_predicts_partition_loads(spark):
    from pyspark.sql import functions as F

    from gh_events.experiments import key_skew_profile

    df = spark.range(1000).select((F.when(F.col("id") < 500, 0).otherwise(F.col("id"))).alias("k"))
    profile = key_skew_profile(df, "k", partitions=4)
    assert profile["rows"] == 1000
    assert profile["top_keys"][0] == {"key": 0, "label": None, "rows": 500, "share_pct": 50.0}
    assert profile["predicted_partition_rows_max"] >= 500


def test_all_experiments_run_on_the_sample(spark, raw_dir, tmp_path):
    from gh_events.experiments import run_all
    from gh_events.pipeline import run_pipeline

    lake = LakePaths(tmp_path / "lake")
    run_pipeline(spark, raw_dir, lake, max_corrupt_pct=1.0)
    out = run_all(spark, lake.silver, lake.scratch, partitions=8, top_repos=50, target_file_mb=1, repeats=1)

    assert set(out) == {"skew_join", "broadcast_join", "small_files", "partition_pruning"}
    bj = out["broadcast_join"]["variants"]
    assert "BroadcastHashJoin" in bj["broadcast_hash"]["runs"][0]["sql"]["join_operators"]
    assert "SortMergeJoin" in bj["sort_merge"]["runs"][0]["sql"]["join_operators"]
    sf = out["small_files"]["layouts"]
    assert sf["naive"]["files"] > sf["compact"]["files"]
    pp = out["partition_pruning"]["variants"]
    assert pp["partition_filter"]["runs"][0]["sql"]["files_read"] == 1
    assert pp["timestamp_filter"]["runs"][0]["sql"]["files_read"] > 1
    assert not lake.scratch.exists()
