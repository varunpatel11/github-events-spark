from __future__ import annotations

import pytest

from gh_events.metrics import dir_stats, parse_metric_value, summarise_sql, summarise_stages, task_quantiles
from gh_events.report import render


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("24", 24.0),
        ("1,234,567", 1234567.0),
        ("1.5 GiB", 1.5 * 1024**3),
        ("512 B", 512.0),
        ("3.2 s", 3200.0),
        (
            "total (min, med, max (stageId: taskId))\n12.0 MiB (1.0 MiB, 2.0 MiB, 4.0 MiB (stage 3.0: task 9))",
            12.0 * 1024**2,
        ),
        ("not a number", None),
    ],
)
def test_parse_metric_value(raw, expected):
    assert parse_metric_value(raw) == expected


def test_summarise_sql_finds_join_and_scan_metrics():
    executions = [
        {
            "nodes": [
                {"nodeName": "BroadcastHashJoin", "metrics": []},
                {
                    "nodeName": "AQEShuffleRead",
                    "metrics": [
                        {"name": "number of skewed partitions", "value": "1"},
                        {"name": "number of skewed partition splits", "value": "9"},
                    ],
                },
                {
                    "nodeName": "Scan parquet ",
                    "metrics": [
                        {"name": "number of files read", "value": "3"},
                        {"name": "size of files read", "value": "2.0 MiB"},
                        {"name": "number of partitions read", "value": "1"},
                    ],
                },
                {"nodeName": "Scan parquet ", "metrics": [{"name": "number of files read", "value": "2"}]},
            ]
        }
    ]
    summary = summarise_sql(executions)
    assert summary["join_operators"] == ["BroadcastHashJoin"]
    assert summary["files_read"] == 5
    assert summary["bytes_read"] == 2 * 1024**2
    assert summary["partitions_read"] == 1
    assert summary["aqe_skew"] == {"number of skewed partitions": 1.0, "number of skewed partition splits": 9.0}


def test_summarise_sql_extracts_aqe_join_from_plan_description():
    executions = [
        {
            "nodes": [
                {
                    "nodeName": "AQEShuffleRead",
                    "metrics": [{"name": "number of skewed partitions", "value": "1"}],
                }
            ],
            "planDescription": (
                "== Physical Plan ==\n"
                "AdaptiveSparkPlan isFinalPlan=true\n"
                "+- == Final Plan ==\n"
                "   +- SortMergeJoin [actor_id#1], [actor_id#2], Inner\n"
            ),
        }
    ]
    summary = summarise_sql(executions)
    assert summary["join_operators"] == ["SortMergeJoin"]
    assert summary["aqe_skew"] == {"number of skewed partitions": 1.0}


def test_stage_summary_picks_heaviest_shuffle_stage_and_skew_ratio():
    stages = [
        {"stageId": 1, "status": "COMPLETE", "numCompleteTasks": 4, "executorRunTime": 100, "shuffleWriteBytes": 50},
        {
            "stageId": 2,
            "status": "COMPLETE",
            "numCompleteTasks": 200,
            "executorRunTime": 900,
            "shuffleReadBytes": 50,
            "_task_quantiles": task_quantiles({"executorRunTime": [10.0, 20.0, 400.0]}),
        },
        {"stageId": 3, "status": "SKIPPED", "numCompleteTasks": 0},
    ]
    summary = summarise_stages(stages)
    assert summary["stages"] == 2
    assert summary["tasks"] == 204
    assert summary["heaviest_shuffle_stage"]["stage_id"] == 2
    assert summary["heaviest_shuffle_stage"]["skew_ratio_max_over_p50"] == 40.0


def test_dir_stats_counts_only_parquet(tmp_path):
    (tmp_path / "event_date=2025-01-15" / "event_hour=1").mkdir(parents=True)
    (tmp_path / "event_date=2025-01-15" / "event_hour=1" / "part-0.parquet").write_bytes(b"x" * 2_000_000)
    (tmp_path / "event_date=2025-01-15" / "event_hour=1" / "part-1.parquet").write_bytes(b"x" * 100)
    (tmp_path / "_SUCCESS").write_bytes(b"")
    stats = dir_stats(tmp_path)
    assert stats["files"] == 2
    assert stats["partitions"] == 1
    assert stats["files_under_1mb"] == 1
    assert dir_stats(tmp_path / "missing") == {"files": 0, "bytes": 0, "partitions": 0}


def _variant(wall, **run_extra):
    return {"best_wall_s": wall, "runs": [{"wall_s": wall, **run_extra}]}


def test_render_produces_tables_from_reports():
    pipeline = {
        "host": {"github_run_id": "123", "cpus": 4, "memory_gb": 15.6, "runner_os_image": "ubuntu24", "python": "3.12"},
        "spark": {"spark_version": "4.1.4", "master": "local[*]", "java_version": "17", "driver_memory": "10g"},
        "dataset": {
            "start": "2025-01-15",
            "hours": 24,
            "compressed_bytes": 3e9,
            "uncompressed_bytes": 2.5e10,
            "source_records": 8_000_000,
            "download_seconds": 60,
        },
        "row_counts": {"bronze": 8_000_000, "silver": 7_999_000, "silver_humans": 6_000_000},
        "bronze_counts": {"rows": 8_000_000, "corrupt_rows": 0, "rejected_rows": 0, "duplicate_rows": 1000},
        "steps": {"bronze_write": {"wall_s": 300.0, "output": {"files": 24, "bytes": 2e9}}},
        "checks": [{"passed": True}, {"passed": True}],
    }
    experiments = {
        "skew_join": {
            "hot_key_detection_wall_s": 2.5,
            "hot_keys": 6,
            "profile": {"rows": 1000, "predicted_skew_ratio": 50.0, "top_keys": [{"label": "bot", "share_pct": 20.0}]},
            "variants": {
                "salted_no_aqe": _variant(5.7, sql={"join_operators": ["SortMergeJoin"]}),
            },
        },
        "broadcast_join": {
            "dim_rows": 20000,
            "variants": {
                "sort_merge": _variant(10.0, sql={"join_operators": ["SortMergeJoin"]}, shuffle_write_bytes=5e8),
                "broadcast_hash": _variant(4.0, sql={"join_operators": ["BroadcastHashJoin"]}, shuffle_write_bytes=0),
            },
        },
        "partition_pruning": {
            "variants": {
                "timestamp_filter": _variant(3.0, sql={"files_read": 24, "bytes_read": 1e9}),
                "partition_filter": _variant(0.5, sql={"files_read": 1, "bytes_read": 4e7}),
            }
        },
    }
    text = render(pipeline, experiments)
    assert "run `123`" in text
    assert "4 vCPU" in text
    assert "8,000,000" in text
    assert "2/2 checks passed" in text
    assert "BroadcastHashJoin" in text
    assert "files read 1," in text
    assert "Bronze parsed 83 MB/s of JSON (21 MB/s per core)" in text
    assert "(+ 2.5 s hot-key detection = 8.2 s total)" in text
