from __future__ import annotations

import shutil
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "sample" / "gharchive"
EDGE = ROOT / "tests" / "fixtures" / "raw"


@pytest.fixture(scope="session")
def spark():
    """Small local session for the `spark` tests. The UI stays on so the REST metrics path is tested too."""
    from gh_events.spark_session import build_spark

    session = build_spark(
        app_name="github-events-spark-tests",
        master="local[2]",
        driver_memory="1g",
        shuffle_partitions=4,
        extra={"spark.ui.port": "0", "spark.sql.adaptive.coalescePartitions.enabled": "false"},
    )
    yield session
    session.stop()


@pytest.fixture
def raw_dir(tmp_path: Path) -> Path:
    """Two real (scrubbed) GH Archive sample hours plus one hand-written hour of edge cases."""
    raw = tmp_path / "raw"
    raw.mkdir()
    for f in SAMPLE.glob("*.json.gz"):
        shutil.copy(f, raw / f.name)
    for f in EDGE.glob("*.json"):
        shutil.copy(f, raw / f.name)
    return raw
