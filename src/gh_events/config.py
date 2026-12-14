"""Date ranges, GH Archive file names and lake paths. Pure Python, no Spark import."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

GHARCHIVE_BASE_URL = "https://data.gharchive.org"

# GH Archive names files YYYY-MM-DD-H.json.gz with an unpadded hour (0..23), in UTC.
FILE_NAME_RE = re.compile(r"(?P<date>\d{4}-\d{2}-\d{2})-(?P<hour>\d{1,2})\.json(?:\.gz)?$")

# Same pattern for Spark's regexp_extract over the file path (Java regex syntax).
SPARK_FILE_DATE_RE = r"(\d{4}-\d{2}-\d{2})-(\d{1,2})\.json"

# Hadoop glob for the reader: hour files only, so manifest.json and *.part downloads are skipped.
RAW_GLOB = "????-??-??-*.{json,json.gz}"


def hour_slots(start: date, days: int = 1, hours: int | None = None) -> list[datetime]:
    """Return the UTC hours to fetch: `hours` if given, else `days` * 24, starting at 00:00 of `start`."""
    total = hours if hours is not None else days * 24
    if total <= 0:
        raise ValueError("range must cover at least one hour")
    base = datetime(start.year, start.month, start.day, tzinfo=UTC)
    return [base + timedelta(hours=i) for i in range(total)]


def file_name(slot: datetime) -> str:
    return f"{slot:%Y-%m-%d}-{slot.hour}.json.gz"


def url_for(slot: datetime) -> str:
    return f"{GHARCHIVE_BASE_URL}/{file_name(slot)}"


def is_hour_file(name: str) -> bool:
    return FILE_NAME_RE.search(name) is not None


def parse_file_name(name: str) -> tuple[str, int]:
    """Return (date, hour) from a GH Archive file name or path."""
    match = FILE_NAME_RE.search(name)
    if not match:
        raise ValueError(f"not a GH Archive file name: {name}")
    hour = int(match["hour"])
    if not 0 <= hour <= 23:
        raise ValueError(f"hour out of range in {name}")
    return match["date"], hour


@dataclass(frozen=True)
class LakePaths:
    """Directory layout of the local lake. Each layer is a Hive-style partitioned Parquet dataset."""

    root: Path

    @property
    def bronze(self) -> Path:
        return self.root / "bronze" / "events"

    @property
    def silver(self) -> Path:
        return self.root / "silver" / "events"

    def gold(self, table: str) -> Path:
        return self.root / "gold" / table

    @property
    def scratch(self) -> Path:
        """Experiment outputs; safe to delete."""
        return self.root / "_bench"
