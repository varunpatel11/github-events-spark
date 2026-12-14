from __future__ import annotations

import gzip
import io
from datetime import date

import pytest

from gh_events.config import file_name, hour_slots, is_hour_file, parse_file_name, url_for
from gh_events.download import RecordCounter, count_local, fetch


def test_hour_slots_cover_whole_days_in_utc():
    slots = hour_slots(date(2025, 1, 15), days=2)
    assert len(slots) == 48
    assert file_name(slots[0]) == "2025-01-15-0.json.gz"
    assert file_name(slots[-1]) == "2025-01-16-23.json.gz"
    assert url_for(slots[13]) == "https://data.gharchive.org/2025-01-15-13.json.gz"


def test_hours_override_days():
    assert len(hour_slots(date(2025, 1, 15), days=3, hours=5)) == 5
    with pytest.raises(ValueError):
        hour_slots(date(2025, 1, 15), hours=0)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("2025-01-15-0.json.gz", ("2025-01-15", 0)),
        ("/data/raw/2025-01-15-23.json.gz", ("2025-01-15", 23)),
        ("2025-01-15-14.json", ("2025-01-15", 14)),
    ],
)
def test_parse_file_name(name, expected):
    assert parse_file_name(name) == expected


@pytest.mark.parametrize("name", ["2025-01-15.json.gz", "2025-01-15-24.json.gz", "manifest.json"])
def test_parse_file_name_rejects(name):
    with pytest.raises(ValueError):
        parse_file_name(name)


def test_is_hour_file_skips_manifest_and_partial_downloads():
    assert is_hour_file("2025-01-15-3.json.gz")
    assert not is_hour_file("manifest.json")
    assert not is_hour_file("2025-01-15-3.json.gz.part")


def _count(payload: bytes, chunk: int) -> int:
    counter = RecordCounter()
    for i in range(0, len(payload), chunk):
        counter.feed(payload[i : i + chunk])
    return counter.finish()


@pytest.mark.parametrize("chunk", [1, 7, 1 << 20])
def test_record_counter_handles_multi_member_gzip_blank_lines_and_no_trailing_newline(chunk):
    first = gzip.compress(b'{"a":1}\n{"a":2}\n\n')
    second = gzip.compress(b'{"a":3}\n\n\n{"a":4}')  # second gzip member, no newline at the end
    assert _count(first + second, chunk) == 4


def test_record_counter_counts_blank_line_split_across_chunks():
    data = gzip.compress(b'{"a":1}\n\n{"a":2}\n')
    assert _count(data, 1) == 2


def test_count_local_reads_plain_json_lines(tmp_path):
    plain = tmp_path / "2025-01-15-14.json"
    plain.write_bytes(b'{"a":1}\n\n{"a":2}')
    assert count_local(plain)["records"] == 2


def test_fetch_and_count_local_agree(tmp_path):
    lines = b"".join(b'{"id":"%d"}\n' % i for i in range(2500))
    src = tmp_path / "src.json.gz"
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb") as gz:
        gz.write(lines)
    src.write_bytes(buffer.getvalue())

    entry = fetch(src.as_uri(), tmp_path / "out" / "2025-01-15-0.json.gz")
    assert entry["records"] == 2500
    assert entry["uncompressed_bytes"] == len(lines)
    assert (tmp_path / "out" / "2025-01-15-0.json.gz").read_bytes() == src.read_bytes()
    assert not list((tmp_path / "out").glob("*.part"))
    assert count_local(src)["records"] == 2500
