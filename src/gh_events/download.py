"""Parallel GH Archive downloader that counts records while it streams.

The manifest it writes (file, bytes, records) is the independent source the bronze row count is
reconciled against: the count comes from decompressing the bytes on the wire, not from Spark.
"""

from __future__ import annotations

import argparse
import json
import re
import time
import urllib.request
import zlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path

from gh_events.config import file_name, hour_slots, url_for

CHUNK_BYTES = 1 << 20
_BLANK_LINE = re.compile(rb"(?<=\n)\n")


class RecordCounter:
    """Counts non-blank newline-delimited records in a (possibly multi-member) gzip byte stream.

    With gzipped=False it counts a plain JSON-lines stream the same way.
    """

    def __init__(self, gzipped: bool = True) -> None:
        self._gzipped = gzipped
        self._inflater = zlib.decompressobj(zlib.MAX_WBITS | 16)
        self.records = 0
        self.uncompressed_bytes = 0
        self._last_byte = b"\n"

    def feed(self, data: bytes) -> None:
        if not self._gzipped:
            self._count(data)
            return
        while data:
            out = self._inflater.decompress(data)
            self._count(out)
            if not self._inflater.eof:
                return
            # End of one gzip member. Anything left over is the start of the next member.
            data = self._inflater.unused_data
            self._inflater = zlib.decompressobj(zlib.MAX_WBITS | 16)

    def _count(self, out: bytes) -> None:
        if not out:
            return
        self.uncompressed_bytes += len(out)
        newlines = out.count(b"\n")
        blanks = len(_BLANK_LINE.findall(out))
        if out[:1] == b"\n" and self._last_byte == b"\n":
            blanks += 1
        self.records += newlines - blanks
        self._last_byte = out[-1:]

    def finish(self) -> int:
        """Return the record count, including a final line without a trailing newline."""
        if self._gzipped:
            self._count(self._inflater.flush())
        if self._last_byte != b"\n":
            self.records += 1
            self._last_byte = b"\n"
        return self.records


def fetch(url: str, dest: Path, retries: int = 5, timeout: int = 120) -> dict:
    """Download `url` to `dest` atomically and return its manifest entry."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(dest.name + ".part")
    for attempt in range(1, retries + 1):
        started = time.perf_counter()
        counter = RecordCounter()
        size = 0
        try:
            request = urllib.request.Request(url, headers={"User-Agent": "github-events-spark/0.1"})
            with urllib.request.urlopen(request, timeout=timeout) as response, part.open("wb") as sink:
                while chunk := response.read(CHUNK_BYTES):
                    sink.write(chunk)
                    counter.feed(chunk)
                    size += len(chunk)
            records = counter.finish()
            part.replace(dest)
            return {
                "file": dest.name,
                "url": url,
                "bytes": size,
                "uncompressed_bytes": counter.uncompressed_bytes,
                "records": records,
                "seconds": round(time.perf_counter() - started, 2),
            }
        except Exception:
            part.unlink(missing_ok=True)
            if attempt == retries:
                raise
            time.sleep(min(30, 2**attempt))
    raise AssertionError("unreachable")


def count_local(path: Path) -> dict:
    """Manifest entry for a file already on disk (used for the committed sample)."""
    counter = RecordCounter(gzipped=path.suffix == ".gz")
    with path.open("rb") as source:
        while chunk := source.read(CHUNK_BYTES):
            counter.feed(chunk)
    return {
        "file": path.name,
        "url": None,
        "bytes": path.stat().st_size,
        "uncompressed_bytes": counter.uncompressed_bytes,
        "records": counter.finish(),
        "seconds": 0.0,
    }


def write_manifest(out_dir: Path, start: str, files: list[dict], download_seconds: float, downloaded: int) -> dict:
    manifest = {
        "start": start,
        "hours": len(files),
        "files": files,
        "total_bytes": sum(f["bytes"] for f in files),
        "total_uncompressed_bytes": sum(f["uncompressed_bytes"] for f in files),
        "total_records": sum(f["records"] for f in files),
        "download_seconds": round(download_seconds, 1),
        "downloaded_files": downloaded,
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def download_range(start: date, days: int, hours: int | None, out_dir: Path, workers: int = 8) -> dict:
    """Fetch every hour in the range in parallel and write `manifest.json` next to the files."""
    out_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = out_dir / "manifest.json"
    previous = {}
    if manifest_path.exists():
        previous = {f["file"]: f for f in json.loads(manifest_path.read_text())["files"]}

    slots = hour_slots(start, days, hours)
    entries: dict[str, dict] = {}
    todo = []
    for slot in slots:
        name = file_name(slot)
        cached = previous.get(name)
        if cached and (out_dir / name).exists() and (out_dir / name).stat().st_size == cached["bytes"]:
            entries[name] = cached
        else:
            todo.append(slot)

    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {pool.submit(fetch, url_for(slot), out_dir / file_name(slot)): slot for slot in todo}
        for future in as_completed(futures):
            entry = future.result()
            entries[entry["file"]] = entry
            print(f"fetched {entry['file']}: {entry['bytes'] / 1e6:.1f} MB, {entry['records']:,} records", flush=True)

    files = [entries[file_name(slot)] for slot in slots]
    return write_manifest(out_dir, start.isoformat(), files, time.perf_counter() - started, len(todo))


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="first UTC day, YYYY-MM-DD")
    parser.add_argument("--days", type=int, default=1)
    parser.add_argument("--hours", type=int, default=None, help="override: number of hours from --start")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=8)


def run(args: argparse.Namespace) -> None:
    manifest = download_range(args.start, args.days, args.hours, args.out, args.workers)
    print(
        f"{manifest['hours']} files, {manifest['total_bytes'] / 1e9:.2f} GB compressed, "
        f"{manifest['total_uncompressed_bytes'] / 1e9:.2f} GB JSON, {manifest['total_records']:,} records "
        f"in {manifest['download_seconds']} s"
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download a range of GH Archive hourly files")
    add_arguments(parser)
    run(parser.parse_args(argv))


if __name__ == "__main__":
    main()
