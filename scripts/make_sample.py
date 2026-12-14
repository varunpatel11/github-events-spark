"""Build the small committed sample in sample/gharchive from real GH Archive hours.

Streams the first N events of each hour (stops reading after that, so it never downloads the
whole file), scrubs them and writes gzip files with the original names, plus manifest.json.

Scrubbing: every field named "email" is replaced and every string longer than 200 characters
(commit messages, issue and PR bodies) is truncated. Ids, logins, repos, types and timestamps
are kept as they are; the pipeline only reads those.

    python scripts/make_sample.py --hours 2025-01-15-12 2025-01-15-13 --events 1000
"""

from __future__ import annotations

import argparse
import gzip
import json
import urllib.request
from pathlib import Path

from gh_events.download import count_local, write_manifest

MAX_TEXT = 200


def scrub(value):
    if isinstance(value, dict):
        return {k: ("redacted@example.invalid" if k == "email" else scrub(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(v) for v in value]
    if isinstance(value, str) and len(value) > MAX_TEXT:
        return value[:MAX_TEXT]
    return value


def sample_hour(hour: str, events: int, out_dir: Path) -> int:
    url = f"https://data.gharchive.org/{hour}.json.gz"
    request = urllib.request.Request(url, headers={"User-Agent": "github-events-spark/0.1"})
    written = 0
    with urllib.request.urlopen(request, timeout=120) as response, gzip.GzipFile(fileobj=response) as lines:
        out_path = out_dir / f"{hour}.json.gz"
        with gzip.open(out_path, "wt", encoding="utf-8") as sink:
            for line in lines:
                sink.write(json.dumps(scrub(json.loads(line)), separators=(",", ":")) + "\n")
                written += 1
                if written >= events:
                    break
    return written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--hours", nargs="+", required=True, help="GH Archive hours like 2025-01-15-12")
    parser.add_argument("--events", type=int, default=1000)
    parser.add_argument("--out", type=Path, default=Path("sample/gharchive"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    for hour in args.hours:
        print(hour, sample_hour(hour, args.events, args.out))
    files = [count_local(args.out / f"{hour}.json.gz") for hour in args.hours]
    # The manifest's counts come from decompressing the files, independently of Spark.
    write_manifest(args.out, args.hours[0][:10], files, 0.0, 0)


if __name__ == "__main__":
    main()
