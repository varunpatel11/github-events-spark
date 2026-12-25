# github-events-spark

[![CI](https://github.com/varunpatel11/github-events-spark/actions/workflows/ci.yml/badge.svg)](https://github.com/varunpatel11/github-events-spark/actions/workflows/ci.yml)

A PySpark batch pipeline over three days of [GH Archive](https://www.gharchive.org/) (72 hourly
files from 2025-01-14, 16,247,803 public GitHub events), and four tuning experiments measured
before and after on the same data: a skewed join, broadcast vs sort-merge, the small-files problem
and partition pruning.

Every number in [Results](#results) comes from one run of the
[`benchmark`](.github/workflows/benchmark.yml) workflow on a GitHub-hosted runner, with the run id
and runner spec next to it. The raw metrics (Spark stage, task and SQL metrics pulled from the
Spark REST API) are in that run's artifact.

## What it does

```mermaid
flowchart LR
    A[GH Archive<br/>hourly .json.gz] -->|download + count lines<br/>manifest.json| B[bronze<br/>Parquet by source hour<br/>corrupt rows kept]
    B -->|reject unkeyable rows<br/>dedup by event id<br/>flag bots| C[silver<br/>typed events<br/>by event date / hour]
    C -->|humans only| D[gold<br/>daily activity, hourly by type,<br/>top repos, PR merge latency,<br/>push to PR funnel]
    B -. reconcile .-> Q{{data-quality gates}}
    C -. reconcile .-> Q
    D -. reconcile .-> Q
    C --> E[experiments<br/>skew, broadcast,<br/>small files, pruning]
    E --> R[(metrics JSON<br/>artifact)]
```

- **bronze**: raw JSON to Parquet with an explicit schema. Lines that do not parse are kept in
  `_corrupt_record`, not dropped. Partitioned by the hour of the source file, so re-running an hour
  overwrites one partition.
- **silver**: rows that cannot be keyed are rejected and counted, duplicates removed
  deterministically (`row_number` over event id), payload fields flattened and typed, and bots
  flagged by a [documented rule](src/gh_events/bots.py). Partitioned by event date and hour.
- **gold**: five tables over human events, built with window functions (`lag`, `dense_rank`,
  `row_number`, trailing frames, `percentile_approx`).
- **data quality**: every layer reconciles with the one before it, and bronze reconciles with a
  line count taken while downloading, outside Spark. Duplicate ids, null keys or a lost row fail
  the job.
- **metrics**: each step runs under its own Spark job group. Afterwards the collector reads that
  group's stages, task-time quantiles and SQL plan metrics (join operator, files and bytes scanned)
  from the Spark UI's REST API and writes them to JSON.

Design choices and trade-offs, and what changes at 100x on Databricks or EMR:
[docs/DESIGN.md](docs/DESIGN.md).

## Results

From [benchmark run 51731316921](https://github.com/varunpatel11/github-events-spark/actions/runs/51731316921)
(`start_date=2025-01-14`, `days=3`, `repeats=3`), run on commit `dc53d34`. Raw outputs are committed under [`results/51731316921/`](results/51731316921/) (`pipeline.json`, `experiments.json`, `manifest.json`, `runner.txt`, `disk.txt`, `RESULTS.md`) so the numbers stay publicly verifiable after the workflow artifact expires. (Prior baseline run [`49465818874`](results/49465818874/) on `cae9c5a` is kept for comparison.)
The tables below are `gh-events render` output for that run's `pipeline.json` and
`experiments.json`. "Best wall time" is the fastest of 3 runs.

- Run: GitHub Actions run `51731316921`
- Runner: GitHub-hosted `ubuntu26`, 4 vCPU, 15.6 GB RAM
- Engine: Spark 4.1.4 (`local[*]`), Java 17.0.21.1, driver memory 10g, Python 3.12.16

| Input | Value |
|---|---|
| GH Archive hours | 72 files from 2025-01-14 |
| Compressed (gzip) | 7.90 GB |
| Uncompressed JSON | 59.04 GB |
| Events (lines) | 16,247,803 |
| Download | 648.6 s |

| Step | Wall time | Rows | Output files | Output size | Shuffle written |
|---|---|---|---|---|---|
| bronze_write | 182.0 s | 16,247,803 | 72 | 591.4 MB | 0.0 MB |
| silver_write | 124.5 s | 16,247,790 | 72 | 547.4 MB | 3,748.4 MB |
| gold_write | 64.9 s | n/a | n/a | n/a | 649.9 MB |

Bronze parsed 324 MB/s of JSON (81 MB/s per core). All pipeline steps including checks: 401.2 s.

Data quality: 18/18 error gates passed, 3/3 warning thresholds passed, 1 informational metric (`silver_bot_rows` = 5,541,610, `severity: "info"`; 22/22 checks in `pipeline.json`). Bronze 16,247,803 rows = 0 corrupt + 0 rejected + 13 duplicates + 16,247,790 silver. Bots excluded from gold: 5,541,610 events.

| Experiment | Variant | Best wall time | Key evidence |
|---|---|---|---|
| Skewed join | sort_merge_no_aqe | 4.8 s | join stage: 200 tasks, max task 1,259 ms vs median 32 ms (x39.34) |
| Skewed join | aqe_skew_join | 4.6 s | join stage: 205 tasks, max task 272 ms vs median 32 ms (x8.5); AQE split 1 skewed partition(s) into 6 reads (`SortMergeJoin`) |
| Skewed join | salted_no_aqe | 6.9 s (+ 3.6 s hot-key detection = 10.5 s total) | join stage: 200 tasks, max task 179 ms vs median 60 ms (x2.98) |
| | profile | | top key `github-actions[bot]` = 20.07% of 16,247,790 rows; predicted partition skew x59.3; 6 hot keys salted |
| Broadcast vs sort-merge (20,000-row dim) | sort_merge | 4.3 s | SortMergeJoin; shuffle written 158.0 MB |
| Broadcast vs sort-merge (20,000-row dim) | broadcast_hash | 0.9 s | BroadcastHashJoin; shuffle written 0.0 MB |
| Small files | naive | write 164.6 s, read 7.8 s | 14,400 files, 1,018.3 MB total, avg 0.071 MB, 14,400 under 1 MB |
| Small files | compact | write 42.3 s, read 0.7 s | 72 files, 547.4 MB total, avg 7.603 MB, 0 under 1 MB |
| Partition pruning | timestamp_filter | 0.5 s | files read 72, bytes read 547.4 MB |
| Partition pruning | partition_filter | 0.1 s | files read 1, bytes read 9.9 MB |

In every experiment, all variants returned the same rows (row count plus checksum).

What the run shows:

- **Single-scan pipeline fixes verified.** Compared with run `49465818874`, persisting intermediates cut `silver_write` bronze reads from 144 files (2x, 1.18 GB) to **72 files (1x, 591 MB)**, `gold_write` silver reads from 360 files (5x, 2.69 GB) to **72 files (1x, 547 MB)**, and `gold_checks` reads from 78 files to **6 files** (gold tables only).
- **Broadcast join.** Controlled benchmark with auto-broadcast disabled (`autoBroadcastJoinThreshold=-1` and `adaptive.autoBroadcastJoinThreshold=-1`) on both variants; explicitly broadcasting the 20,000-row (366 KB) dimension cut the join from 4.3 s to 0.9 s and shuffle from 158.0 MB to ~0 (455 B). In default Spark (10 MB threshold), a 366 KB table is already auto-broadcast without a hint.
- **Small files.** Writing straight after a 200-partition shuffle produced 14,400 files of
  0.071 MB on average (**1.02 GB total**). Repartitioning by date and hour first produced 72 files
  of 7.603 MB (**547 MB total**). The write went from 164.6 s to 42.3 s, and the same query over
  the table from 7.8 s to 0.7 s. *Confound:* compaction also cut total Parquet bytes by ~46%
  (better compression/dictionary encoding across larger row groups), so the 11.7x read speedup
  (7.783 s to 0.666 s in `experiments.json`) reflects both reduced file-open/footer overhead and fewer bytes scanned—not file count alone.
- **Partition pruning.** Filtering one hour on the partition columns read 1 file and 9.9 MB. The
  same filter on the timestamp column read all 72 files and 547.4 MB (0.1 s against 0.5 s).
- **Skew.** `github-actions[bot]` alone is 20.07% of silver rows. AQE's skew join (`SortMergeJoin`,
  now captured via `planDescription=true`) split the hot partition into 6 reads and cut the slowest
  join task from 1,259 ms to 272 ms, while wall time barely moved (4.8 s without AQE, 4.6 s with
  it). On 4 cores the stage is bound by total task time, not by its slowest task
  ([DESIGN.md, section 4](docs/DESIGN.md#4-skew)). Manual salting evened the tasks out further but
  was slower, 6.9 s join time (**10.5 s total** including 3.6 s hot-key detection), because it adds
  work: its tasks ran 23.9 s in total against 16.1 s for the baseline.

Limits: one run per commit, on a GitHub-hosted runner with 4 vCPU, with Spark in local mode (driver
and executors in one JVM, so no network shuffle). Wall-clock times vary across runners (for example,
the download took 648.6 s in `51731316921` vs 487.9 s in `49465818874`), so file counts, bytes
scanned and task-time ratios carry over better than absolute seconds.

**Scaling arithmetic, not a measurement.** All pipeline steps took 401.2 s on 4 vCPU:
401.2 s x 4 = 1,604.8 vCPU-seconds, about 0.45 vCPU-hours for three days or 0.15 a day. Scaled
linearly to 100x one day, that is about 15 vCPU-hours a day. It leaves out the download (648.6 s),
the experiments and any cluster overhead.

## Run it

Requirements: Python 3.11+, Java 17+ for anything that starts Spark.

```bash
pip install -e ".[dev]"
make lint test            # ruff + pure-Python tests, no JVM
make test-spark           # Spark tests on local[2]
make sample-run           # pipeline + all experiments on the committed 2,000-event sample
```

A real range, here the benchmark's three days. That is 7.90 GB to download; on the benchmark
runner the raw files took 7.4G on disk and bronze plus silver 570M + 517M (`du -h`), not counting
Spark's shuffle scratch space or the experiments' copies. The benchmark used a 10g driver on a
15.6 GB machine.

```bash
gh-events download --start 2025-01-14 --days 3 --out data/raw
gh-events pipeline --raw data/raw --lake data/lake --report build/pipeline.json --driver-memory 5g
gh-events experiments --lake data/lake --report build/experiments.json --repeats 3 --driver-memory 5g
gh-events render --pipeline build/pipeline.json --experiments build/experiments.json
```

In CI:

- [`ci.yml`](.github/workflows/ci.yml) on every push: ruff, unit tests, Spark tests, then the whole
  pipeline and every experiment on the committed sample (correctness only).
- [`benchmark.yml`](.github/workflows/benchmark.yml), manual: downloads the chosen range, runs the
  pipeline and the experiments, renders the tables into the job summary and uploads every JSON
  report as an artifact.

```bash
gh workflow run benchmark.yml -f start_date=2025-01-14 -f days=3 -f repeats=3
```

## Layout

```
src/gh_events/
  download.py     parallel downloader; counts records while streaming -> manifest.json
  schema.py       explicit event schema + schema-drift diff
  bronze.py       raw JSON -> Parquet, corrupt rows kept, partitioned by source hour
  silver.py       reject, dedup, flatten, bot flag; partitioned writer (naive vs compact)
  bots.py         the bot rule, Spark-free
  gold.py         five gold tables
  quality.py      data-quality checks and reconciliation
  metrics.py      Spark REST API collector: stages, task quantiles, SQL metrics, file stats
  experiments.py  skew join, broadcast join, small files, partition pruning
  pipeline.py     bronze -> silver -> gold with gates, writes the JSON report
  report.py       JSON -> Markdown tables
sample/gharchive  two real GH Archive hours, first 1,000 events each, emails and long text scrubbed
tests/            pure-Python tests and `spark`-marked tests (CI runs both)
```

## Data and licence

GH Archive data is public GitHub event data, published by Ilya Grigorik at gharchive.org. The
committed sample keeps ids, logins, repo names, types and timestamps; email fields are replaced and
strings over 200 characters truncated ([scripts/make_sample.py](scripts/make_sample.py)).

Code: MIT.

## Built with AI assistance

Designed and directed by Varun Patel; AI tools (Claude) assisted with drafting code, tests and documentation under review.
