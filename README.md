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

From [benchmark run 49465818874](https://github.com/varunpatel11/github-events-spark/actions/runs/49465818874)
(`start_date=2025-01-14`, `days=3`, `repeats=3`), run on commit `cae9c5a`. Raw outputs are committed under [`results/49465818874/`](results/49465818874/) (`pipeline.json`, `experiments.json`, `manifest.json`, `runner.txt`, `disk.txt`, `RESULTS.md`) so the numbers stay publicly verifiable after the workflow artifact expires.
The tables below are `gh-events render` output for that run's `pipeline.json` and
`experiments.json`. "Best wall time" is the fastest of 3 runs.

- Run: GitHub Actions run `49465818874`
- Runner: GitHub-hosted `ubuntu26`, 4 vCPU, 15.6 GB RAM
- Engine: Spark 4.1.4 (`local[*]`), Java 17.0.21.1, driver memory 10g, Python 3.12.16

| Input | Value |
|---|---|
| GH Archive hours | 72 files from 2025-01-14 |
| Compressed (gzip) | 7.90 GB |
| Uncompressed JSON | 59.04 GB |
| Events (lines) | 16,247,803 |
| Download | 487.9 s |

| Step | Wall time | Rows | Output files | Output size | Shuffle written |
|---|---|---|---|---|---|
| bronze_write | 146.8 s | 16,247,803 | 72 | 591.4 MB | 0.0 MB |
| silver_write | 72.4 s | 16,247,790 | 72 | 537.0 MB | 3,912.6 MB |
| gold_write | 29.7 s | n/a | n/a | n/a | 652.0 MB |

Bronze parsed 402 MB/s of JSON (101 MB/s per core). All pipeline steps including checks: 273.9 s.

Data quality: 18/18 error gates passed, 3/3 warning thresholds passed, 1 informational metric (`silver_bot_rows` = 5,541,610; 22/22 checks in `pipeline.json`, where run `49465818874` recorded `silver_bot_rows` as `severity: "warn"` with `expected: null`; `quality.py` now labels it `"info"`). Bronze 16,247,803 rows = 0 corrupt + 0 rejected + 13 duplicates + 16,247,790 silver. Bots excluded from gold: 5,541,610 events.

| Experiment | Variant | Best wall time | Key evidence |
|---|---|---|---|
| Skewed join | sort_merge_no_aqe | 4.1 s | join stage: 200 tasks, max task 1,227 ms vs median 29 ms (x42.31) |
| Skewed join | aqe_skew_join | 4.2 s | join stage: 205 tasks, max task 284 ms vs median 30 ms (x9.47); AQE split 1 skewed partition(s) into 6 reads |
| Skewed join | salted_no_aqe | 5.7 s (+ 2.5 s hot-key detection = 8.2 s total) | join stage: 200 tasks, max task 205 ms vs median 55 ms (x3.73) |
| | profile | | top key `github-actions[bot]` = 20.07% of 16,247,790 rows; predicted partition skew x59.3; 6 hot keys salted |
| Broadcast vs sort-merge (20,000-row dim) | sort_merge | 3.7 s | SortMergeJoin; shuffle written 157.9 MB |
| Broadcast vs sort-merge (20,000-row dim) | broadcast_hash | 0.8 s | BroadcastHashJoin; shuffle written 0.0 MB |
| Small files | naive | write 113.2 s, read 5.8 s | 14,400 files, 1,018.4 MB total, avg 0.071 MB, 14,400 under 1 MB |
| Small files | compact | write 34.1 s, read 0.5 s | 72 files, 537.0 MB total, avg 7.459 MB, 0 under 1 MB |
| Partition pruning | timestamp_filter | 0.3 s | files read 72, bytes read 537.1 MB |
| Partition pruning | partition_filter | 0.1 s | files read 1, bytes read 9.6 MB |

In every experiment, all variants returned the same rows (row count plus checksum).

What the run shows:

- **Broadcast join.** Controlled benchmark with auto-broadcast disabled (`autoBroadcastJoinThreshold=-1` and `adaptive.autoBroadcastJoinThreshold=-1`) on both variants; explicitly broadcasting the 20,000-row (366 KB) dimension cut the join from 3.7 s to 0.8 s and shuffle from 157.9 MB to ~0 (455 B). In default Spark (10 MB threshold), a 366 KB table is already auto-broadcast without a hint.
- **Small files.** Writing straight after a 200-partition shuffle produced 14,400 files of
  0.071 MB on average (**1.02 GB total**). Repartitioning by date and hour first produced 72 files
  of 7.459 MB (**537 MB total**). The write went from 113.2 s to 34.1 s, and the same query over
  the table from 5.8 s to 0.5 s. *Confound:* compaction also cut total Parquet bytes nearly in half
  (better compression/dictionary encoding across larger row groups), so the 11.0x read speedup
  (5.774 s to 0.525 s in `experiments.json`) reflects both reduced file-open/footer overhead and fewer bytes scanned—not file count alone.
- **Partition pruning.** Filtering one hour on the partition columns read 1 file and 9.6 MB. The
  same filter on the timestamp column read all 72 files and 537.1 MB (0.1 s against 0.3 s).
- **Skew.** `github-actions[bot]` alone is 20.07% of silver rows. AQE's skew join split the hot
  partition into 6 reads and cut the slowest join task from 1,227 ms to 284 ms, but wall time
  did not improve (4.1 s without AQE, 4.2 s with it). On 4 cores the stage is bound by total task
  time, not by its slowest task ([DESIGN.md, section 4](docs/DESIGN.md#4-skew)). Manual salting
  evened the tasks out further but was slower, 5.7 s join time (**~8.2 s total** including 2.5 s
  hot-key detection in `experiments.json`), because it adds work: its tasks ran 20.8 s
  in total against 14.4 s for the baseline.

Note on post-run fixes: `pipeline.py` now persists intermediate DataFrames to eliminate the
redundant bronze (2x in `silver_write`) and silver (5x in `gold_write`) scans seen in run
`49465818874`, and `metrics.py` now reads `planDescription=true` to capture AQE join operators
(run `49465818874` logged `join_operators: []` for `aqe_skew_join`). Numbers above remain from run
`49465818874` (`cae9c5a`) until the next manual benchmark workflow run.

Limits: one run, on one GitHub-hosted runner with 4 vCPU, with Spark in local mode (driver and
executors in one JVM, so no network shuffle). Absolute times on a cluster will differ. File
counts, bytes scanned and task-time ratios carry over better than wall-clock times.

**Scaling arithmetic, not a measurement.** All pipeline steps took 273.9 s on 4 vCPU:
273.9 s x 4 = 1,095.6 vCPU-seconds, about 0.30 vCPU-hours for three days or 0.10 a day. Scaled
linearly to 100x one day, that is about 10 vCPU-hours a day. It leaves out the download (487.9 s),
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
