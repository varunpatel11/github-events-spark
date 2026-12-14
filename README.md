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

From [benchmark run 49290005072](https://github.com/varunpatel11/github-events-spark/actions/runs/49290005072)
(`start_date=2025-01-14`, `days=3`, `repeats=3`), on the same code as commit `35c89d7`. The one
later commit, `c7c77d0`, only adds the "Bronze parsed" line to the report renderer; it does not
change what the pipeline or the experiments do. The tables below are `gh-events render` output for
that run's `pipeline.json` and `experiments.json`. "Best wall time" is the fastest of 3 runs.

- Run: GitHub Actions run `49290005072`
- Runner: GitHub-hosted `ubuntu26`, 2 vCPU, 7.7 GB RAM
- Engine: Spark 4.1.4 (`local[*]`), Java 17.0.21.1, driver memory 5g, Python 3.12.16

| Input | Value |
|---|---|
| GH Archive hours | 72 files from 2025-01-14 |
| Compressed (gzip) | 7.90 GB |
| Uncompressed JSON | 59.04 GB |
| Events (lines) | 16,247,803 |
| Download | 711.1 s |

| Step | Wall time | Rows | Output files | Output size | Shuffle written |
|---|---|---|---|---|---|
| bronze_write | 351.8 s | 16,247,803 | 72 | 591.4 MB | 0.0 MB |
| silver_write | 181.4 s | 16,247,790 | 72 | 537.0 MB | 3,912.6 MB |
| gold_write | 67.2 s | n/a | n/a | n/a | 648.8 MB |

Bronze parsed 168 MB/s of JSON (84 MB/s per core). All pipeline steps including checks: 651.9 s.

Data quality: 22/22 checks passed. Bronze 16,247,803 rows = 0 corrupt + 0 rejected + 13 duplicates + 16,247,790 silver. Bots excluded from gold: 5,541,610 events.

| Experiment | Variant | Best wall time | Key evidence |
|---|---|---|---|
| Skewed join | sort_merge_no_aqe | 9.3 s | join stage: 200 tasks, max task 1,428 ms vs median 33 ms (x43.27) |
| Skewed join | aqe_skew_join | 9.4 s | join stage: 205 tasks, max task 311 ms vs median 32 ms (x9.72); AQE split 1 skewed partition(s) into 6 reads |
| Skewed join | salted_no_aqe | 13.0 s | join stage: 200 tasks, max task 279 ms vs median 62 ms (x4.5) |
| | profile | | top key `github-actions[bot]` = 20.07% of 16,247,790 rows; predicted partition skew x59.3; 6 hot keys salted |
| Broadcast vs sort-merge (20,000-row dim) | sort_merge | 8.4 s | SortMergeJoin; shuffle written 157.9 MB |
| Broadcast vs sort-merge (20,000-row dim) | broadcast_hash | 1.6 s | BroadcastHashJoin; shuffle written 0.0 MB |
| Small files | naive | write 317.7 s, read 14.9 s | 14,400 files, avg 0.071 MB, 14,400 under 1 MB |
| Small files | compact | write 86.3 s, read 1.0 s | 72 files, avg 7.459 MB, 0 under 1 MB |
| Partition pruning | timestamp_filter | 0.8 s | files read 72, bytes read 537.1 MB |
| Partition pruning | partition_filter | 0.3 s | files read 1, bytes read 9.6 MB |

In every experiment, all variants returned the same rows (row count plus checksum).

What the run shows:

- **Broadcast join.** Broadcasting the 20,000-row dimension cut the join from 8.4 s to 1.6 s and
  the shuffle from 157.9 MB to 0.
- **Small files.** Writing straight after a 200-partition shuffle produced 14,400 files of
  0.071 MB on average. Repartitioning by date and hour first produced 72 files of 7.459 MB. The
  write went from 317.7 s to 86.3 s, and the same query over the table from 14.9 s to 1.0 s.
- **Partition pruning.** Filtering one hour on the partition columns read 1 file and 9.6 MB. The
  same filter on the timestamp column read all 72 files and 537.1 MB (0.3 s against 0.8 s).
- **Skew.** `github-actions[bot]` alone is 20.07% of silver rows. AQE's skew join split the hot
  partition into 6 reads and cut the slowest join task from 1,428 ms to 311 ms, but wall time
  did not improve (9.3 s without AQE, 9.4 s with it). On 2 cores the stage is bound by total task
  time, not by its slowest task ([DESIGN.md, section 4](docs/DESIGN.md#4-skew)). Manual salting
  evened the tasks out further but was slower, 13.0 s, because it adds work: its tasks ran 23.9 s
  in total against 16.9 s for the baseline.

Limits: one run, on one GitHub-hosted runner with 2 vCPU, with Spark in local mode (driver and
executors in one JVM, so no network shuffle). Absolute times on a cluster will differ. File
counts, bytes scanned and task-time ratios carry over better than wall-clock times.

**Scaling arithmetic, not a measurement.** All pipeline steps took 651.9 s on 2 vCPU:
651.9 s x 2 = 1,303.8 vCPU-seconds, about 0.36 vCPU-hours for three days or 0.12 a day. Scaled
linearly to 100x one day, that is about 12 vCPU-hours a day. It leaves out the download (711.1 s),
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
Spark's shuffle scratch space or the experiments' copies. The benchmark used a 5g driver on a
7.7 GB machine.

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
