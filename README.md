# github-events-spark

[![CI](https://github.com/varunpatel11/github-events-spark/actions/workflows/ci.yml/badge.svg)](https://github.com/varunpatel11/github-events-spark/actions/workflows/ci.yml)

A PySpark batch pipeline over a full day of [GH Archive](https://www.gharchive.org/), every public
GitHub event for 24 hours, and four tuning experiments measured before and after on the same data:
a skewed join, broadcast vs sort-merge, the small-files problem and partition pruning.

Every number in [Results](#results) comes from one run of the
[`benchmark`](.github/workflows/benchmark.yml) workflow on a GitHub-hosted runner, with the run id
and runner spec next to it. The raw metrics (Spark stage, task and SQL metrics pulled from the
Spark REST API) are in that run's artifact.

## What it does

```mermaid
flowchart LR
    A[GH Archive<br/>24 hourly .json.gz] -->|download + count lines<br/>manifest.json| B[bronze<br/>Parquet by source hour<br/>corrupt rows kept]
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

RESULTS_PLACEHOLDER

## Run it

Requirements: Python 3.11+, Java 17+ for anything that starts Spark.

```bash
pip install -e ".[dev]"
make lint test            # ruff + pure-Python tests, no JVM
make test-spark           # Spark tests on local[2]
make sample-run           # pipeline + all experiments on the committed 2,000-event sample
```

A real range (one day needs about 3 GB of download and 10 GB of free disk):

```bash
gh-events download --start 2025-01-15 --days 1 --out data/raw
gh-events pipeline --raw data/raw --lake data/lake --report build/pipeline.json --driver-memory 10g
gh-events experiments --lake data/lake --report build/experiments.json --repeats 2 --driver-memory 10g
gh-events render --pipeline build/pipeline.json --experiments build/experiments.json
```

In CI:

- [`ci.yml`](.github/workflows/ci.yml) on every push: ruff, unit tests, Spark tests, then the whole
  pipeline and every experiment on the committed sample (correctness only).
- [`benchmark.yml`](.github/workflows/benchmark.yml), manual: downloads the chosen range, runs the
  pipeline and the experiments, renders the tables into the job summary and uploads every JSON
  report as an artifact.

```bash
gh workflow run benchmark.yml -f start_date=2025-01-15 -f days=1 -f repeats=2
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
