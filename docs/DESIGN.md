# Design notes

Why the pipeline is shaped the way it is, what each tuning choice trades off, and what would change
on a real cluster at 100x the volume. Measured numbers live in the README's Results section; this
document quotes only the few it needs, from the same benchmark run (51731316921).

## 1. Input and scope

GH Archive publishes one gzip file of newline-delimited JSON per UTC hour. Each line is one public
GitHub event (push, pull request, star, fork, issue comment and about 10 other types).

The benchmark uses three days from 2025-01-14. Later dumps are much smaller: the 12:00 UTC file is
120.3 MB on 2025-01-15 and 4.9 MB on 2026-11-04 (`Content-Length` of each file). January 2025 has
the pull-request payloads the PR merge latency table needs (104,352 to 105,366 merged PRs a day in
the benchmark) and enough volume to make the tuning problems visible.

Scope is limited by the runner, not the code: one day is about 2.6 GB of gzip that inflates to
about 19.7 GB of JSON (the benchmark's three days: 7.90 GB and 59.04 GB).
`gh-events download --days N` takes any range.

## 2. Layers

| Layer | Grain | Partitioning | Written by |
|---|---|---|---|
| bronze | one row per input line, including unparseable ones | `src_date`, `src_hour` (source file hour) | `bronze.write_bronze` |
| silver | one row per event id | `event_date`, `event_hour` (event time, UTC) | `silver.build_silver` + `write_partitioned` |
| gold | per day, per day-hour-type, per day-repo | none (small) | `gold.GOLD_TABLES` |

### Bronze: keep everything, decide nothing

- **Explicit schema.** Schema inference would read the whole input once more just to guess types,
  and a single odd hour could change a column type. The declared schema
  (`schema.RAW_EVENT_SCHEMA`) keeps only the fields downstream needs; GH Archive payloads have
  hundreds of fields, and parsing them all into nested Parquet would multiply bronze size for no use.
- **PERMISSIVE mode with `_corrupt_record`.** A line that does not parse is stored with its raw
  text instead of failing the job (FAILFAST) or vanishing (DROPMALFORMED). Silver drops those
  rows; the data-quality step counts them and fails the job above a threshold (0.1 % by default).
- **Schema drift.** New fields are ignored and missing fields arrive as null, so drift never breaks
  the load. To make it visible anyway, `pipeline.drift_probe` infers a schema from a 5 % sample of
  the first hour and diffs it against the declared one: new top-level fields, declared fields never
  seen, and incompatible type changes (for example `actor.id` arriving as a string). The result is
  in the report; it warns, it does not fail.
- **Partitioned by source hour.** Re-running one hour file rewrites exactly one partition
  (`partitionOverwriteMode=dynamic`), so backfills are idempotent.
- **Gzip is not splittable.** Each hour file is one task, so read parallelism is capped by the
  number of files (24 a day). With 4 cores that is fine: the benchmark's bronze write ran 72
  tasks. On a cluster with hundreds of cores, one day would leave most of them idle: you would
  read many days at once, or land the data in a splittable form first (the bronze Parquet is that
  form).

### Silver: one clean row per event

- **Rejects.** Rows without a usable key (no event id that casts to a number, no type, no
  timestamp, no actor or repo id) are counted as rejected. `try_cast` turns a malformed id into a
  null instead of an exception, which matters under Spark 4's default ANSI mode.
- **Deterministic dedup.** GH Archive occasionally repeats an event. `row_number()` over
  `event_id`, ordered by source file then timestamp, keeps the earliest copy. `dropDuplicates`
  would keep an arbitrary one, so two runs could write different rows.
- **Bot rule** (`bots.py`): `[bot]` suffix (GitHub App accounts, authoritative), then a naming
  convention (`-bot`, `_robot`, ...), then volume: more than 500 events in one clock hour flags
  the actor for that UTC day. Silver keeps bots and records `is_bot` and `bot_reason`; gold
  excludes them. Keeping them in silver means the rule can change without reloading anything.
- **Partitioned by event time.** Queries ask about when things happened, not when a file landed.

### Gold

Five small tables over human events: daily active actors and repos with day-over-day change
(`lag`), hourly activity by type with share of day and a trailing 3-hour average (window frames),
top repos by stars and forks per day (`dense_rank`, `lag` for the previous day), PR merge latency
percentiles and buckets, and a push to PR-opened to PR-merged funnel per day.

**Redundant-scan fix (verified in run `51731316921`).** In baseline run `49465818874`
(`cae9c5a5`), `silver_write` scanned bronze **twice** (`files_read: 144`, 1.18 GB) because
`flag_bots` self-joined the uncached `deduplicate(flatten(bronze))` frame, and `gold_write`
scanned silver **five times** (`files_read: 360`, 2.69 GB) across the five gold builders.
`pipeline.py` now persists both intermediate DataFrames (`StorageLevel.MEMORY_AND_DISK`) and
unpersists them in `finally:` blocks. Run `51731316921` (`dc53d34`) verified `files_read: 72`
for `silver_write` (591 MB), `files_read: 72` for `gold_write` (547 MB), and `files_read: 6`
for `gold_checks` (gold tables only).

## 3. Data quality and reconciliation

Every layer reconciles with the one before it, and the first with a count Spark did not produce:

```
manifest records (counted by inflating the bytes during download)  == bronze rows
bronze rows == corrupt + rejected + duplicates + silver rows
silver rows where not is_bot == sum(gold.hourly_activity.events) == sum(gold.daily_activity.events)
```

Plus: event ids unique in silver, no nulls in key columns, hours in 0..23, top repos unique per
day. Error checks raise `DataQualityError` and fail the job after the report is written, so a
failed run still uploads its evidence. Warnings (events outside the requested window, negative
PR latency) are reported only.

## 4. Skew

`events JOIN dim_actor ON actor_id` is the skewed join. A handful of automation accounts emit a
large share of all public events; `github-actions[bot]` alone was 20.07 % of silver rows in the
benchmark. In a sort-merge join every row with the same key goes to the same shuffle partition, so
one task does far more work than the rest. The experiment predicts the partition sizes before running
(`pmod(hash(actor_id), n)` is exactly how Spark's hash partitioner assigns rows) and then measures
the join stage's task-time distribution from the Spark REST API.

Three variants, all checked to return identical rows (count plus `bit_xor(xxhash64(...))`):

1. **Sort-merge join, AQE off.** The baseline.
2. **AQE skew join.** At runtime AQE sees that one shuffle partition is more than
   `skewedPartitionFactor` times the median and larger than `skewedPartitionThresholdInBytes`,
   splits it into several tasks and replicates the matching partition of the other side. The
   defaults (5x and 256 MB) are tuned for cluster-sized partitions; in the benchmark the join
   shuffled 183.2 MB into 200 partitions, under 1 MB each on average, so the absolute threshold is
   lowered to 4 MB. Coalescing is switched off so the partition count matches the baseline.
3. **Salting, AQE off.** Keys with more rows than an average partition get `ceil(rows / average)`
   salts; their fact rows get a random salt and their dimension row is copied once per salt.
   Detecting hot keys costs an extra aggregation (`hot_key_detection_wall_s`: `3.594 s` in run
   `51731316921`, `2.485 s` in `49465818874`), making end-to-end cost `~10.5 s` in `51731316921`
   (`6.925 s` join + `3.594 s` detection).

**Metrics collector fix (verified in run `51731316921`).** Run `49465818874` recorded
`join_operators: []` for `aqe_skew_join` because Spark's `/sql?details=true&planDescription=false`
omitted the AQE-rewritten join node from `nodes`. `metrics.py` now requests `planDescription=true`
and falls back to parsing the final `AdaptiveSparkPlan isFinalPlan=true` physical plan section;
run `51731316921` captured `join_operators: ["SortMergeJoin"]`.

When to use which: AQE is free to turn on and handles skewed sort-merge and shuffled-hash joins,
but not skewed aggregations, windows, or the preserved side of an outer join. Salting works
everywhere but needs to know the hot keys and multiplies the small side. For skewed
aggregations, two-stage aggregation (aggregate by key and salt, then by key) is the same idea.

**Why the wall-clock effect is small on 4 cores.** A stage cannot finish faster than its slowest
task, nor faster than total work divided by cores. With 4 cores the second bound dominates unless
one partition holds more than about a quarter of the work; the straggler is partly hidden behind
other tasks. In the benchmark the baseline join stage's tasks ran 9,112 ms in total, about 2.3 s
per core, while the slowest task took 1,259 ms, so splitting that task could not shorten the stage
much. With 400 cores the first bound dominates and the straggler is the stage time. So the
reported max/median task ratio is the more portable number; the wall-clock change is specific to
this runner.

## 5. Join strategy

`events JOIN top-20,000 repos` compares a sort-merge join (both sides shuffled and sorted) with a
broadcast hash join (the small side is collected and sent to every task; the big side is not
shuffled at all). The SQL plan metrics confirm which operator ran and the stage metrics show the
shuffle bytes avoided.

Broadcast is right while the small side fits comfortably in driver and executor memory; Spark's
default threshold is 10 MB and AQE can also switch to broadcast at runtime once it sees the real
size of a shuffled side. Past a few hundred MB a broadcast costs more than it saves: it is
collected through the driver and held in memory once per executor.

## 6. Small files and file sizing

Writing a date/hour partitioned table straight after a 200-partition shuffle makes every task
write one file into every hour folder: up to 200 x 24 files per day, most of them tiny. Readers
then pay per-file costs (listing, opening, footer reads, task scheduling) many times over.

The fix used in silver: `repartition(event_date, event_hour)` before the write, so each hour is
one task and one file, with `maxRecordsPerFile` capping a file near the target size. The
experiment writes both layouts from the same data and runs the same query on each.

Trade-off: hash repartitioning by partition columns puts a whole hour in one task. An hour much
larger than the target would make one huge task; at that point repartition by
`(event_date, event_hour, salt)` or use the `REBALANCE` hint, which lets AQE split large
partitions and merge small ones. Table formats do this at write time: Iceberg's
`write.distribution-mode=hash` with `write.target-file-size-bytes`, or Delta's optimized writes.

At this dataset's size one hour of silver is only about 7.6 MB (7.603 MB on average in the
benchmark, 10.1 MB at most), so silver files are
below the 128 MB target by construction. Partitioning by hour is chosen for the pruning experiment
and for the 100x case; at this volume, date-only partitioning would give better-sized files.

Note on the benchmark confound: in run `51731316921`, the naive layout wrote 1,018.3 MB across
14,400 files while the compact layout wrote 547.4 MB across 72 files. The ~1.9x drop in compressed
bytes (larger row groups and dictionary/RLE pages) contributes to the read speedup alongside fewer
file opens and footer reads. Isolating file-count overhead alone would require padding or writing
identical total compressed bytes under both layouts.

## 7. Partition pruning

Selecting one hour by `event_date` and `event_hour` lets Spark skip every other folder at
planning time. Filtering by `created_at` selects the same rows but Spark has to list and open
every file; Parquet min/max statistics let it skip row groups inside each file, but not the files
themselves. The experiment records files and bytes read from the scan's SQL metrics.

With Iceberg, hidden partitioning (`PARTITIONED BY hours(created_at)`) makes the timestamp filter
prune too, so users do not have to know the partition columns.

## 8. What changes at 100x

100x one benchmark day is about 263 GB of gzip, about 2.0 TB of JSON and about 540 million events
a day (the benchmark averaged 2.63 GB, 19.68 GB and 5,415,934 events a day). Per-core throughput
measured here is in the README; the shape of the changes:

- **Compute.** Databricks jobs compute or EMR on EC2 with autoscaling and spot workers for the
  stateless stages; a driver sized for planning, not data. One hour file per task still caps
  parallelism, so read many hours at once or ingest continuously (Auto Loader, or a small
  per-hour job) instead of one big daily batch.
- **Incremental, not full refresh.** Process each new hour as it lands; dedup against a short
  lookback window (events repeat within hours, not months) with a `MERGE` instead of a global
  window over all history.
- **Table format.** Iceberg or Delta instead of plain Parquet folders: atomic commits, schema
  evolution recorded in the table, time travel for reprocessing, and hidden partitioning.
- **Compaction.** Hourly writes still produce small files over time. Schedule
  `rewrite_data_files` (Iceberg) or `OPTIMIZE` (Delta), and cluster by `repo_id` or `actor_id`
  (Z-order / liquid clustering) so per-repo queries skip most files.
- **Skew becomes the critical path.** With hundreds of cores a 20 % key is a single task holding
  up the whole stage, so AQE skew handling (with its default thresholds) and salting for skewed
  aggregations stop being optional.
- **Cost.** The README turns this run's pipeline time into vCPU-hours for the 100x volume (about
  15 a day, by linear scaling); on spot capacity that is a small daily bill compared to keeping a
  cluster up, so the default is a job cluster per run that terminates when done.
