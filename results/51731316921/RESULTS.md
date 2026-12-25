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

Data quality: 22/22 checks passed. Bronze 16,247,803 rows = 0 corrupt + 0 rejected + 13 duplicates + 16,247,790 silver. Bots excluded from gold: 5,541,610 events.

| Experiment | Variant | Best wall time | Key evidence |
|---|---|---|---|
| Skewed join | sort_merge_no_aqe | 4.8 s | join stage: 200 tasks, max task 1,259 ms vs median 32 ms (x39.34) |
| Skewed join | aqe_skew_join | 4.6 s | join stage: 205 tasks, max task 272 ms vs median 32 ms (x8.5); AQE split 1 skewed partition(s) into 6 reads |
| Skewed join | salted_no_aqe | 6.9 s (+ 3.6 s hot-key detection = 10.5 s total) | join stage: 200 tasks, max task 179 ms vs median 60 ms (x2.98) |
| | profile | | top key `github-actions[bot]` = 20.07% of 16,247,790 rows; predicted partition skew x59.3; 6 hot keys salted |
| Broadcast vs sort-merge (20,000-row dim) | sort_merge | 4.3 s | SortMergeJoin; shuffle written 158.0 MB |
| Broadcast vs sort-merge (20,000-row dim) | broadcast_hash | 0.9 s | BroadcastHashJoin; shuffle written 0.0 MB |
| Small files | naive | write 164.6 s, read 7.8 s | 14,400 files, avg 0.071 MB, 14,400 under 1 MB |
| Small files | compact | write 42.3 s, read 0.7 s | 72 files, avg 7.603 MB, 0 under 1 MB |
| Partition pruning | timestamp_filter | 0.5 s | files read 72, bytes read 547.4 MB |
| Partition pruning | partition_filter | 0.1 s | files read 1, bytes read 9.9 MB |
