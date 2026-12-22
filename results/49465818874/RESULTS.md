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

Data quality: 22/22 checks passed. Bronze 16,247,803 rows = 0 corrupt + 0 rejected + 13 duplicates + 16,247,790 silver. Bots excluded from gold: 5,541,610 events.

| Experiment | Variant | Best wall time | Key evidence |
|---|---|---|---|
| Skewed join | sort_merge_no_aqe | 4.1 s | join stage: 200 tasks, max task 1,227 ms vs median 29 ms (x42.31) |
| Skewed join | aqe_skew_join | 4.2 s | join stage: 205 tasks, max task 284 ms vs median 30 ms (x9.47); AQE split 1 skewed partition(s) into 6 reads |
| Skewed join | salted_no_aqe | 5.7 s | join stage: 200 tasks, max task 205 ms vs median 55 ms (x3.73) |
| | profile | | top key `github-actions[bot]` = 20.07% of 16,247,790 rows; predicted partition skew x59.3; 6 hot keys salted |
| Broadcast vs sort-merge (20,000-row dim) | sort_merge | 3.7 s | SortMergeJoin; shuffle written 157.9 MB |
| Broadcast vs sort-merge (20,000-row dim) | broadcast_hash | 0.8 s | BroadcastHashJoin; shuffle written 0.0 MB |
| Small files | naive | write 113.2 s, read 5.8 s | 14,400 files, avg 0.071 MB, 14,400 under 1 MB |
| Small files | compact | write 34.1 s, read 0.5 s | 72 files, avg 7.459 MB, 0 under 1 MB |
| Partition pruning | timestamp_filter | 0.3 s | files read 72, bytes read 537.1 MB |
| Partition pruning | partition_filter | 0.1 s | files read 1, bytes read 9.6 MB |
