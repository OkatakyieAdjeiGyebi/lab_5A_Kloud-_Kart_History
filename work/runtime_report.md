# Runtime and layout report

## Scope and machine limits

Measurements used the provided local containers: the baseline was limited to 2 CPUs and 2 GiB with no swap; the processing container was limited to 4 CPUs and 6 GiB. The full history contains 107,923,388 clickstream rows in 9,229 files and 5,310,290 order-export rows in 25 files. No cloud machine or raised container limits were used.

The original reporting logic is retained for the engine comparison. It does not deduplicate replays, apply Finance corrections, or correct shifted app timestamps; therefore its output is not the decision report. The curated promotion table is the business result.

## Laptop baseline

| Input scale | Events / orders | Result | Runtime | Highest sampled memory |
|---|---:|---|---:|---:|
| 2% development copy | 2,165,073 / 106,023 | Completed, 74 promotions | 37s | 1.098 GiB on repeat sample |
| 2.5% development copy | 2,701,753 / 131,493 | Completed, 74 promotions | 56s | 1.469 GiB |
| 3% development copy | Counts not captured in the run record | Killed with exit 137 while reading clickstream | 47.1s including startup | 1.631 GiB sampled before termination |
| Full history | 107,923,388 clickstream rows | Killed with exit 137; no report | 36.3s | 1.918 GiB sampled before termination |

The 2.5% run is the largest successful measured copy. Memory figures are Docker samples, not guaranteed process peaks. Full-history failure occurred while opening 9,229 clickstream files.

## Same report in Spark

A fresh 2% comparison produced 74 promotion rows in both engines; views, carts, purchases, orders, net revenue, and view-to-buy matched for all promotions (revenue tolerance 0.01 GHS).

On full history, the first raw-report run took 120.247 seconds in the History Server, with 53 stages, 1,104 tasks, zero failed stages, and sampled memory of 3.052 GiB. After correcting the broadcast hint placement, the tuned run took 115.157 seconds, with 37 stages, 1,101 tasks, zero failed stages, and sampled memory of 3.23 GiB. The 5.090-second (4.2%) improvement came with identical 74-row output. The tuned application ID is local-1797361127566; its event log is available in the project History Server at http://localhost:18080.

This evidence supports that the full raw report fits within the provided local processing container. It does not show that a paid cluster is needed at current volume. A separate threefold curated-build trial exceeded 20 minutes before it was stopped; see `work/scale3/benchmark.md`.

## Tuning comparison

The same raw-report job and development input were run in fresh applications. All configurations returned the same 74 rows, byte-for-byte identical CSV output.

| Shuffle partitions | Adaptive execution | Runtime | Promotions | Change from 200 / on |
|---:|---|---:|---:|---:|
| 200 | On | 63.5s | 74 | Baseline |
| 64 | On | 57.3s | 74 | 9.8% faster |
| 200 | Off | 79.2s | 74 | 24.7% slower |

These are development-copy measurements, so the 64-partition setting is not asserted as the full-history optimum. The curated build currently uses 200 shuffle partitions and leaves adaptive execution at its default. The separate full-history join-hint comparison is the stronger production-scale tuning result above. The run did not capture shuffle spill or task-skew metrics; this report makes no claim that either caused the observed timing changes.

## File-layout experiment

The reproducible experiment reads the existing curated event table and selects 1,075,454 rows using pmod(hash(event_id),100)=0 across all months. It writes three temporary Iceberg layouts in a separate local warehouse, using a 32 MiB target file size. The query covers 90 business days, 4 July through 1 October 2026. Each query has one warm-up and three measured runs. Reported scan bytes are the physical sizes of eligible Iceberg data files after partition pruning: an upper bound before Parquet row-group and column pruning.

| Layout | Files | Total bytes | Average file | 90-day eligible files / bytes | Write time¹ | Median query |
|---|---:|---:|---:|---:|---:|
| Month partition, ZSTD | 26 | 23,977,776 | 922,222 B | 4 / 3,716,614 B | 9.06s | 0.28s |
| Unpartitioned, ZSTD | 39 | 24,057,584 | 616,861 B | 39 / 24,057,584 B | 38.26s | 0.35s |
| Month partition, Snappy | 26 | 35,149,844 | 1,351,917 B | 4 / 5,424,925 B | 31.78s | 0.25s |

Month partitioning reduced eligible physical file bytes by about 85% versus unpartitioned ZSTD for this 90-day query. Snappy used about 46% more bytes than ZSTD for the same monthly layout. The sub-second query timings are warm local-cache measurements and are indicative only; the file selection and byte totals are the stronger result. Single-pass write times varied between layouts and are retained in work/file_layout_benchmark.json rather than used as the selection criterion.

The curated event table uses an Iceberg month transform on event_month and ZSTD compression. The large events write targets 128 MiB files and avoids an additional distribution shuffle. Existing maintenance evidence records 51 event data files after the prior build/maintenance checks. The sample benchmark's files are smaller than its target because each sampled month has little data.

## Improvement beyond the brief

The 90-day daily-by-category query in work/adwoa/analyst_improvement.sql was run against the curated tables. It returned 360 date/category rows from 4 July through 1 October 2026, totaling 11,873,853 views, 1,620,162 cart adds, 751,255 purchase events, 585,327 orders, and GHS 866,280,011.77 corrected net revenue. The validation result is work/adwoa/improvement_validation.json. This reuses the existing Iceberg history and does not rebuild it.

The separate threefold-volume curated-build trial and its limits are documented in work/scale3/benchmark.md.

¹ Single write measurements are sensitive to warm-up and local runtime variance; use file size and partition-pruned bytes as the primary layout results.

## Target check and decision

- Full curated build: 15m 02s in the History Server, within 20 minutes. Its matching run summary reports 753.7 seconds for events and 142.3 seconds for orders/reference (14m 56s combined; the few-second difference is application setup and timing boundaries).
- February 2026 month reprocess: 2m 07s in the History Server, within 3 minutes. Its phase summary totals 122.3 seconds.
- Promotion metrics refresh: 84.2 seconds in the retained summary.
- At current volume, the provided local setup meets the brief; there is no measured case for renting a cluster.
- At threefold volume, the current build exceeded 20 minutes and was still writing its first large table when stopped. Its eventual completion time is unknown. Tune and rerun before choosing new hardware or cloud spend.

## Reproducible evidence

- Per-file source manifest: work/source_inventory.json
- Full source reconciliation: work/reconciliation_summary.json
- Curated full/month summaries: work/build_summary_hashcheck_2026-12-15.json and work/build_summary_month_2026-02.json
- Full raw-report before/after summaries and CSVs: work/adwoa/adwoa_spark_history_2026-12-15.json and work/adwoa/adwoa_spark_history_tuned_2026-12-15.json
- Shuffle/AQE runs and identical-output hashes: work/adwoa/tuning_comparison.json
- Layout job and results: work/jobs/benchmark_layouts.py and work/file_layout_benchmark.json
- Threefold input and build evidence: work/scale3/benchmark.md, work/scale3/generator_truth.json, and work/scale3/source_inventory.json
- Laptop trials and UI measurements: this report's recorded runs and the event logs in the History Server
