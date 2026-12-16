# Isolated threefold-volume rebuild trial

## Purpose and setup

The assignment asks whether the 20-minute full curated rebuild target still holds at roughly three times current volume. The shipped generator caps its scale at 2. For this trial only, a temporary copy inside the Spark container raised the validation cap to 3; no checked-in source or original export was changed. The scaled history was generated under `/home/jovyan/data/triple`, and the build used the separate Iceberg warehouse `/home/jovyan/lake/warehouse_triple` plus a dedicated Spark event-log directory. Spark remained at 4 CPUs and 6 GiB.

## Input validation

The per-file inventory found 323,905,752 clickstream rows compared with 107,923,388 in the original history (3.001×), and 15,928,907 order-export rows compared with 5,310,290 (3.000×). The generated export totals 6,097,077,975 bytes across 9,319 files. Source schemas matched their existing contracts. Generation took 585 seconds; generation time is separate from the rebuild target.

Evidence: `scale3_generator_truth.json` and `scale3_source_inventory.json`.

## Build result

The full curated build started at 12:58:33 UTC on 16 December 2026 as Spark application `local-1797425914309`. At 13:21:09 UTC, after about 22m37s, it was deliberately stopped: the 20-minute target had already been exceeded and the build was still in the initial `shopper_events` write. The live UI showed 13 of 337 tasks complete and zero failed tasks. No final build summary was produced, so 22m37s is a lower bound; this is not a completed end-to-end runtime.

Docker samples reached 5.894 GiB of the 6 GiB container limit. This is the highest observed sample, not a guaranteed peak. A captured replay-detection stage sample showed 45 of 332 tasks complete, zero failed tasks, 25.3 GB of memory bytes spilled, and 1.64 GB spilled to disk. The dedicated event log is in `kk-lake:/home/jovyan/lake/spark-events/scale3/eventlog_v2_local-1797425914309/events_1_local-1797425914309.zstd`.

The stopped write had produced 32 uncommitted Parquet files totaling 859,203,959 bytes in the scratch table directory. That directory had no Iceberg metadata or committed snapshot. After confirming the Spark process had stopped, I removed the scratch table directory. The original warehouse and raw history were not targeted, and promotion metrics were not refreshed from the incomplete build. The 3× input folder and its inventory remain available for a controlled rerun.

## Decision

The current local setup met the rebuild target at today's volume, but this version of the pipeline did not meet it within 20 minutes at threefold volume. Its eventual completion time is unknown. Engineering should tune the replay-detection shuffle and the large events write, then repeat the same isolated benchmark. If it still misses the target, compare optimized local capacity with rented capacity before committing to spend. This trial does not prove that an optimized pipeline cannot meet the target.
