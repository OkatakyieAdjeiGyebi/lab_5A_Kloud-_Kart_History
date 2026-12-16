# Pandas promotion report runs

## 2% development history

- Date: 15 December 2026
- Dataset: `/home/jovyan/data/dev` (scale 0.02)
- Program: `analyst_promo_report.py` via the Compose `pandas` service
- Runtime limit: 2 CPUs, 2 GiB memory
- Result: success (exit code 0), 74 promotions written to `work/baseline_report.csv`
- Input: 2,154,793 shopper events and 105,482 order lines
- Script duration: 39 seconds; total command duration including startup: 41.7 seconds
- Peak memory: not captured on this original successful run. A repeat run peaked at a sampled 1.098 GiB / 2 GiB; its exit code could not be retrieved because Docker removed the detached container.

## 2.5% development history

- Date: 15 December 2026
- Dataset: `/home/jovyan/data/dev025` (scale 0.025), generated for this run in 20 seconds
- Program: `analyst_promo_report.py` via the Compose `pandas` service
- Runtime limit: 2 CPUs, 2 GiB memory
- Result: success (exit code 0), 74 promotions written to `work/baseline_report.csv`
- Input: 2,701,753 events and 131,493 order lines
- Script duration: 56 seconds; total command duration including startup: 59.6 seconds
- Peak sampled memory: 1.469 GiB / 2 GiB (Docker samples taken about every 0.5 seconds)

## 3% development history

- Date: 15 December 2026
- Dataset: `/home/jovyan/data/dev03` (scale 0.03), generated in 19 seconds
- Program: `analyst_promo_report.py` via the Compose `pandas` service
- Runtime limit: 2 CPUs, 2 GiB memory
- Result: failed with exit code 137 while reading the clickstream files; no promotion report was produced by this run
- Peak sampled memory before termination: 1.631 GiB / 2 GiB (Docker samples taken about every 0.5 seconds)
- Total command duration including startup: 47.1 seconds

## Execution engine

The original report was measured with Pandas in the Compose `pandas` container. A Spark implementation now measures the same raw-report definitions; the full-history Spark results and small-copy equivalence check are recorded below.

## Full-history Pandas baseline (fresh measurement)

- Date: 15 December 2026
- Dataset: `/home/jovyan/data/history` in the Docker data volume (read-only)
- Program: original `analyst_promo_report.py`, Compose `pandas` service, pinned 2 CPUs / 2 GiB with no swap
- Result: killed with exit code 137 after 36.3 seconds while reading the 9,229 clickstream Parquet files; no report was produced
- Highest observed Docker memory sample before termination: 1.918 GiB / 2 GiB. This is a sampled value, not a guaranteed peak.

## Fresh 2% Pandas/Spark equivalence run

- Dataset: `/home/jovyan/data/dev`, same raw input for both programs
- Pandas: 2,165,073 events and 106,023 order lines; 74 promotions; script duration 37 seconds; exit code 0
- Spark equivalent: Spark 4.1.2, pinned 4 CPUs / 6 GiB; 74 promotions; script duration 52.1 seconds (History Server application duration 55.5 seconds)
- Comparison: all 74 promotions matched; zero differences in views, cart adds, purchases, orders, net revenue, or view-to-buy ratio (revenue tolerance 0.01 GHS)
- Note: these fresh dev row counts differ from the earlier 2% run recorded above. Treat the measurements in this section as belonging to the current contents of the Docker `dev` volume.

## Full-history Spark equivalent and tuning

The new `work/jobs/adwoa_report_spark.py` reads the raw exports and preserves Adwoa's report definitions. It intentionally does not deduplicate replay events, apply Finance corrections, or correct shifted app timestamps; this makes it suitable for baseline comparison, not as the trusted curated report.

- Dataset: `/home/jovyan/data/history`; 9,229 clickstream files and 25 order export files
- Initial Spark run: 116.8 seconds in the script; 120.247 seconds in Spark History Server; 53 stages, 1,104 tasks, zero failed stages; sampled memory reached 3.052 GiB / 6 GiB
- Tuning: moved the broadcast hint from the unsupported left side of the outer join to the aggregated metrics side
- Tuned Spark run: 111.8 seconds in the script; 115.157 seconds in Spark History Server; 37 stages, 1,101 tasks, zero failed stages; sampled memory reached 3.23 GiB / 6 GiB
- Tuning result: 5.090 seconds (4.2%) lower History Server duration; all 74 output rows match the initial Spark output exactly
- Full-history Spark output: `work/adwoa_spark_history_tuned_2026-12-15.csv`
- Timings: `work/adwoa_spark_history_tuned_2026-12-15.json`; application ID `local-1797361127566`; view details at `http://localhost:18080`
- Small-copy comparison artifacts: `work/baseline_report_dev02.csv`, `work/adwoa_spark_dev02.csv`, and `work/adwoa_spark_dev02_summary.json`

## Performance-target check

- Full curated rebuild: 15m 02s in Spark History Server, within the 20-minute target.
- February 2026 curated monthly reprocess: 2m 07s in Spark History Server, within the 3-minute target for the curated month.
- Promotion metrics refresh: latest measured run was 1m 44s. It is a separate full refresh of the promotion metrics table. Adding that measured duration to the monthly curated run gives about 3m 52s, so a combined month-plus-report refresh has not been shown to meet a 3-minute end-to-end target. The monthly curated-table target itself did pass.
- Comparison caveat: the Pandas baseline runs at 2 CPUs / 2 GiB while Spark runs at 4 CPUs / 6 GiB, as pinned by the lab. The small-copy run is slower in Spark due to startup and scheduling overhead; the meaningful full-history outcome is that Spark completed in about 1m 55s while Pandas was killed by its memory limit.
