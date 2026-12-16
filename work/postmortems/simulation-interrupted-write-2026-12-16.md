# Simulation post-mortem: interrupted Iceberg write

**Date:** 2026-12-16 (UTC)
**Type:** Isolated scratch simulation; not an instructor drill or production incident
**Outcome:** Recovered to the expected scratch result

## Summary

A Spark overwrite of a dedicated one-row Iceberg scratch table was killed while 40 delayed partitions were writing 800,000 rows. The previous snapshot stayed current and visible. I inspected and removed unreferenced files, then reran the scratch write successfully.

## Timeline

| Time (UTC) | Event or action | Evidence |
|---|---|---|
| 11:23:50 | Created baseline table | Snapshot 2629740057864098400; operation overwrite; one visible row |
| 11:24:46 | Started 800,000-row overwrite across 40 delayed partitions | Application intentional-scratch-write-interruption; WRITE_STARTED marker |
| About 11:25 | Killed Spark driver PID 37695 while write was active | No completion marker |
| 11:26:56 | Checked the table's own history and row count | Only baseline snapshot current; one row visible |
| 11:26:56 | Tried SQL orphan procedure dry run using fresh cutoff | Rejected because procedure requires a 24-hour minimum interval |
| 11:28 | Compared physical paths with Iceberg files metadata and removed reviewed scratch orphans | 33 Parquet files on disk; one referenced; 32 unreferenced; Action API removed exactly 32 |
| 11:29:19 | Reran the scratch write and verified the result | 800,000 rows; snapshot 7385727616314469283, parent 2629740057864098400 |

## Impact on Nana's numbers

None. The scratch table was in catalog drill2 under container /tmp/kk_incident_drill_20261216. No production curated table or raw export changed. Adwoa's report was not refreshed.

## Detection

The missing completion marker and stopped Spark driver triggered inspection. Iceberg history showed the original snapshot remained current, and the table returned its original single row. The physical table directory contained 32 new Parquet files absent from the table's files metadata.

## Recovery and runbook review

- The last committed table state was correct, so rollback was unnecessary. After reviewing the exact scratch paths, I removed the 32 orphans and reran the job.
- Snapshot history and row-count guidance worked.
- The runbook's earlier SQL dry-run instruction was wrong for a fresh cutoff: Iceberg 1.11 rejects procedure cutoffs less than 24 hours old.
- I updated the runbook to describe the 24-hour procedure limit and immediate Action API recovery. The Action API has no dry run, so the runbook now requires checking the exact table location and comparing candidate files against Iceberg's files metadata first.
- This was a scratch catalog simulation; it did not interrupt the production build or test multi-table recovery.

## Contributing factors

The SQL procedure's minimum file age was missing from the original runbook. Iceberg's atomic snapshot commit kept the previous result visible even though individual task files had been written.

## Follow-up actions

| Action | Owner/role | Due date | Status/evidence |
|---|---|---|---|
| Correct orphan cleanup guidance and record recovery evidence | Pipeline maintainer | 2026-12-16 | Done in work/runbooks/recovery.md and this report |
| Run actual instructor interruption drill and record production table histories | Lab operator | When scheduled | Pending; simulation is not a substitute |

## Runbook update

Section 2 now explains the SQL procedure age limit, reviewed candidate-path check, Action API cleanup, and post-cleanup snapshot verification.
