# Recovery runbook: Kloud Kart curated history

**Use this runbook from the project root in PowerShell.** The instructor’s drills are not simulated here. Record the actual evidence during each drill, then write a post-mortem within one day.

## Data and table safety

- Raw exports are in Docker volume `kk-data` and must remain read-only. Do not move, rename, edit, or regenerate them during recovery.
- Iceberg tables and Spark event logs are in `kk-lake`. `docker compose down` keeps these volumes; never use `docker compose down -v` as a recovery step.
- Spark is pinned at 4 CPUs / 6 GiB. Do not change the limits for a measured run.
- A commit to one Iceberg table is atomic: readers see its previous snapshot or the committed snapshot, not a half-written table. The pipeline writes several tables in sequence, however, so Adwoa could query a newly committed events table while orders or reference tables are still on older snapshots. Keep analysts off the curated tables until the whole job exits successfully and its checks pass.

## 1. Decide whether a job finished

A curated build is complete only when all of these are true:

1. `spark-submit` returned exit code 0 in the terminal.
2. The unique summary JSON for that run exists and has the expected mode/month, counts, and elapsed times. Use a new summary path per attempt so an old file cannot look like a new result.
3. The Spark application is completed in `http://localhost:18080` (start the history server with `docker compose --profile history up -d spark-history`). Record its application ID. While running, the live UI is usually `http://localhost:4040`.
4. The latest snapshots and row counts for all tables written by the job are consistent with the summary.

If any condition is missing, mark the run incomplete. Capture the command, application ID, error, summary path, and time before recovery.

Useful Iceberg history queries (replace the table name with the table being inspected):

```sql
SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
FROM lake.kloudkart.shopper_events.history
ORDER BY made_current_at DESC;

SELECT snapshot_id, parent_id, committed_at, operation, summary
FROM lake.kloudkart.shopper_events.snapshots
ORDER BY committed_at DESC;
```

`history` shows when a snapshot became current. `snapshots` shows the table’s committed snapshots and operations. Save the output before and after recovery; this is the evidence for whether a commit occurred.

## 2. Recover a job stopped during a table write

1. Confirm the Spark application has stopped and no other writer is active. Check `docker compose ps`, the application in History Server, and `docker compose logs --tail 200 spark`.
2. Inspect snapshots for every table the job could have written, not just the table named in the error. `build_curated.py` commits tables one at a time; earlier table commits can be visible even if a later step failed.
3. If the target table’s current snapshot is unchanged from the pre-run snapshot, the write did not commit. Rerun the appropriate build mode below.
4. If a new snapshot committed, validate its row counts and month scope against the run summary and source reconciliation. If it is valid, continue the remaining failed pipeline steps and verify all related tables. If it is wrong, record the known-good snapshot ID, roll back that table, then rerun the correct build.
5. A rollback creates a new current snapshot pointing to the chosen prior table state. Use the exact snapshot ID recorded from the table history; do not guess it:

```sql
CALL lake.system.rollback_to_snapshot('kloudkart.shopper_events', 123456789);
```

Repeat only for tables that need rollback. Iceberg can roll back only while the chosen snapshot and its files are retained. Snapshot expiration is currently opt-in and has not been run in this project.
6. Rerun and verify the affected table(s). Do not refresh promotion metrics or tell Adwoa the data is ready until the complete build has exit code 0 and the row-accounting checks pass.

### Clean up files left by an interrupted write

Uncommitted data files can remain in the table directory after a stopped write. They are not visible to readers unless committed, but they use storage.

1. First confirm the failed application is stopped and there are no concurrent writers.
2. Record the failed application’s stop time. Run a dry scan on the affected table, using a cutoff after the failed job stopped:

```sql
CALL lake.system.remove_orphan_files(
  table => 'kloudkart.shopper_events',
  older_than => TIMESTAMP '2026-12-16 09:00:00',
  dry_run => true
);
```

Replace the example table and timestamp with the table and actual stop time from the drill. Inspect every returned path and confirm it is in that table’s Iceberg location and is not referenced by a committed snapshot. Do not run cleanup while any writer may still be active.
3. After reviewing the dry-run candidates, run the same procedure with the same cutoff and `dry_run => false`. Save the candidate list and result. If the scan lists unexpected files, stop and investigate instead of deleting them.
4. The routine `maintain_iceberg.py` cleanup uses a 30-day age cutoff. It is for routine maintenance; the drill-specific cleanup above uses the failure time after confirming there are no active writers.

## 3. Re-run one month safely

Run only after a successful full build exists. Reprocessing uses the requested month’s business-time range and overwrites that month’s partition in the curated tables; it must not replace other months. Use a unique summary filename:

```powershell
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_curated.py --mode month --month 2026-02 --summary /home/jovyan/work/month_recovery_2026-02_run1.json
```

Replace the month and `run1` with the target month and a unique filename for each attempt. Check exit code, summary, and snapshots. Compare target-month counts before/after and at least one adjacent month; the adjacent month must remain unchanged. For events, check the summary's raw, accepted, and replay counts. For orders, validate raw-version counts and corrected business-month line counts separately: the one-hour correction can move a line across a month boundary, so raw `order_ts` versions and corrected `order_month` lines need not have the same count. If any check fails, stop downstream reports and use section 2.

For a full rebuild, use a unique summary path with this command:

```powershell
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_curated.py --mode full --summary /home/jovyan/work/full_recovery_run1.json
```

Do not use a full rebuild to recover a month-only issue unless the month path cannot restore a consistent state.

## 4. Respond to a new export schema

`build_curated.py` validates every source file against an explicit schema in `check_file`. An added, removed, renamed, or retyped column raises an `Unexpected schema` error showing the file path, expected fields, and actual fields. The pipeline must not silently infer the new schema.

1. Preserve the new raw file and capture the exact error, file path, schema family, and source generation. Do not edit the read-only export to make the error disappear.
2. Do not publish reports from a failed run. Because the pipeline writes tables sequentially, inspect histories for all tables the attempted mode may already have committed.
3. Ask the data owner whether the field is a valid schema evolution and what it means. Update the explicit source contract and transformation deliberately, including unit, null, timestamp, and event-label handling where relevant. If its meaning is unknown, keep the job stopped and report the schema change clearly.
4. Validate the revised contract on the affected source family and rerun the affected month if its event/business dates are known; otherwise rerun the full build. Check row accounting, output types, sample values, and table histories before refreshing promotion metrics.
5. Record whether the drill passed (clear stop or correct handling), the tables committed before the stop, and any runbook gap. Never describe a schema failure as a successful run merely because an earlier table was written.

## 5. Refresh the promotion report after a successful curated build

```powershell
docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_promotion_performance.py --summary /home/jovyan/work/promotion_recovery_run1.json
```

Verify 74 promotion rows, sufficient control windows, and no unexpected null or zero metric changes. A failed curated run must be recovered before this report is refreshed.

## 6. Save evidence and update this runbook

For each drill, save terminal output, application ID, relevant before/after table histories, row counts, source schema error if any, orphan scan/deletion output, and the recovery commands. Put a separate blameless post-mortem in `work/postmortems/` within one day, using `work/postmortems/template.md`. Update this runbook with the actual drill result; do not fill in outcomes before the instructor runs the drill.
