# Recovery runbook: Kloud Kart curated history

**Use this runbook from the project root in PowerShell.** No instructor drill has occurred. This runbook includes an isolated simulation; record actual instructor-drill evidence and write a separate post-mortem within one day.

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

`history` shows when a snapshot became current. `snapshots` shows the tableâ€™s committed snapshots and operations. Save the output before and after recovery; this is the evidence for whether a commit occurred.

## 2. Recover a job stopped during a table write

1. Confirm the Spark application has stopped and no other writer is active. Check `docker compose ps`, the application in History Server, and `docker compose logs --tail 200 spark`.
2. Inspect snapshots for every table the job could have written, not just the table named in the error. `build_curated.py` commits tables one at a time; earlier table commits can be visible even if a later step failed.
3. If the target tableâ€™s current snapshot is unchanged from the pre-run snapshot, the write did not commit. Rerun the appropriate build mode below.
4. If a new snapshot committed, validate its row counts and month scope against the run summary and source reconciliation. If it is valid, continue the remaining failed pipeline steps and verify all related tables. If it is wrong, record the known-good snapshot ID, roll back that table, then rerun the correct build.
5. A rollback creates a new current snapshot pointing to the chosen prior table state. Use the exact snapshot ID recorded from the table history; do not guess it:

```sql
CALL lake.system.rollback_to_snapshot('kloudkart.shopper_events', 123456789);
```

Repeat only for tables that need rollback. Iceberg can roll back only while the chosen snapshot and its files are retained. Snapshot expiration is currently opt-in and has not been run in this project.
6. Rerun and verify the affected table(s). Do not refresh promotion metrics or tell Adwoa the data is ready until the complete build has exit code 0 and the row-accounting checks pass.

### Clean up files left by an interrupted write

Uncommitted data files can remain in the table directory after a stopped write. They are invisible to readers until committed, but use storage.

1. Confirm the failed Spark application has stopped and no other writer is active. Record its stop time. Do not clean while a writer may still be active.
2. Identify the exact Iceberg table location. Compare its physical Parquet files with the paths in the table's files metadata table. Review the unreferenced candidates and confirm each is inside this table location. Save this pre-cleanup listing.
3. The SQL remove_orphan_files procedure enforces a minimum age of 24 hours. Use its dry_run => true option only when the cutoff meets that limit; it rejects a newer cutoff. For a just-failed run, do not claim this procedure performed a dry run.
4. For an immediate cleanup after the writer is confirmed dead, the Iceberg Action API accepts an exact cutoff. It has no dry-run phase, so run it only after the candidate-path review in step 2 and after confirming no concurrent writers. Set olderThan to the actual stop time (UTC), scoped to the exact table:

    from datetime import datetime
    table_name = "lake.kloudkart.shopper_events"
    stopped_at = datetime.fromisoformat("2026-12-16T11:25:00+00:00")
    table = spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
        spark._jsparkSession, table_name)
    actions = spark._jvm.org.apache.iceberg.spark.actions.SparkActions.get(
        spark._jsparkSession)
    result = actions.deleteOrphanFiles(table).olderThan(
        int(stopped_at.timestamp() * 1000)).execute()
    print(result.orphanFilesCount(), list(result.orphanFileLocations()))

Replace the table and stop time with the actual values. Save the returned paths and count. Compare them with the reviewed candidates; if they include unexpected paths, stop and investigate before running cleanup.
5. After cleanup, query the table's files metadata and Iceberg history again. Confirm the current snapshot and row count are unchanged and no reviewed unreferenced data files remain.
6. Routine maintenance uses the 30-day age cutoff. Do not use docker compose down -v for recovery.
## 3. Re-run one month safely

Run only after a successful full build exists. Reprocessing uses the requested monthâ€™s business-time range and overwrites that monthâ€™s partition in the curated tables; it must not replace other months. Use a unique summary filename:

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

`build_curated.py` runs `validate_source_schemas` before any curated table write. It checks every clickstream, order, and product Parquet schema plus the Finance and promotion CSV headers. An added, removed, renamed, or retyped field raises an `Unexpected schema` or `Unexpected columns` error showing the path and expected and actual fields. Parquet footer checks are cached and reused by the later file-selection steps. To run that preflight on its own, use `spark-submit /home/jovyan/work/jobs/build_curated.py --data-root /home/jovyan/data/history --validate-sources-only`. The pipeline must not silently infer the new schema.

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

## Code-specific drill notes (reviewed 2026-12-16)

- `build_curated.py` commits shopper_events and then event_replays as separate Iceberg writes. Each table commit is atomic, but an interrupted build can leave the two event tables on different logical runs. Inspect both histories and reconcile both row counts before resuming.
- Order processing begins only after both event writes and their reconciliation succeed. It writes order_line_versions before order_lines; a stop between those commits can leave their snapshots out of step. Full mode then writes finance corrections, products, and promotions one at a time. Inspect all tables in the attempted mode before declaring recovery complete.
- All source schema and CSV header checks run before any curated write. A schema-drift error therefore leaves curated tables unchanged. Later data-value checks and Spark write failures can still happen after earlier table commits; treat any such run as potentially partial and inspect every affected table history.
- `build_curated.py` writes its summary only after the pipeline returns successfully and Spark stops. A missing summary is expected for an interrupted/failed run and does not prove that no table committed. Use each table's Iceberg history as commit evidence.
- For the write drill, capture the pre-run current snapshot IDs for every table in scope before the instructor starts the job. After interruption, compare history and snapshot IDs, verify table row counts and month scope, and check whether Adwoa could query an inconsistent cross-table state. Keep analysts paused until all related tables are validated.
- Instructor-drill post-mortems must be based on actual drill evidence. The simulation reports are labeled separately and do not count as either instructor-drill report. Update the relevant runbook steps with observed recovery results and gaps after each actual drill.

## Simulation evidence (2026-12-16; not an instructor drill)

The interrupted-write and schema-drift simulations have separate reports in work/postmortems/. In the isolated drill, the interrupted overwrite left baseline snapshot 2629740057864098400 current and one row visible. The scratch table had 32 unreferenced Parquet files; the SQL orphan procedure rejected a same-day cutoff because of its 24-hour minimum. After reviewing the paths against the table files metadata, the Action API removed exactly those 32 files. A successful rerun committed 800,000 rows in snapshot 7385727616314469283. The original schema simulation ran before the all-source preflight was added and stopped during event discovery. The updated preflight now checks all source schemas before the first curated write; no production curated table or raw export was touched.

The preliminary orphan-helper attempt returned zero candidates because its fixture was absent; it was a no-op. That obsolete helper has been removed. The isolated simulation is not a substitute for either instructor drill.
