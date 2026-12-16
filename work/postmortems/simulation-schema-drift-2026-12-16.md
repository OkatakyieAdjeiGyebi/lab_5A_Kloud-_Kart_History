# Simulation post-mortem: source schema drift

**Date:** 2026-12-16 (UTC)
**Type:** Isolated source-discovery simulation; not an instructor drill or production incident
**Outcome:** Stopped safely with a clear schema error

## Summary

I placed a temporary legacy clickstream Parquet export beside a scratch history tree. It contained all expected legacy fields plus a new column named new_column. The curated pipeline's build_events source-discovery path stopped in check_file before creating either scratch event table.

## Timeline

| Time (UTC) | Event or action | Evidence |
|---|---|---|
| 11:30 | Created a temporary export under /tmp/kk_incident_schema_20261216/clickstream/year=2026/month=12 | Expected legacy fields plus new_column |
| 11:30 | Called build_events with the scratch history and scratch event-table names | ValueError began Unexpected schema and named the file |
| 11:30 | Checked the actual schema and target tables | Expected fields and actual fields printed; new_column appeared only in actual schema; neither target table existed |
| 11:30 | Removed the temporary fixture | Fixture directory absent |

## Impact on Nana's numbers

None. The fixture was under container /tmp and the build constants were pointed at catalog drill2 scratch table names. No curated production table or raw source was changed; no report was published.

## Detection

The explicit Parquet footer contract rejected the export before Spark read its payload. The error identified the file and displayed expected and actual Arrow fields. The check occurred during source discovery, before either event table write.

## Recovery and runbook review

- The pipeline stopped clearly; no recovery or rollback was needed because it created no target tables.
- The runbook correctly says to preserve the export, report the exact schema change, and inspect table histories because later-stage schema errors can happen after earlier tables commit.
- At the time of this simulation, schema discovery ran as each source family was read, so an order schema error in a full run could follow committed event writes. Follow-up action: `build_curated.py` now preflights all Parquet source schemas and required CSV headers before the first curated table write; footer results are cached and reused during processing.

## Contributing factors

The source contract intentionally rejects any added, removed, renamed, or retyped field. This makes a schema change visible and prevents silent assumptions about a new field's meaning.

## Follow-up actions

| Action | Owner/role | Due date | Status/evidence |
|---|---|---|---|
| Record the expected/actual schema and confirm safe stop before table creation | Pipeline maintainer | 2026-12-16 | Done; this report |
| Preflight all source schemas and required CSV headers before any curated write | Pipeline maintainer | 2026-12-16 | Done in `work/jobs/build_curated.py`; development-history preflight verified |
| Ask data owner to define and approve any real schema evolution before changing the contract | Data owner / pipeline maintainer | When a real export changes | Pending |
| Run actual instructor dropped-export drill and save the exact error and table histories | Lab operator | When scheduled | Pending; simulation is not a substitute |

## Runbook update

Section 4 retains the explicit-schema stop procedure. Section 6 points to this simulation evidence and keeps actual instructor outcomes separate.
