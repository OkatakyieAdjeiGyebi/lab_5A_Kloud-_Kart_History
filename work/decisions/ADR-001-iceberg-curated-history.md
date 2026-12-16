# ADR-001: Iceberg as the trusted curated history

- Status: Accepted
- Date: 2026-12-16

## Context
The raw export history is multi-schema, replayed, revised, and stored as thousands of Parquet files. Analysts need a stable SQL interface, while raw exports must remain unchanged.

## Decision
Keep the generated exports in the read-only Docker data volume. Use Spark to create canonical Iceberg tables in the separate lake volume. Treat the Iceberg tables as the query contract for analysis; keep source file lineage and raw values where the transformations need an audit trail.

## Consequences
Analysts can query a shared schema with Spark SQL. Full rebuilds and monthly reprocessing are repeatable. The warehouse and raw data have separate lifecycles. A lost warehouse can be rebuilt from preserved exports and scripts, but `docker compose down -v` deletes both project volumes and must not be used as routine recovery.

## Alternatives considered
- Query raw exports directly: rejected for routine analysis because schemas and duplicate/revision rules would be repeated by every analyst.
- Replace the raw exports during cleaning: rejected because it destroys source evidence and makes reconciliation harder.

## Measured layout follow-up

A deterministic 1% event sample was written to temporary Iceberg tables. Monthly ZSTD used 26 files and 23,977,776 bytes; an unpartitioned ZSTD table used 39 files and 24,057,584 bytes. For the 90-day query, month partitioning selected four files (3,716,614 bytes) instead of all 39 files (24,057,584 bytes). Monthly Snappy used 35,149,844 bytes, about 46% more than monthly ZSTD. The result supports the existing month transform and ZSTD choice for recent-window analysis; detailed measurements and limits are in work/runtime_report.md.
