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
