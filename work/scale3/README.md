# Threefold scale-up trial

This folder contains the reproducible evidence and decision for the isolated
threefold-volume trial:

- `benchmark.md` records the setup, build result, and limits of the measurement.
- `generator_truth.json` records what the temporary scale-3 generator created.
- `source_inventory.json` records row counts, schemas, and file sizes for that input.

The generated exports are stored in the Docker data volume at
`/home/jovyan/data/triple`, separate from the normal history. The trial's
Iceberg warehouse was `/home/jovyan/lake/warehouse_triple`; neither dataset is
part of the Git checkout. The temporary generator copy was not committed.

The run exceeded the 20-minute target and was stopped before completion. Treat
its measured elapsed time as a lower bound, as detailed in `benchmark.md`.
