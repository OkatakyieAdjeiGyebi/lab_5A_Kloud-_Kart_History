# Threefold scale-up trial

This folder contains the reproducible evidence and decision for the isolated
threefold-volume trial:

- `benchmark.md` records the setup, build result, and limits of the measurement.
- `generator_truth.json` records what the temporary scale-3 generator created.
- `source_inventory.json` records row counts, schemas, and file sizes for that input.

The generated exports are stored in the Docker data volume at
`/home/jovyan/data/triple`, separate from the normal history. The trial's
Iceberg warehouse was `/home/jovyan/lake/warehouse_triple`; neither dataset is
part of the Git checkout. The original trial used generator version 2026.09
with cohort seed `cohort_1`.

The run exceeded the 20-minute target and was stopped before completion. Treat
its measured elapsed time as a lower bound, as detailed in `benchmark.md`.
The open follow-up is to tune replay detection and the large events write, then
rerun the same trial before selecting hardware; see the recommendation in
[`../decision_memo.md`](../decision_memo.md).

The shipped generator now supports a documented scale-up flag. To reproduce
the input without overwriting the retained trial, use a new empty data path:

```bash
docker compose exec -T spark python /home/jovyan/tools/generate_history.py \
  --cohort cohort_1 --out /home/jovyan/data/triple_rerun --scale 3 \
  --allow-scale-up --emit-truth /home/jovyan/work/scale3/generator_truth_rerun.json
docker compose exec -T spark python /home/jovyan/work/jobs/inventory_sources.py \
  --data-root /home/jovyan/data/triple_rerun \
  --out /home/jovyan/work/scale3/source_inventory_rerun.json
```

Run any rebuild against a separate warehouse using a `spark-submit` catalog
warehouse override such as `/home/jovyan/lake/warehouse_triple_rerun`. Keep
the provided 4 CPU / 6 GiB container limits and capture a new event log.
