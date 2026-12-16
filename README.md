# Module 5A resources: Kloud Kart history lab

Everything runs on your own machine in Docker. You need Docker Desktop (or
Docker Engine with Compose v2), about 8 GB of free RAM and about 12 GB of free
disk (the image is about 7 GB; the full history is a few GB).

| File | What it is |
|---|---|
| `docker-compose.yml` | JupyterLab with PySpark 4.1 (local mode), the Iceberg runtime, the Spark UI, an optional history server, and the 2 GB "laptop" for the Pandas baseline |
| `spark-defaults.conf` | Mounted into the container: loads Iceberg and defines the catalog `lake` |
| `generate_history.py` | Rebuilds the two-year export for your cohort |
| `work/adwoa/` | Adwoa's original Pandas script, Spark comparison runs, baseline outputs, tuning evidence, and 90-day improvement |
| `.env.example` | Variables to copy into `.env` |

## 1. Start the environment

```bash
cp .env.example .env            # set COHORT and a JUPYTER_TOKEN of your own
docker compose up -d            # first start downloads the image and the Iceberg jar
docker compose ps               # iceberg-jar should show "exited (0)", spark "running"
```

Open `http://localhost:8888/lab?token=<your JUPYTER_TOKEN>`. While a Spark
session is running, its UI is at `http://localhost:4040` (a second session at
the same time gets 4041). If a port is taken on your machine, change it in `.env`.

The Spark container is pinned to 4 CPUs and 6 GB of memory with no swap. Don't
change the limits: your measurements have to be comparable with everyone else's.

## 2. Generate the history

Run the generator inside the container, so it writes straight into the data
volume:

```bash
# a small copy for development (a few minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'

# the full two-year history (allow 20-40 minutes)
docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
```

`$COHORT` is read inside the container from your `.env`: set it to the cohort
name you were given, exactly. The same cohort and scale always produce the
same data. The output folder must not already contain anything.

## 3. Where things live

| Path in the container | Stored in | What goes there |
|---|---|---|
| `/home/jovyan/work` | `./work` on your disk | your code, notebooks, ADRs and reports |
| `/home/jovyan/data` | Docker volume `kk-data` | the generated exports (treat as read-only) |
| `/home/jovyan/lake/warehouse` | Docker volume `kk-lake` | the Iceberg catalog `lake` |
| `/home/jovyan/lake/spark-events` | Docker volume `kk-lake` | Spark event logs |

The data and warehouse live in volumes, not in `./work`, because bind-mounted
folders are slow for thousands of files on Windows and macOS, and that
slowness would end up in your measurements. Browse them in JupyterLab's
terminal or with `docker compose exec spark bash`.

## 4. Run a batch job

For anything you time, submit a script rather than running notebook cells:

```bash
docker compose exec spark spark-submit /home/jovyan/work/jobs/<your_job>.py
```

`spark-defaults.conf` sets up Iceberg, the `lake` catalog, 4 GB of driver
memory and event logging. It deliberately leaves every performance setting at
Spark's default. Set those in your own code.

To see the UI of a job that has already finished:

```bash
docker compose --profile history up -d spark-history
# then http://localhost:18080
```

## 5. Run the Pandas baseline

```bash
docker compose --profile baseline run --rm pandas
echo $?     # 137 means the kernel killed it for running out of memory
```

It runs Adwoa's script against `/home/jovyan/data/history` with 2 GB of memory
and 2 CPUs, and writes `work/adwoa/baseline_report.csv` if it gets that far. To
point it at another generated copy, for example the dev one:

```bash
BASELINE_DATASET=dev docker compose --profile baseline run --rm pandas
```

Watch its memory from another terminal with `docker stats`.

## 6. Reset

```bash
docker compose down        # stop; keeps the data, the warehouse and the jar
docker compose down -v     # also deletes the generated data and the warehouse
```

## 7. Project deliverables

The completed work is organized under work:

- jobs/build_curated.py rebuilds the Iceberg history or safely replaces one business month.
- jobs/build_promotion_performance.py writes Nana's comparable-window promotion metrics.
- jobs/maintain_iceberg.py reports table metadata and supports opt-in compaction, orphan scans, and snapshot retention.
- jobs/inventory_sources.py records every source file's schema, row count, and byte size without modifying raw exports.
- jobs/benchmark_layouts.py reproduces the scratch Iceberg partitioning/compression experiment.
- jobs/validate_improvement.py reruns Adwoa's recent-window query and records its SQL hash and input table snapshots.
- tools/start_spark_ui_session.py opens the Spark UI walkthrough; it uses `JUPYTER_URL`, `JUPYTER_ROOT`, and `JUPYTER_TOKEN`, with notebook path and session replacement configurable by arguments.
- decisions/ contains six decision records; decision_memo.md gives Nana the explicit promotion-budget and processing recommendations.
- adwoa/ groups Adwoa's baseline, Spark report outputs, tuning evidence, and improvement query and validation.
- runtime_report.md, reconciliation_summary.json, source_inventory.json, and the run summaries retain measurement and data-quality evidence.
- scale3/ groups the isolated threefold-volume benchmark, generator truth, and source inventory.
- runbooks/recovery.md and postmortems/ hold recovery guidance and the isolated drill simulation.

Run the curated full build and one-month replay with unique summary paths:

    docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_curated.py --mode full --summary /home/jovyan/work/build_summary_full_run.json
    docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_curated.py --mode month --month 2026-02 --summary /home/jovyan/work/build_summary_month_2026-02_run.json

To check all source schemas before a run without writing curated tables:

    docker compose exec -T spark spark-submit /home/jovyan/work/jobs/build_curated.py --data-root /home/jovyan/data/history --validate-sources-only

These commands write fresh run summaries with the shown names. The committed
historical full and month summaries are `build_summary_hashcheck_2026-12-15.json`
and `build_summary_month_2026-02.json`; reruns should keep their unique names.

To refresh promotion metrics, run build_promotion_performance.py after a successful curated build. To rebuild the per-file inventory, run inventory_sources.py with the data volume read-only. Do not commit .env or generated raw exports.


The 90-day daily/category improvement is in work/adwoa/analyst_improvement.sql; its curated-table validation totals are in work/adwoa/improvement_validation.json. The scale-up experiment and input evidence are in work/scale3/. After each instructor drill, write a separate report using work/postmortems/template.md.
