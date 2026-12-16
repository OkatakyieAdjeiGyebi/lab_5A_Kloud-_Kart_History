# ADR-006: Use the pinned local Spark container for this history

- Status: Accepted
- Date: 2026-12-16

## Context
The original Pandas report is killed on full history under the lab's 2 CPU / 2 GiB limit. The lab requires measurements in its pinned Docker environment and asks whether a cluster or larger machine is needed.

## Decision
Use the provided Spark container at 4 CPUs / 6 GiB for production-style full-history work. Preserve the original Pandas script as the measured baseline. Keep a separate Spark raw-report implementation for apples-to-apples checks and use the curated Spark implementation for trusted analysis.

## Consequences
The original Pandas full-history attempt exited 137 while reading clickstream. The Spark raw-report equivalent completed in 115.2 seconds in the tuned run, and the full curated build completed in 15m 02s. Both ran within the prescribed container limits, so the current workload does not show a need to rent a cluster or buy a larger laptop. Spark's extra resources are part of the pinned comparison and must be disclosed.

## Alternatives considered
- Rent a cluster: rejected for this workload because the pinned local Spark run already meets the measured full-build target.
- Increase the Pandas container memory: rejected because the assignment pins resource limits for comparable measurements.

## Task balance and growth

The raw history has 9,229 clickstream files, including 9,199 platform microbatch files. File footers are checked before Spark reads rows, and month replay skips files whose event-time footer ranges do not overlap the requested month. Replay detection shuffles event IDs and compact payload signatures rather than wide rows; only conflicting signatures trigger exact payload comparison. The large events write avoids another distribution shuffle and uses the Iceberg fanout writer. These choices reduce file-list and shuffle work without a Python UDF or arbitrary salting.

The measured full raw report had 1,101 tasks after tuning and no failed stages, but per-task skew and spill metrics were not retained. No claim of a measured skew improvement is made. A separate 3.001× clickstream / 3.000× order-row trial was run in an isolated warehouse under the same limits. At 22m37s it was still in the shopper-events write, with 13 of 337 tasks complete and no failures; it was stopped after missing the 20-minute target. The current pipeline therefore did not meet the triple-volume target in the measured window. Tune and rerun before choosing new hardware or cloud capacity; the interrupted run does not establish its eventual completion time.
