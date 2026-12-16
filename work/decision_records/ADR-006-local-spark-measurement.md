# ADR-006: Use the pinned local Spark container for this history

- Status: Accepted
- Date: 2026-12-16

## Context
The original Pandas report is killed on full history under the lab's 2 CPU / 2 GiB limit. The lab requires measurements in its pinned Docker environment and asks whether a cluster or larger machine is needed.

## Decision
Use the provided Spark container at 4 CPUs / 6 GiB for production-style full-history work. Preserve the original Pandas script as the measured baseline. Keep a separate Spark raw-report implementation for apples-to-apples checks and use the curated Spark implementation for trusted analysis.

## Consequences
The original Pandas full-history attempt exited 137 while reading clickstream. The Spark raw-report equivalent completed in 115.2 seconds in the tuned run, and the full curated build completed in 15m 02s. Both ran within the prescribed container limits, so this lab does not show a need to rent a cluster or buy a larger laptop. Spark's extra resources are part of the pinned comparison and must be disclosed.

## Alternatives considered
- Rent a cluster: rejected for this workload because the pinned local Spark run already meets the measured full-build target.
- Increase the Pandas container memory: rejected because the assignment pins resource limits for comparable measurements.
