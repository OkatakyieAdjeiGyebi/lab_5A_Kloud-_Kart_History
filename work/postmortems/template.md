# Incident drill post-mortem template

Copy this file once per instructor drill, name the copy with the drill and date, and complete it within one day. Keep the report blameless and distinguish measured facts from assumptions. Do not pre-fill a result before the drill occurs.

## Summary

- Drill: (1) interrupted Iceberg write / (2) source schema change
- Date and time, including timezone:
- Author(s):
- Severity / duration:
- Outcome: (recovered / blocked safely / unresolved)

## Timeline

| Time | Event or action | Evidence / application ID |
|---|---|---|
| | | |

## Impact on Nana’s numbers

- Were any curated tables changed?
- Which snapshots were current before, during, and after recovery?
- Could an analyst query a mixed set of table versions?
- Were promotion metrics or decisions affected? State counts and time window, or say none observed.

## Detection

- How was the issue noticed?
- What exact error, Spark status, and table-history evidence confirmed it?
- How long until detection and recovery?

## Recovery and runbook review

- Commands and snapshot IDs used:
- What the runbook got right:
- What was missing, unclear, or unsafe:
- For the write drill: orphan scan candidates and cleanup evidence:
- For the schema drill: expected/actual schema and whether the pipeline stopped clearly or handled it correctly:

## Contributing factors

Describe process, system, data, and communication factors. Do not assign individual blame.

## Follow-up actions

| Action | Owner/role | Due date | Status/evidence |
|---|---|---|---|
| | | | |

## Runbook update

- Section changed:
- Exact lesson added:
- Date updated:
