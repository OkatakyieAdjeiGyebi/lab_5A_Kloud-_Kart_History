# ADR-003: Account for event replays and order re-exports

- Status: Accepted
- Date: 2026-12-16

## Context
The platform replays event IDs, and November 2025 order lines were exported twice with statuses changed in the later export. Counting all source rows would inflate activity and sales.

## Decision
Keep one event per `event_id`, after checking repeated IDs for conflicting payloads; write the discarded copies to `event_replays`. Resolve order lines by `(order_id, line_no)` and latest `exported_at`; retain prior versions in `order_line_versions` with a superseded reason.

## Consequences
The full build reconciled 107,923,388 event rows into 107,493,893 accepted events and 429,495 replay rows. It reconciled 5,310,290 order export rows into 5,089,479 current lines and 220,811 superseded versions. Replays and revisions remain explainable.

## Alternatives considered
- Drop duplicate IDs or old exports without a ledger: rejected because auditors could not trace the row disposition.
- Count all exports as transactions: rejected because re-exported lines are not new sales.
