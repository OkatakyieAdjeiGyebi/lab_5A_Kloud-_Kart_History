# ADR-004: Auditable Finance corrections and order status

- Status: Accepted
- Date: 2026-12-16

## Context
Finance supplied discount corrections, including exact repeated rows and refund requests whose order lines do not exist. Some order lines remain pending in older exports.

## Decision
Apply each matched Finance correction once by replacing the source discount, never adding to it. Keep original and corrected discounts and revenue, reason, raised date, and disposition. Preserve duplicate and unmatched correction rows in the audit table. For promotion metrics, exclude `cancelled` orders and retain pending, delivered, and returned rows, while disclosing that pending lines may later change.

## Consequences
The audit table contains 1,891 rows: 1,884 applied, two exact duplicate copies, and five unmatched requests. Corrected discounts on the 1,884 lines total GHS 347,582.51; corrected-line net revenue changes from GHS 1,390,310.15 to GHS 1,042,727.64. The status rule avoids dropping unresolved sales, but does not claim pending orders are final.

## Alternatives considered
- Add a correction to the source discount: rejected because Finance provides the correct total discount.
- Count only delivered orders: rejected because historical exports do not consistently refresh pending statuses.
