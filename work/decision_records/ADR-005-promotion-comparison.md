# ADR-005: Compare promotion windows with nearby ordinary windows

- Status: Accepted
- Date: 2026-12-16

## Context
Promotion-window totals alone show activity during a sale but not how those metrics compare with ordinary trading. The business needs views, carts, purchases, orders, and net revenue after discount per promotion.

## Decision
Build `lake.kloudkart.promotion_performance` from curated tables. For each promotion, compare with up to eight nearest promotion-free dates within 56 days, matching weekday, category, start time, and duration; exclude the July 2025 platform cutover days and require at least four controls. Report absolute and percentage lift alongside actual and control values.

## Consequences
All 74 promotions have sufficient controls. All 74 show positive net-revenue lift; median percentage lift is 1,557.3%. Black Friday 2024 shows GHS 14,627,916.84 during the promotion versus a GHS 8,067,412.48 control average (+81.3%). Black Friday 2025 shows GHS 18,389,318.40 versus GHS 11,000,871.91 (+67.2%). This is descriptive evidence, not proof of causation or profit: the data has no product cost/margin or campaign cost, and nearby-day matching is not a randomized holdout.

## Alternatives considered
- Report only raw promotion totals: rejected for the business question because it has no no-promotion comparison.
- Call revenue lift profit: rejected because cost and margin data are absent.
