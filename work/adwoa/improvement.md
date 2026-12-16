# Improvement beyond the brief: recent daily category view

## What was added

`analyst_improvement.sql` gives Adwoa one query for the latest 90 business days, grouped by day and product category. It combines curated shopper events with corrected order revenue and reports views, cart additions, purchase events, orders, and net revenue. The date range follows the latest business date in the tables, so the query remains useful when the available history changes.

## Why it helps

Adwoa's updated questions focus on recent activity by day and category. This reusable view answers those questions directly from the curated history, without rebuilding the two-year tables or manually joining separate event and order reports. Nana can use it to monitor how categories move during and after a promotion; it is descriptive and does not establish causal lift.

## Validation

The query was run against the curated tables and returned 360 day/category rows for 4 July through 1 October 2026. `orders` is a distinct count inside each day/category cell. An order with lines in multiple categories is counted in each touched category, so adding the category counts does not produce the unique order total for the period.

- 11,873,853 views
- 1,620,162 cart additions
- 751,255 purchase events
- 585,327 orders
- GHS 866,280,011.77 corrected net revenue

The saved totals, query SHA-256, run timestamp, and current source-table snapshot IDs are in `improvement_validation.json`; `work/jobs/validate_improvement.py` reproduces that evidence. The query uses month predicates for table pruning and exact date predicates for the 90-day boundary. It keeps cancelled orders out of the order measures and uses Finance-corrected net revenue.
