# Decision memo: next-quarter promotion budget

**To:** Nana Adjei  
**From:** Kloud Kart data engineering  
**Date:** 16 December 2026  
**Subject:** What the promotion history says—and what it does not

## Recommendation
The corrected history supports continuing promotions as a measured program: all 74 promotion windows have sufficient comparable-day controls, and each has higher net revenue after discount than its matched control average. It does not establish that promotions are profitable or that they caused all of the observed increase. Keep the next-quarter budget conditional on margin data and a controlled test; do not present revenue lift as proof that discounts paid for themselves.

## Evidence
The curated report compares up to eight nearest promotion-free windows within 56 days, matching weekday, category, start time, and duration. Every promotion has at least four controls. Across the 74 promotions, all 74 have positive net-revenue lift; median lift is 1,557.3% (the distribution is highly skewed, so the median is more representative than the mean).

- **Black Friday 2024:** net revenue after discount was GHS 14,627,916.84, versus a GHS 8,067,412.48 ordinary-window average: +GHS 6,560,504.36 (+81.3%). Orders were 7,193 versus an average 3,504.25.
- **Black Friday 2025:** net revenue after discount was GHS 18,389,318.40, versus GHS 11,000,871.91: +GHS 7,388,446.50 (+67.2%). Orders were 9,458 versus an average 4,661.375.
- Finance's 1,884 matched discount corrections reduced net revenue on those corrected lines by GHS 347,582.51. The corrected line values are retained for audit.

The original Analyst report's tuned Spark reproduction is an execution benchmark, not the decision result: it faithfully preserves the old event labels and has no ordinary-day comparison. For example, it reports zero Black Friday 2025 views and cart adds because the platform now uses `view` and `add_to_cart`. The curated report normalizes those labels and is the appropriate report for the comparison.

## Limits and next-quarter measurement
Net revenue after discount is sales revenue, not profit. No product costs, contribution margins, or campaign operating costs are present, so the history cannot decide whether discounts “cost more than they bring in.” The nearby-day comparison is descriptive and can still reflect seasonality, stock, media spend, or other changes. Also, 9,217 of 13,104 Black Friday 2024 order lines were pending in the source status snapshot; the report excludes cancelled orders but includes pending rows.

Before scaling the budget, Finance should provide product-level cost or margin and campaign costs. Marketing should run a randomized or otherwise credible holdout for selected promotions. Review incremental contribution margin, not only revenue, and document the status of pending/returned orders.

## Engineering result
The full Pandas report was killed under the pinned 2 CPU / 2 GiB limit. The tuned Spark equivalent completed against raw history in 115.2 seconds under the pinned 4 CPU / 6 GiB limit. The full curated rebuild took 15m 02s, and February month reprocessing took 2m 07s. Detailed run evidence is in `baseline_run_report.md`.
