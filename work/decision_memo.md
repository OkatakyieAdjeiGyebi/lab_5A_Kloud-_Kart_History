# Client memo: next-quarter promotion and data-processing decisions

**To:** Nana Adjei
**From:** Kloud Kart data team
**Date:** 16 December 2026

## Decisions

**Promotions:** Keep next quarter's promotion budget at its current level; do not increase it on this evidence alone. The historical comparison supports continuing the program while testing selected promotions with a holdout. Increase spend only if that test shows positive incremental contribution margin.

**Processing:** Do not rent a cloud cluster for today's workload. The full curated history completed locally in 15m 02s, and a one-month reprocess took 2m 07s, both within target. The tested single-laptop report completed through a 2.5% sample but failed at 3% and on the full history. At threefold volume, the current local build was still writing its first large table after 22m 37s and had not completed. Tune and rerun before volume triples; the trial gives no completed runtime or evidence that a larger machine or rented capacity would be cheaper.

## What the history says

All 74 promotions had at least four comparable ordinary-day windows, and each had higher net revenue after discount during its promotion window. Black Friday 2024 recorded GHS 14.63 million against a comparable-window average of GHS 8.07 million (+GHS 6.56 million). Black Friday 2025 recorded GHS 18.39 million against GHS 11.00 million (+GHS 7.39 million).

Comparable windows were matched by weekday, product category, start time, and promotion length, using nearby promotion-free periods.

Finance's corrections reduced net revenue on 1,884 affected order lines by GHS 347,582.51. The original and corrected amounts, reason, and audit disposition are retained so Finance can review the changes.

These figures show an association, not how much revenue the promotions caused. Product costs, campaign costs, and contribution margins were not available, so the analysis cannot establish that promotions paid for themselves. Pending orders can also change: 9,217 of 13,104 Black Friday 2024 lines were pending in the export.

## Actions

Keep the current budget while Marketing tests selected promotions against a credible holdout. Ask Finance to provide product costs and campaign expenses, then compare incremental contribution margin and account for order-status changes before approving an increase. Have Engineering tune and rerun the 3× rebuild benchmark before the expected growth; compare optimized local capacity with rented capacity if it still misses 20 minutes.

The supporting daily-by-category view for the latest 90 days is documented in `adwoa/improvement.md` and can help Adwoa monitor the next promotion cycle.
