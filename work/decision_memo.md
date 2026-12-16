# Decision memo: next-quarter promotion budget

**To:** Nana Adjei  
**From:** Kloud Kart data engineering  
**Date:** 16 December 2026  
**Subject:** What the promotion history says

## Recommendation

Keep promotions in the budget as a measured program, and require a credible holdout before increasing spend. The history shows higher sales revenue during promotion windows, but it cannot show whether those promotions made a profit or caused the full increase.

## What we found

All 74 promotion windows had at least four comparable ordinary-day windows. Net revenue after discount was higher during all 74 promotions. For Black Friday 2024, the promotion window recorded GHS 14.63 million compared with a GHS 8.07 million ordinary-window average, a difference of GHS 6.56 million. For Black Friday 2025, it recorded GHS 18.39 million compared with GHS 11.00 million, a difference of GHS 7.39 million.

Finance corrections reduced net revenue on 1,884 affected lines by GHS 347,582.51. The original and corrected amounts, correction reason, and audit disposition are retained for review.

These are comparisons with nearby days matched on weekday, product category, start time, and promotion length. They are useful evidence, not a controlled experiment. Net revenue is not profit: product costs, campaign costs, and contribution margins were not available. Pending orders may also change; 9,217 of 13,104 Black Friday 2024 lines were pending in the export.

## Processing and growth

The two-year history can be rebuilt locally in about 15 minutes, and one month can be reprocessed in about two minutes, within the requested limits. The current workload does not justify paying for a cloud cluster.

A threefold-volume run was not measured. If the full rebuild grows roughly in proportion to the data, it could exceed the 20-minute target. Before the expected growth arrives, run a threefold-volume trial and compare an ordinary local machine with a rented cluster. Until then, do not treat that projection as a measured result.

## Next steps

Ask Finance for product costs and campaign expenses. Run a holdout for selected promotions and judge the next budget on incremental contribution margin, while tracking order status changes.
