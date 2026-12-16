-- Last 90 days by business day and product category.
-- The range is relative to the latest date in either curated fact table, so it
-- remains useful when the lab's data end date differs from today's date.
-- event_month/order_month predicates narrow Iceberg partitions; the exact date
-- predicates enforce the requested 90-day window.
-- `orders` is distinct within each day/category cell. An order with lines in
-- multiple categories appears once in each touched category, so do not sum
-- this measure across categories to get a unique order total.
WITH all_dates AS (
  SELECT MAX(event_date) AS business_date
  FROM lake.kloudkart.shopper_events
  UNION ALL
  SELECT MAX(order_date) AS business_date
  FROM lake.kloudkart.order_lines
), bounds AS (
  SELECT MAX(business_date) AS end_date,
         DATE_SUB(MAX(business_date), 89) AS start_date
  FROM all_dates
), event_daily AS (
  SELECT e.event_date AS business_date,
         COALESCE(p.category, 'UNASSIGNED') AS category,
         SUM(CASE WHEN e.event_type = 'view' THEN 1 ELSE 0 END) AS views,
         SUM(CASE WHEN e.event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS cart_adds,
         SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END) AS purchase_events
  FROM lake.kloudkart.shopper_events e
  LEFT JOIN lake.kloudkart.products p ON e.product_id = p.product_id
  CROSS JOIN bounds b
  WHERE e.event_type IN ('view', 'add_to_cart', 'purchase')
    AND e.event_date BETWEEN b.start_date AND b.end_date
    AND e.event_month BETWEEN TRUNC(b.start_date, 'month') AND TRUNC(b.end_date, 'month')
  GROUP BY e.event_date, COALESCE(p.category, 'UNASSIGNED')
), order_daily AS (
  SELECT o.order_date AS business_date,
         COALESCE(p.category, 'UNASSIGNED') AS category,
         COUNT(DISTINCT o.order_id) AS orders,
         SUM(o.net_revenue_corrected_ghs) AS net_revenue_ghs
  FROM lake.kloudkart.order_lines o
  LEFT JOIN lake.kloudkart.products p ON o.product_id = p.product_id
  CROSS JOIN bounds b
  WHERE (o.status IS NULL OR o.status <> 'cancelled')
    AND o.order_date BETWEEN b.start_date AND b.end_date
    AND o.order_month BETWEEN TRUNC(b.start_date, 'month') AND TRUNC(b.end_date, 'month')
  GROUP BY o.order_date, COALESCE(p.category, 'UNASSIGNED')
)
SELECT COALESCE(e.business_date, o.business_date) AS business_date,
       COALESCE(e.category, o.category) AS category,
       COALESCE(e.views, 0) AS views,
       COALESCE(e.cart_adds, 0) AS cart_adds,
       COALESCE(e.purchase_events, 0) AS purchase_events,
       COALESCE(o.orders, 0) AS orders,
       COALESCE(o.net_revenue_ghs, CAST(0 AS DECIMAL(20,2))) AS net_revenue_ghs
FROM event_daily e
FULL OUTER JOIN order_daily o
  ON e.business_date = o.business_date AND e.category = o.category
ORDER BY business_date, category;
