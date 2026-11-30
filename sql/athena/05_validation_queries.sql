-- Read-only Amazon Athena Validation Queries for DataPilot AI

-- 1. Layer-to-layer row reconciliation
SELECT 'bronze' AS layer, COUNT(*) AS row_count FROM datapilot_ecommerce_db.bronze_orders
UNION ALL
SELECT 'silver' AS layer, COUNT(*) AS row_count FROM datapilot_ecommerce_db.silver_orders
UNION ALL
SELECT 'quarantine' AS layer, COUNT(*) AS row_count FROM datapilot_ecommerce_db.silver_quarantine;

-- 2. Duplicate order_id audit in Bronze
SELECT order_id, COUNT(*) AS duplicate_count
FROM datapilot_ecommerce_db.bronze_orders
GROUP BY order_id
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC
LIMIT 25;

-- 3. Quarantine reason breakdown
SELECT _quarantine_reason, COUNT(*) AS affected_rows
FROM datapilot_ecommerce_db.silver_quarantine
GROUP BY _quarantine_reason
ORDER BY affected_rows DESC;

-- 4. Gold vs Silver recognized net revenue reconciliation per currency
-- Excludes CANCELLED and RETURNED orders and keeps distinct currencies separate.
SELECT
  s.currency,
  ROUND(SUM(s.net_amount), 2) AS silver_recognized_net_revenue,
  ROUND(COALESCE(MAX(g.gold_net_revenue), 0.0), 2) AS gold_net_revenue
FROM datapilot_ecommerce_db.silver_orders s
LEFT JOIN (
  SELECT currency, ROUND(SUM(net_revenue), 2) AS gold_net_revenue
  FROM datapilot_ecommerce_db.gold_daily_revenue
  GROUP BY currency
) g ON s.currency = g.currency
WHERE s.order_status NOT IN ('CANCELLED', 'RETURNED')
GROUP BY s.currency
ORDER BY s.currency;
