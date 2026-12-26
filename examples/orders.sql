-- Reads a BigQuery public dataset, so it runs from any project (location: US).
-- Filters by whole days: every partition in the result replaces the stored one.
SELECT
  order_id,
  user_id,
  status,
  num_of_item,
  created_at,
  shipped_at,
  delivered_at
FROM `bigquery-public-data.thelook_ecommerce.orders`
WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
