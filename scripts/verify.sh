#!/usr/bin/env bash
# Quick health check: row counts and a few data-quality assertions.
set -euo pipefail
cd "$(dirname "$0")/.."
source .env

psql() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 "$@"; }

echo "== Row counts =="
psql -c "
SELECT 'order_events' AS table_name, count(*) FROM order_events
UNION ALL SELECT 'orders',            count(*) FROM orders
UNION ALL SELECT 'order_items',       count(*) FROM order_items
UNION ALL SELECT 'sales_per_minute',  count(*) FROM sales_per_minute
UNION ALL SELECT 'quarantine_events', count(*) FROM quarantine_events;"

echo "== KPIs =="
psql -c "SELECT * FROM v_kpis;"

echo "== Quarantine reasons =="
psql -c "SELECT reason, count(*) FROM quarantine_events GROUP BY 1 ORDER BY 2 DESC;"

echo "== Data-quality checks (each should be 0) =="
psql -c "
SELECT 'orders without items'        AS check_name, count(*) AS failures
  FROM orders o WHERE o.status_rank >= 1
   AND NOT EXISTS (SELECT 1 FROM order_items i WHERE i.order_id = o.order_id)
   AND EXISTS (SELECT 1 FROM order_events e WHERE e.order_id = o.order_id AND e.event_type = 'order_created')
UNION ALL
SELECT 'order_total != sum(lines)', count(*) FROM (
  SELECT o.order_id FROM orders o JOIN order_items i USING (order_id)
  GROUP BY o.order_id, o.order_total HAVING abs(o.order_total - sum(i.line_total)) > 0.01) t
UNION ALL
SELECT 'lowercase/blank country', count(*) FROM orders WHERE country <> upper(trim(country));"
