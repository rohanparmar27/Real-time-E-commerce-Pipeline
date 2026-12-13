# Real-time E-commerce Pipeline

Streams order events through Kafka, cleans and validates them with Spark Structured Streaming, and lands analytics-ready tables in PostgreSQL that a Grafana dashboard reads live.

**Stack:** Kafka (KRaft) · Spark 3.5 Structured Streaming · PostgreSQL 16 · Grafana · Docker Compose

```
┌──────────────┐   orders.events   ┌──────────────────────────────┐        ┌──────────────────────┐      ┌─────────┐
│ Python       │ ────────────────▶ │ Spark Structured Streaming   │ ─────▶ │ PostgreSQL           │ ───▶ │ Grafana │
│ producer     │   (keyed by       │  • parse + validate          │  JDBC  │  order_events        │      │ :3000   │
│ (simulated   │    order_id)      │  • quarantine bad events     │        │  orders              │      └─────────┘
│  orders)     │                   │  • dedupe on event_id        │        │  order_items         │
└──────────────┘                   │  • 1-min windows + watermark │        │  sales_per_minute    │
                                   └──────────────────────────────┘        │  quarantine_events   │
                                                                           └──────────────────────┘
```

## Quick start

Needs Docker Desktop with about 4 GB of memory for containers.

```bash
make up        # or: docker compose up -d --build
```

Wait about a minute (Spark downloads its Kafka and Postgres connectors on first start), then:

| What | Where |
|---|---|
| Live dashboard | http://localhost:3000 (admin / admin) |
| Spark UI | http://localhost:4040 |
| Postgres | `localhost:5432`, db `shop`, user `pipeline` |
| Kafka (from your laptop) | `localhost:29092` |

```bash
make verify    # row counts, KPIs, quarantine reasons, data-quality checks
make logs      # follow Spark + producer output
make reset     # wipe everything and start fresh
```

## What the pipeline does

### 1. Producer: simulated order lifecycle
[`producer/producer.py`](producer/producer.py) emits events as orders move through `order_created → order_paid → order_shipped → order_delivered`, with some cancelled along the way. Each event carries a full snapshot of the order:

```json
{
  "event_id": "f32abbc4-8692-49a0-a8c7-dba098fe67f0",
  "event_type": "order_created",
  "event_ts": "2026-12-13T12:56:11.889Z",
  "order": {
    "order_id": "ORD-C6C7496D46", "customer_id": "CUST-00594",
    "country": "IN", "currency": "INR", "payment_method": "card",
    "items": [{"product_id": "P-2002", "category": "fashion", "quantity": 1, "unit_price": 1299.0}]
  }
}
```

About 5% of events (`DIRTY_RATE` in `.env`) are deliberately messy, the way real feeds are:

| Problem | What the pipeline does |
|---|---|
| `"  ORDER_PAID "`, lowercase country | Cleaned (trim, normalise case) and accepted |
| Same event sent twice | Deduplicated on `event_id` |
| Event arrives up to 10 min late | Counted in the correct minute (event-time watermark) |
| Missing `order_id`, quantity ≤ 0, bad timestamp, invalid JSON | Sent to `quarantine_events` with a reason |

Messages are keyed by `order_id`, so all events for one order stay in order within a partition.

### 2. Spark: two streaming queries
[`spark/stream_orders.py`](spark/stream_orders.py) reads the topic and runs:

- **`orders_sink`**: every 10 s micro-batch is validated, and each rejected row gets exactly one reason. Good rows are deduplicated and line items exploded. The batch is written to staging tables, then merged into the clean tables in **one Postgres transaction**.
- **`sales_per_minute`**: event-time 1-minute tumbling windows per category, with a 10-minute watermark and `dropDuplicatesWithinWatermark`. Update mode upserts each window's current totals.

### 3. Correctness guarantees
- **Idempotent writes.** Every merge uses `ON CONFLICT`, so if Spark crashes and replays a batch from its checkpoint, the tables end up the same. With Kafka offsets in the checkpoint, the result is effectively exactly-once.
- **Status never goes backwards.** Each status has a rank (`created 1 → paid 2 → shipped 3 → delivered 4`, `cancelled 5` terminal), and an order only moves to a higher rank. A late `order_created` cannot undo `shipped`.
- **Nothing is silently dropped.** Bad events stay in `quarantine_events` with the raw payload and Kafka offset, ready to replay.

### 4. Tables for dashboards

| Table / view | Grain |
|---|---|
| `order_events` | one row per accepted event |
| `orders` | current state per order |
| `order_items` | one row per line item |
| `sales_per_minute` | minute × category, event time |
| `quarantine_events` | rejected events with reason |
| `v_kpis`, `v_status_counts`, `v_revenue_by_category`, `v_top_products`, `v_pipeline_health` | dashboard views |

The Grafana dashboard ([`grafana/dashboards/ecommerce.json`](grafana/dashboards/ecommerce.json)) is provisioned automatically. It shows KPIs, revenue per minute by category, the status funnel, top products and quarantine reasons, refreshing every 10 s.

## Example queries

```sql
-- Revenue in the last 15 minutes by category
SELECT category, sum(revenue) FROM sales_per_minute
WHERE window_start > now() - interval '15 minutes' GROUP BY 1 ORDER BY 2 DESC;

-- Payment method mix for delivered orders
SELECT payment_method, count(*), sum(order_total)
FROM orders WHERE status = 'delivered' GROUP BY 1 ORDER BY 3 DESC;

-- Time from order to delivery
SELECT avg(updated_at - created_at) FROM orders WHERE status = 'delivered';
```

## Tests
[`tests/test_transform.py`](tests/test_transform.py) runs the Spark validation and cleaning logic on 3,000 producer events at a 30% dirty rate, with no Kafka or Postgres needed. It checks every reject reason against an independent tally, plus deduplication, case normalisation, and that order totals match their line items.

```bash
pip install pyspark==3.5.1   # needs Java 8, 11 or 17
python tests/test_transform.py
```

## Configuration
All settings live in [`.env`](.env): event rate, dirty rate, Spark trigger interval and database credentials. The credentials are local demo values; change them before running this anywhere shared.

## Project layout
```
docker-compose.yml        Kafka, Postgres, producer, Spark, Grafana
producer/                 simulated order event generator
spark/stream_orders.py    streaming job (validation, dedupe, merge, windows)
postgres/init.sql         clean tables, staging tables, dashboard views
grafana/                  datasource + dashboard provisioning
scripts/verify.sh         row counts and data-quality checks
tests/test_transform.py   Spark transformation tests (no Docker needed)
```

## Ideas to extend
- Schema Registry with Avro or Protobuf instead of raw JSON
- dbt models on top of the clean tables
- A dead-letter Kafka topic alongside the quarantine table
- CI job that runs the transformation tests on every push
