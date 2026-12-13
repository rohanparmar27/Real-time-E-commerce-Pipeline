-- Schema for the real-time e-commerce pipeline.
-- Runs once, the first time the Postgres volume is created.

-- ---------------------------------------------------------------------------
-- Clean tables (what dashboards read)
-- ---------------------------------------------------------------------------

-- One row per accepted event, deduplicated on event_id.
CREATE TABLE order_events (
    event_id        uuid PRIMARY KEY,
    order_id        text        NOT NULL,
    event_type      text        NOT NULL,
    status          text        NOT NULL,
    event_ts        timestamptz NOT NULL,
    kafka_partition int         NOT NULL,
    kafka_offset    bigint      NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON order_events (order_id);
CREATE INDEX ON order_events (event_ts);

-- Current state of every order. Status only moves forward through the lifecycle.
CREATE TABLE orders (
    order_id        text PRIMARY KEY,
    customer_id     text          NOT NULL,
    country         char(2)       NOT NULL,
    currency        char(3)       NOT NULL,
    payment_method  text          NOT NULL,
    status          text          NOT NULL,
    status_rank     smallint      NOT NULL,
    item_count      int           NOT NULL,
    order_total     numeric(12,2) NOT NULL,
    created_at      timestamptz   NOT NULL,
    updated_at      timestamptz   NOT NULL,
    last_event_id   uuid          NOT NULL
);
CREATE INDEX ON orders (created_at);
CREATE INDEX ON orders (status);

-- Line items, taken from order_created events.
CREATE TABLE order_items (
    order_id    text          NOT NULL,
    line_no     int           NOT NULL,
    product_id  text          NOT NULL,
    category    text          NOT NULL,
    quantity    int           NOT NULL CHECK (quantity > 0),
    unit_price  numeric(12,2) NOT NULL CHECK (unit_price >= 0),
    line_total  numeric(12,2) NOT NULL,
    PRIMARY KEY (order_id, line_no)
);
CREATE INDEX ON order_items (category);

-- 1-minute sales windows per category, built by Spark with a watermark.
CREATE TABLE sales_per_minute (
    window_start timestamptz   NOT NULL,
    window_end   timestamptz   NOT NULL,
    category     text          NOT NULL,
    orders       bigint        NOT NULL,
    units        bigint        NOT NULL,
    revenue      numeric(14,2) NOT NULL,
    updated_at   timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, category)
);

-- Events that failed validation, kept for inspection instead of being dropped.
CREATE TABLE quarantine_events (
    kafka_partition int         NOT NULL,
    kafka_offset    bigint      NOT NULL,
    reason          text        NOT NULL,
    raw_value       text,
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (kafka_partition, kafka_offset)
);

-- ---------------------------------------------------------------------------
-- Staging tables: Spark overwrites these every micro-batch, then merges
-- them into the clean tables in one transaction. UNLOGGED = fast, not durable,
-- which is fine because Kafka can replay them.
-- ---------------------------------------------------------------------------
CREATE UNLOGGED TABLE stg_events (
    event_id        text,
    order_id        text,
    event_type      text,
    status          text,
    status_rank     int,
    event_ts        timestamptz,
    customer_id     text,
    country         text,
    currency        text,
    payment_method  text,
    item_count      int,
    order_total     double precision,
    kafka_partition int,
    kafka_offset    bigint
);
CREATE UNLOGGED TABLE stg_items (
    order_id    text,
    line_no     int,
    product_id  text,
    category    text,
    quantity    int,
    unit_price  double precision,
    line_total  double precision
);
CREATE UNLOGGED TABLE stg_quarantine (
    kafka_partition int,
    kafka_offset    bigint,
    reason          text,
    raw_value       text
);
CREATE UNLOGGED TABLE stg_sales (
    window_start timestamptz,
    window_end   timestamptz,
    category     text,
    orders       bigint,
    units        bigint,
    revenue      double precision
);

-- ---------------------------------------------------------------------------
-- Dashboard views
-- ---------------------------------------------------------------------------
CREATE VIEW v_kpis AS
SELECT
    count(*) FILTER (WHERE status <> 'cancelled')                         AS orders,
    coalesce(sum(order_total) FILTER (WHERE status <> 'cancelled'), 0)    AS gross_revenue,
    round(avg(order_total) FILTER (WHERE status <> 'cancelled'), 2)       AS avg_order_value,
    round(100.0 * count(*) FILTER (WHERE status = 'cancelled')
          / nullif(count(*), 0), 1)                                       AS cancel_rate_pct,
    count(DISTINCT customer_id)                                           AS customers,
    max(updated_at)                                                       AS last_update
FROM orders;

CREATE VIEW v_status_counts AS
SELECT status, status_rank, count(*) AS orders
FROM orders
GROUP BY status, status_rank;

CREATE VIEW v_revenue_by_category AS
SELECT i.category,
       count(DISTINCT i.order_id) AS orders,
       sum(i.quantity)            AS units,
       sum(i.line_total)          AS revenue
FROM order_items i
JOIN orders o USING (order_id)
WHERE o.status <> 'cancelled'
GROUP BY i.category;

CREATE VIEW v_top_products AS
SELECT i.product_id, i.category,
       sum(i.quantity)   AS units,
       sum(i.line_total) AS revenue
FROM order_items i
JOIN orders o USING (order_id)
WHERE o.status <> 'cancelled'
GROUP BY i.product_id, i.category;

CREATE VIEW v_pipeline_health AS
SELECT
    (SELECT count(*) FROM order_events)                                            AS events_accepted,
    (SELECT count(*) FROM quarantine_events)                                       AS events_quarantined,
    (SELECT count(*) FROM order_events WHERE ingested_at > now() - interval '1 minute') AS accepted_last_min,
    (SELECT extract(epoch FROM now() - max(ingested_at))::int FROM order_events)   AS seconds_since_last_event;
