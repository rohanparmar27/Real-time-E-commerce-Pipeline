"""Spark Structured Streaming job: Kafka order events -> clean PostgreSQL tables.

Two streaming queries read the same topic:

1. orders_sink  (micro-batch merge)
   parse -> validate -> quarantine bad rows -> dedupe -> write staging tables
   -> one Postgres transaction merges staging into order_events, orders,
      order_items and quarantine_events. Every merge is idempotent
      (ON CONFLICT), so a replayed batch after a crash changes nothing.

2. sales_per_minute  (event-time aggregation)
   1-minute tumbling windows per category with a 10-minute watermark, so
   late events still land in the right minute. Update mode emits each window's
   full current value, which is upserted into sales_per_minute.
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "orders.events")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://localhost:5432/shop")
PG_USER = os.getenv("PG_USER", "pipeline")
PG_PASSWORD = os.getenv("PG_PASSWORD", "pipeline")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")
TRIGGER = f"{os.getenv('TRIGGER_SECONDS', '10')} seconds"
WATERMARK = "10 minutes"

STATUS_BY_EVENT = {
    "order_created": ("created", 1),
    "order_paid": ("paid", 2),
    "order_shipped": ("shipped", 3),
    "order_delivered": ("delivered", 4),
    "order_cancelled": ("cancelled", 5),   # terminal: wins over any other status
}

ITEM = T.StructType([
    T.StructField("product_id", T.StringType()),
    T.StructField("category", T.StringType()),
    T.StructField("quantity", T.IntegerType()),
    T.StructField("unit_price", T.DoubleType()),
])
EVENT = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("order", T.StructType([
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("currency", T.StringType()),
        T.StructField("payment_method", T.StringType()),
        T.StructField("items", T.ArrayType(ITEM)),
    ])),
])

UUID_RE = "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"

JDBC_PROPS = {"user": PG_USER, "password": PG_PASSWORD, "driver": "org.postgresql.Driver"}


# ---------------------------------------------------------------------------
# Parsing, cleaning, validation
# ---------------------------------------------------------------------------
def parse_and_validate(raw: DataFrame) -> DataFrame:
    """Kafka rows -> one row per event with cleaned columns and a reject `reason`."""
    df = (
        raw.select(
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("value").cast("string").alias("raw_value"),
        )
        .withColumn("e", F.from_json("raw_value", EVENT))
        .select(
            "kafka_partition", "kafka_offset", "raw_value",
            F.col("e.event_id").alias("event_id"),
            F.lower(F.trim("e.event_type")).alias("event_type"),
            F.to_timestamp("e.event_ts").alias("event_ts"),
            F.trim("e.order.order_id").alias("order_id"),
            F.trim("e.order.customer_id").alias("customer_id"),
            F.upper(F.trim("e.order.country")).alias("country"),
            F.upper(F.trim("e.order.currency")).alias("currency"),
            F.lower(F.trim("e.order.payment_method")).alias("payment_method"),
            F.col("e.order.items").alias("items"),
        )
    )

    status_map = F.create_map(*[F.lit(x) for k, (s, _) in STATUS_BY_EVENT.items() for x in (k, s)])
    rank_map = F.create_map(*[F.lit(x) for k, (_, r) in STATUS_BY_EVENT.items() for x in (k, r)])
    df = df.withColumn("status", status_map[F.col("event_type")]) \
           .withColumn("status_rank", rank_map[F.col("event_type")])

    # First failing rule wins, so each rejected row gets exactly one reason.
    reason = (
        F.when(F.col("event_id").isNull(), "malformed_json")
        .when(~F.col("event_id").rlike(UUID_RE), "bad_event_id")
        .when(F.col("order_id").isNull() | (F.col("order_id") == ""), "missing_order_id")
        .when(F.col("event_ts").isNull(), "bad_timestamp")
        .when(F.col("status").isNull(), "unknown_event_type")
        .when(F.col("customer_id").isNull() | F.col("country").isNull(), "missing_order_fields")
        .when(F.col("items").isNull() | (F.size("items") == 0), "no_items")
        .when(F.exists("items", lambda i: i.quantity.isNull() | (i.quantity <= 0)), "bad_quantity")
        .when(F.exists("items", lambda i: i.unit_price.isNull() | (i.unit_price < 0)), "bad_price")
    )
    df = df.withColumn("reason", reason)

    order_total = F.aggregate(
        "items", F.lit(0.0), lambda acc, i: acc + i.quantity * i.unit_price
    )
    return (
        df.withColumn("item_count", F.aggregate("items", F.lit(0), lambda acc, i: acc + i.quantity))
          .withColumn("order_total", F.round(order_total, 2))
          .withColumn("currency", F.coalesce("currency", F.lit("INR")))
          .withColumn("payment_method", F.coalesce("payment_method", F.lit("unknown")))
    )


def build_items(good: DataFrame) -> DataFrame:
    """One row per line item, taken from order_created events."""
    return (
        good.filter(F.col("event_type") == "order_created")
        .select("order_id", F.posexplode("items").alias("pos", "item"))
        .select(
            "order_id",
            (F.col("pos") + 1).alias("line_no"),
            F.trim("item.product_id").alias("product_id"),
            F.lower(F.trim("item.category")).alias("category"),
            F.col("item.quantity").alias("quantity"),
            F.col("item.unit_price").alias("unit_price"),
            F.round(F.col("item.quantity") * F.col("item.unit_price"), 2).alias("line_total"),
        )
    )


# ---------------------------------------------------------------------------
# Postgres helpers
# ---------------------------------------------------------------------------
def write_staging(df: DataFrame, table: str) -> None:
    # overwrite + truncate keeps the staging table's schema and just empties it
    df.write.option("truncate", "true").jdbc(PG_URL, table, mode="overwrite", properties=JDBC_PROPS)


def run_sql(spark: SparkSession, statements: list) -> None:
    """Run statements in a single transaction using the JDBC driver on the driver JVM."""
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PG_USER)
    props.setProperty("password", PG_PASSWORD)
    conn = jvm.org.postgresql.Driver().connect(PG_URL, props)
    try:
        conn.setAutoCommit(False)
        stmt = conn.createStatement()
        for sql in statements:
            stmt.execute(sql)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


MERGE_ORDERS_SQL = [
    # Raw-but-clean event log
    """
    INSERT INTO order_events (event_id, order_id, event_type, status, event_ts, kafka_partition, kafka_offset)
    SELECT event_id::uuid, order_id, event_type, status, event_ts, kafka_partition, kafka_offset
    FROM stg_events
    ON CONFLICT (event_id) DO NOTHING
    """,
    # Current order state. Status only moves forward (higher rank), so a late
    # 'created' event can never undo a 'shipped' one.
    """
    INSERT INTO orders (order_id, customer_id, country, currency, payment_method, status, status_rank,
                        item_count, order_total, created_at, updated_at, last_event_id)
    SELECT DISTINCT ON (order_id)
           order_id, customer_id, country, currency, payment_method, status, status_rank,
           item_count, order_total,
           min(event_ts) OVER (PARTITION BY order_id),
           max(event_ts) OVER (PARTITION BY order_id),
           event_id::uuid
    FROM stg_events
    ORDER BY order_id, status_rank DESC, event_ts DESC
    ON CONFLICT (order_id) DO UPDATE SET
        status        = CASE WHEN EXCLUDED.status_rank > orders.status_rank THEN EXCLUDED.status ELSE orders.status END,
        last_event_id = CASE WHEN EXCLUDED.status_rank > orders.status_rank THEN EXCLUDED.last_event_id ELSE orders.last_event_id END,
        status_rank   = GREATEST(orders.status_rank, EXCLUDED.status_rank),
        created_at    = LEAST(orders.created_at, EXCLUDED.created_at),
        updated_at    = GREATEST(orders.updated_at, EXCLUDED.updated_at)
    """,
    """
    INSERT INTO order_items (order_id, line_no, product_id, category, quantity, unit_price, line_total)
    SELECT order_id, line_no, product_id, category, quantity, unit_price, line_total
    FROM stg_items
    ON CONFLICT (order_id, line_no) DO NOTHING
    """,
    """
    INSERT INTO quarantine_events (kafka_partition, kafka_offset, reason, raw_value)
    SELECT kafka_partition, kafka_offset, reason, raw_value
    FROM stg_quarantine
    ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
    """,
]

MERGE_SALES_SQL = [
    """
    INSERT INTO sales_per_minute (window_start, window_end, category, orders, units, revenue, updated_at)
    SELECT window_start, window_end, category, orders, units, revenue, now()
    FROM stg_sales
    ON CONFLICT (window_start, category) DO UPDATE SET
        orders = EXCLUDED.orders, units = EXCLUDED.units,
        revenue = EXCLUDED.revenue, updated_at = now()
    """,
]


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------
def make_orders_sink(spark: SparkSession):
    def sink(batch: DataFrame, batch_id: int) -> None:
        batch.persist()
        try:
            if batch.isEmpty():
                return
            bad = batch.filter(F.col("reason").isNotNull()) \
                       .select("kafka_partition", "kafka_offset", "reason", "raw_value")
            good = batch.filter(F.col("reason").isNull()).dropDuplicates(["event_id"])

            events = good.select(
                "event_id", "order_id", "event_type", "status", "status_rank", "event_ts",
                "customer_id", "country", "currency", "payment_method",
                "item_count", "order_total", "kafka_partition", "kafka_offset",
            )
            items = build_items(good)

            write_staging(events, "stg_events")
            write_staging(items, "stg_items")
            write_staging(bad, "stg_quarantine")
            run_sql(spark, MERGE_ORDERS_SQL)
            print(f"[orders] batch {batch_id}: {events.count()} accepted, {bad.count()} quarantined", flush=True)
        finally:
            batch.unpersist()
    return sink


def make_sales_sink(spark: SparkSession):
    def sink(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        write_staging(batch, "stg_sales")
        run_sql(spark, MERGE_SALES_SQL)
    return sink


# ---------------------------------------------------------------------------
def main() -> None:
    spark = (
        SparkSession.builder.appName("ecommerce-orders-stream")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 20000)
        .load()
    )
    events = parse_and_validate(raw)

    orders_query = (
        events.writeStream.queryName("orders_sink")
        .foreachBatch(make_orders_sink(spark))
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/orders")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    sales = (
        events.filter(F.col("reason").isNull() & (F.col("event_type") == "order_created"))
        .withWatermark("event_ts", WATERMARK)
        .dropDuplicatesWithinWatermark(["event_id"])
        .select("event_ts", "order_id", F.explode("items").alias("item"))
        .groupBy(F.window("event_ts", "1 minute"), F.lower(F.trim("item.category")).alias("category"))
        .agg(
            F.approx_count_distinct("order_id").alias("orders"),
            F.sum("item.quantity").cast("long").alias("units"),
            F.round(F.sum(F.col("item.quantity") * F.col("item.unit_price")), 2).alias("revenue"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category", "orders", "units", "revenue",
        )
    )
    sales_query = (
        sales.writeStream.queryName("sales_per_minute")
        .outputMode("update")
        .foreachBatch(make_sales_sink(spark))
        .option("checkpointLocation", f"{CHECKPOINT_DIR}/sales")
        .trigger(processingTime=TRIGGER)
        .start()
    )

    print(f"Streaming from {KAFKA_TOPIC}; queries: {orders_query.name}, {sales_query.name}", flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
