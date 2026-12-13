"""Batch test of the streaming transformations, without Kafka or Postgres.

Feeds producer output (with a high dirty rate) through parse_and_validate and
build_items, and checks the results against an independent Python tally.

    pip install pyspark==3.5.1
    python tests/test_transform.py
"""

import json
import os
import random
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [os.path.join(ROOT, "spark"), os.path.join(ROOT, "producer")]

from pyspark.sql import SparkSession, functions as F  # noqa: E402

import producer  # noqa: E402
import stream_orders as so  # noqa: E402


def expected_reason(payload: str):
    try:
        e = json.loads(payload)
    except ValueError:
        return "malformed_json"
    o = e["order"]
    if not o["order_id"]:
        return "missing_order_id"
    if e["event_ts"] == "not-a-timestamp":
        return "bad_timestamp"
    if any(i["quantity"] <= 0 for i in o["items"]):
        return "bad_quantity"
    return None


def main() -> None:
    random.seed(42)
    sim = producer.OrderSimulator(dirty_rate=0.3)
    payloads = [sim.next_payload() for _ in range(3000)]
    rows = [(i % 3, i, p.encode()) for i, p in enumerate(payloads)]

    spark = (SparkSession.builder.master("local[2]").appName("test")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    raw = spark.createDataFrame(rows, "partition INT, offset LONG, value BINARY")
    out = so.parse_and_validate(raw).cache()

    # 1. every row gets exactly the reason we expect
    got = {r.kafka_offset: r.reason for r in out.select("kafka_offset", "reason").collect()}
    mismatches = [(i, got[i], expected_reason(p)) for i, p in enumerate(payloads) if got[i] != expected_reason(p)]
    assert not mismatches, f"{len(mismatches)} reason mismatches, e.g. {mismatches[:3]}"

    good = out.filter(F.col("reason").isNull()).dropDuplicates(["event_id"])
    bad_counts = {r.reason: r["count"] for r in out.groupBy("reason").count().collect() if r.reason}

    # 2. cleaning: normalised casing, valid status, no duplicates
    assert good.filter(F.col("event_type") != F.lower(F.trim("event_type"))).count() == 0
    assert good.filter(F.col("country") != F.upper("country")).count() == 0
    assert good.filter(F.col("status").isNull() | F.col("status_rank").isNull()).count() == 0
    assert good.count() == good.select("event_id").distinct().count()
    accepted_unique = len({json.loads(p)["event_id"] for p in payloads if expected_reason(p) is None})
    assert good.count() == accepted_unique, (good.count(), accepted_unique)

    # 3. totals: order_total equals the sum of its line totals
    items = so.build_items(good)
    check = (items.groupBy("order_id").agg(F.round(F.sum("line_total"), 2).alias("lines"))
             .join(good.filter(F.col("event_type") == "order_created").select("order_id", "order_total"), "order_id"))
    assert check.filter(F.abs(F.col("lines") - F.col("order_total")) > 0.01).count() == 0
    assert items.filter(F.col("quantity") <= 0).count() == 0

    # 4. the windowed aggregation logic works in batch form
    sales = (good.filter(F.col("event_type") == "order_created")
             .select("event_ts", "order_id", F.explode("items").alias("item"))
             .groupBy(F.window("event_ts", "1 minute"), F.col("item.category").alias("category"))
             .agg(F.sum("item.quantity").alias("units")))
    assert sales.agg(F.sum("units")).first()[0] == items.agg(F.sum("quantity")).first()[0]

    print(f"events: {len(payloads)}  accepted (unique): {good.count()}  rejected: {bad_counts}")
    print(f"line items: {items.count()}  orders created: {check.count()}")
    print("ALL CHECKS PASSED")
    spark.stop()


if __name__ == "__main__":
    main()
