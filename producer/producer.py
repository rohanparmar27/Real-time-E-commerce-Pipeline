"""Simulated e-commerce order event producer.

Each order moves through a lifecycle:
    order_created -> order_paid -> order_shipped -> order_delivered
with a chance of order_cancelled before shipping. Every event carries a full
snapshot of the order, the way a CDC or outbox stream usually does.

A small share of events is deliberately messy so the Spark job has something
to clean or quarantine:
  * cleanable : odd casing / whitespace in event_type and country
  * duplicate : the same event sent twice (same event_id)
  * late      : event_ts a few minutes in the past
  * invalid   : missing order_id, non-positive quantity, bad timestamp,
                or a payload that is not JSON at all

Run without Kafka for a quick look:
    python producer.py --dry-run 10
"""

import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

CATALOG = {
    "electronics": [("P-1001", 24999.0), ("P-1002", 1499.0), ("P-1003", 3999.0), ("P-1004", 58999.0)],
    "fashion": [("P-2001", 799.0), ("P-2002", 1299.0), ("P-2003", 2499.0)],
    "home": [("P-3001", 349.0), ("P-3002", 1899.0), ("P-3003", 5499.0)],
    "grocery": [("P-4001", 99.0), ("P-4002", 249.0), ("P-4003", 549.0)],
    "beauty": [("P-5001", 399.0), ("P-5002", 899.0)],
}
COUNTRIES = ["IN", "IN", "IN", "IN", "AE", "US", "GB", "SG"]
PAYMENT_METHODS = ["upi", "upi", "card", "card", "netbanking", "cod", "wallet"]
NEXT_STEP = {
    "order_created": ["order_paid", "order_paid", "order_paid", "order_cancelled"],
    "order_paid": ["order_shipped", "order_shipped", "order_shipped", "order_cancelled"],
    "order_shipped": ["order_delivered"],
}


def now_iso(offset_seconds: float = 0.0) -> str:
    ts = datetime.now(timezone.utc) + timedelta(seconds=offset_seconds)
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_order() -> dict:
    items = []
    for _ in range(random.choices([1, 2, 3, 4], weights=[50, 30, 15, 5])[0]):
        category = random.choice(list(CATALOG))
        product_id, price = random.choice(CATALOG[category])
        items.append({
            "product_id": product_id,
            "category": category,
            "quantity": random.choices([1, 2, 3], weights=[75, 20, 5])[0],
            "unit_price": price,
        })
    return {
        "order_id": f"ORD-{uuid.uuid4().hex[:10].upper()}",
        "customer_id": f"CUST-{random.randint(1, 5000):05d}",
        "country": random.choice(COUNTRIES),
        "currency": "INR",
        "payment_method": random.choice(PAYMENT_METHODS),
        "items": items,
    }


class OrderSimulator:
    def __init__(self, dirty_rate: float):
        self.dirty_rate = dirty_rate
        self.open_orders: dict = {}   # order_id -> (last_event_type, order)
        self.last_event = None

    def _clean_event(self) -> dict:
        advance = self.open_orders and random.random() < 0.55
        if advance:
            order_id = random.choice(list(self.open_orders))
            last_type, order = self.open_orders[order_id]
            event_type = random.choice(NEXT_STEP[last_type])
            if event_type in NEXT_STEP:
                self.open_orders[order_id] = (event_type, order)
            else:
                del self.open_orders[order_id]
        else:
            order = new_order()
            event_type = "order_created"
            self.open_orders[order["order_id"]] = (event_type, order)
            # keep memory bounded if the stream runs for days
            if len(self.open_orders) > 5000:
                self.open_orders.pop(next(iter(self.open_orders)))
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_ts": now_iso(),
            "order": json.loads(json.dumps(order)),  # deep copy
        }

    def next_payload(self) -> str:
        """Return the next message value as a string (usually JSON)."""
        if self.last_event and random.random() < self.dirty_rate / 2:
            return json.dumps(self.last_event)            # duplicate delivery

        event = self._clean_event()
        self.last_event = event

        if random.random() < self.dirty_rate:
            kind = random.choice(["cleanable", "late", "missing_id", "bad_qty", "bad_ts", "not_json"])
            if kind == "cleanable":
                event["event_type"] = f"  {event['event_type'].upper()} "
                event["order"]["country"] = event["order"]["country"].lower()
            elif kind == "late":
                event["event_ts"] = now_iso(-random.randint(60, 600))
            elif kind == "missing_id":
                event["order"]["order_id"] = None
            elif kind == "bad_qty":
                event["order"]["items"][0]["quantity"] = random.choice([0, -1])
            elif kind == "bad_ts":
                event["event_ts"] = "not-a-timestamp"
            elif kind == "not_json":
                return "{broken json " + event["event_id"]
        return json.dumps(event)


def run_dry(n: int, sim: OrderSimulator) -> None:
    for _ in range(n):
        print(sim.next_payload())


def run_kafka(sim: OrderSimulator, bootstrap: str, topic: str, eps: float) -> None:
    from confluent_kafka import Producer  # imported here so --dry-run needs no Kafka client

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50, "acks": "all"})
    interval = 1.0 / eps
    sent = 0
    print(f"Producing to {topic} on {bootstrap} at ~{eps}/s", flush=True)
    while True:
        payload = sim.next_payload()
        try:
            key = json.loads(payload)["order"]["order_id"] or ""
        except (ValueError, KeyError, TypeError):
            key = ""
        # Keying by order_id keeps each order's events in order within a partition
        producer.produce(topic, key=key.encode(), value=payload.encode())
        producer.poll(0)
        sent += 1
        if sent % 500 == 0:
            print(f"sent {sent} events, {len(sim.open_orders)} open orders", flush=True)
        time.sleep(interval * random.uniform(0.5, 1.5))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", type=int, metavar="N", help="print N events to stdout and exit")
    parser.add_argument("--seed", type=int, help="random seed for repeatable output")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)
    sim = OrderSimulator(dirty_rate=float(os.getenv("DIRTY_RATE", "0.05")))

    if args.dry_run:
        run_dry(args.dry_run, sim)
        return
    run_kafka(
        sim,
        bootstrap=os.getenv("KAFKA_BOOTSTRAP", "localhost:29092"),
        topic=os.getenv("KAFKA_TOPIC", "orders.events"),
        eps=float(os.getenv("EVENTS_PER_SECOND", "20")),
    )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
