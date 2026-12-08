"""Kafka producer: fashion clickstream, orders (with returns/RTO), and dim updates.

Designed with:
- EORS traffic skew (~65% to Roadster / HRX / H&M + hot users)
- Order lifecycle with delayed return/RTO events capped within MERGE_PRUNE_DAYS

Usage (Kafka must be reachable at KAFKA_BOOTSTRAP):
    python -m generator.seed_catalog
    python -m generator.producer --duration 120
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import (  # noqa: E402
    EORS_SKEW_RATIO,
    EVENTS_PER_SEC,
    HERO_BRANDS,
    KAFKA_BOOTSTRAP,
    MAX_RETURN_LAG_DAYS,
    RETURN_RATE,
    SEED_ROOT,
    TOPICS,
)


def _kafka():
    """Lazy import so unit tests can exercise event builders without Kafka."""
    from kafka import KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    return KafkaProducer, KafkaAdminClient, NewTopic, TopicAlreadyExistsError

RNG = random.Random(7)
CLICK_EVENTS = ("page_view", "size_select", "wishlist_add", "add_to_cart")
ORDER_FLOW = ("PLACED", "SHIPPED", "DELIVERED")
RETURN_STATES = ("RETURN_INITIATED", "RTO", "REFUNDED")


@dataclass
class Catalog:
    products: list[dict] = field(default_factory=list)
    customers: list[dict] = field(default_factory=list)
    hero_products: list[dict] = field(default_factory=list)
    other_products: list[dict] = field(default_factory=list)
    hot_customers: list[dict] = field(default_factory=list)
    other_customers: list[dict] = field(default_factory=list)


@dataclass
class OpenOrder:
    order_id: str
    customer_id: str
    product_id: str
    style_id: str
    brand: str
    gmv: float
    order_date: str
    placed_at: datetime
    next_state_idx: int = 1  # next in ORDER_FLOW after PLACED
    will_return: bool = False
    return_kind: str = "RETURN_INITIATED"  # or RTO
    return_at: datetime | None = None
    lifecycle_done: bool = False


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _load_jsonl(path: Path) -> list[dict]:
    rows: list[dict] = []
    with path.open(encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def load_catalog() -> Catalog:
    products = _load_jsonl(SEED_ROOT / "dim_product.jsonl")
    customers = _load_jsonl(SEED_ROOT / "dim_customer.jsonl")
    if not products or not customers:
        raise SystemExit("Seed catalog missing. Run: python -m generator.seed_catalog")

    cat = Catalog(products=products, customers=customers)
    cat.hero_products = [p for p in products if p.get("is_hero_sku") or p["brand"] in HERO_BRANDS]
    cat.other_products = [p for p in products if p not in cat.hero_products]
    cat.hot_customers = [c for c in customers if c.get("is_hot_user")]
    cat.other_customers = [c for c in customers if not c.get("is_hot_user")]
    return cat


def ensure_topics(bootstrap: str = KAFKA_BOOTSTRAP) -> None:
    _, KafkaAdminClient, NewTopic, TopicAlreadyExistsError = _kafka()
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="fashion-admin")
    topics = [
        NewTopic(name=name, num_partitions=3, replication_factor=1)
        for name in TOPICS.values()
    ]
    try:
        admin.create_topics(new_topics=topics, validate_only=False)
        print(f"Created topics: {list(TOPICS.values())}")
    except TopicAlreadyExistsError:
        print("Topics already exist")
    except Exception as exc:  # noqa: BLE001
        if "TopicAlreadyExists" in type(exc).__name__ or "already exists" in str(exc).lower():
            print("Topics already exist")
        else:
            raise
    finally:
        admin.close()


def pick_product(cat: Catalog) -> dict:
    if RNG.random() < EORS_SKEW_RATIO and cat.hero_products:
        return RNG.choice(cat.hero_products)
    return RNG.choice(cat.other_products or cat.products)


def pick_customer(cat: Catalog) -> dict:
    # ~20% of skewed traffic from hot guest/bot users
    if RNG.random() < EORS_SKEW_RATIO * 0.3 and cat.hot_customers:
        return RNG.choice(cat.hot_customers)
    return RNG.choice(cat.other_customers or cat.customers)


def make_click(cat: Catalog, event_time: datetime | None = None) -> dict[str, Any]:
    product = pick_product(cat)
    customer = pick_customer(cat)
    et = event_time or _utc_now()
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": RNG.choice(CLICK_EVENTS),
        "event_time": _iso(et),
        "customer_id": customer["customer_id"],
        "session_id": f"S{uuid.uuid4().hex[:12]}",
        "product_id": product["product_id"],
        "style_id": product["style_id"],
        "brand": product["brand"],
        "article_type": product["article_type"],
        "category": product["category"],
        "device": RNG.choice(["ios", "android", "web"]),
        "platform": RNG.choice(["app", "mweb", "desktop"]),
    }


def make_order_placed(cat: Catalog, event_time: datetime | None = None) -> tuple[dict[str, Any], OpenOrder]:
    product = pick_product(cat)
    customer = pick_customer(cat)
    et = event_time or _utc_now()
    qty = RNG.choice([1, 1, 1, 2])
    gmv = round(float(product["listing_price"]) * qty, 2)
    order_id = f"O{uuid.uuid4().hex[:12].upper()}"
    will_return = RNG.random() < RETURN_RATE
    return_kind = RNG.choice(["RETURN_INITIATED", "RETURN_INITIATED", "RTO"])
    # Delay returns inside prune window
    return_lag_days = RNG.randint(3, max(3, MAX_RETURN_LAG_DAYS)) if will_return else 0
    open_order = OpenOrder(
        order_id=order_id,
        customer_id=customer["customer_id"],
        product_id=product["product_id"],
        style_id=product["style_id"],
        brand=product["brand"],
        gmv=gmv,
        order_date=et.date().isoformat(),
        placed_at=et,
        will_return=will_return,
        return_kind=return_kind,
        return_at=(et + timedelta(days=return_lag_days, hours=RNG.randint(1, 20))) if will_return else None,
    )
    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": "order_status",
        "order_status": "PLACED",
        "event_time": _iso(et),
        "order_id": order_id,
        "order_date": open_order.order_date,
        "customer_id": customer["customer_id"],
        "product_id": product["product_id"],
        "style_id": product["style_id"],
        "brand": product["brand"],
        "qty": qty,
        "gmv": gmv,
        "net_revenue": gmv,
        "payment_method": RNG.choice(["COD", "UPI", "CARD", "WALLET"]),
    }
    return event, open_order


def make_order_transition(order: OpenOrder, status: str, event_time: datetime) -> dict[str, Any]:
    net = order.gmv
    if status in ("RETURN_INITIATED", "RTO", "REFUNDED"):
        net = 0.0
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "order_status",
        "order_status": status,
        "event_time": _iso(event_time),
        "order_id": order.order_id,
        "order_date": order.order_date,
        "customer_id": order.customer_id,
        "product_id": order.product_id,
        "style_id": order.style_id,
        "brand": order.brand,
        "qty": 1,
        "gmv": order.gmv,
        "net_revenue": net,
        "payment_method": None,
    }


def make_product_update(cat: Catalog, event_time: datetime | None = None) -> dict[str, Any]:
    product = pick_product(cat)
    et = event_time or _utc_now()
    discount = RNG.choice([10, 20, 30, 40, 50, 60, 70])
    mrp = float(product["mrp"])
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "product_update",
        "event_time": _iso(et),
        "product_id": product["product_id"],
        "style_id": product["style_id"],
        "brand": product["brand"],
        "gender": product["gender"],
        "article_type": product["article_type"],
        "category": product["category"],
        "mrp": mrp,
        "discount_pct": discount,
        "listing_price": round(mrp * (1 - discount / 100), 2),
    }


def make_customer_update(cat: Catalog, event_time: datetime | None = None) -> dict[str, Any]:
    customer = pick_customer(cat)
    et = event_time or _utc_now()
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "customer_update",
        "event_time": _iso(et),
        "customer_id": customer["customer_id"],
        "city": RNG.choice(
            ["Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Chennai", "Pune", "Kolkata"]
        ),
        "loyalty_tier": RNG.choice(["NONE", "INSIDER", "ELITE", "ICON"]),
    }


def build_producer(bootstrap: str):
    KafkaProducer, *_ = _kafka()
    return KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: (k or "").encode("utf-8"),
        acks="all",
        linger_ms=20,
        retries=3,
    )


def advance_open_orders(
    producer: Any,
    open_orders: list[OpenOrder],
    now: datetime,
) -> list[OpenOrder]:
    remaining: list[OpenOrder] = []
    for order in open_orders:
        if order.lifecycle_done:
            continue

        # Progress PLACED -> SHIPPED -> DELIVERED on a short schedule
        if order.next_state_idx < len(ORDER_FLOW):
            due = order.placed_at + timedelta(minutes=2 * order.next_state_idx)
            if now >= due:
                status = ORDER_FLOW[order.next_state_idx]
                event = make_order_transition(order, status, now)
                producer.send(TOPICS["orders"], key=order.order_id, value=event)
                order.next_state_idx += 1
                if status == "DELIVERED" and not order.will_return:
                    order.lifecycle_done = True

        # Late return / RTO / refund after delivery
        if (
            order.next_state_idx >= len(ORDER_FLOW)
            and order.will_return
            and order.return_at
            and now >= order.return_at
            and not order.lifecycle_done
        ):
            ret = make_order_transition(order, order.return_kind, now)
            producer.send(TOPICS["orders"], key=order.order_id, value=ret)
            refund_time = now + timedelta(hours=RNG.randint(1, 6))
            refund = make_order_transition(order, "REFUNDED", refund_time)
            # Emit refund shortly after (same loop tick if lag is tiny; else schedule via timestamp)
            producer.send(TOPICS["orders"], key=order.order_id, value=refund)
            order.lifecycle_done = True

        if not order.lifecycle_done:
            remaining.append(order)
    return remaining


def run(duration_sec: int, rate: float, bootstrap: str) -> None:
    ensure_topics(bootstrap)
    cat = load_catalog()
    producer = build_producer(bootstrap)
    open_orders: list[OpenOrder] = []
    start = time.time()
    sent = {"clickstream": 0, "orders": 0, "product_updates": 0, "customer_updates": 0}

    print(
        f"Producing to {bootstrap} for {duration_sec}s at ~{rate} events/s "
        f"(EORS skew={EORS_SKEW_RATIO}, return_rate={RETURN_RATE})"
    )

    try:
        while time.time() - start < duration_sec:
            loop_start = time.time()
            now = _utc_now()
            # Mix: mostly clicks, some orders, rare dim updates
            roll = RNG.random()
            if roll < 0.72:
                event = make_click(cat, now)
                producer.send(TOPICS["clickstream"], key=event["customer_id"], value=event)
                sent["clickstream"] += 1
            elif roll < 0.90:
                event, open_order = make_order_placed(cat, now)
                producer.send(TOPICS["orders"], key=open_order.order_id, value=event)
                open_orders.append(open_order)
                sent["orders"] += 1
            elif roll < 0.96:
                event = make_product_update(cat, now)
                producer.send(TOPICS["product_updates"], key=event["product_id"], value=event)
                sent["product_updates"] += 1
            else:
                event = make_customer_update(cat, now)
                producer.send(TOPICS["customer_updates"], key=event["customer_id"], value=event)
                sent["customer_updates"] += 1

            open_orders = advance_open_orders(producer, open_orders, now)

            # Pace to target rate
            elapsed = time.time() - loop_start
            sleep_for = max(0.0, (1.0 / max(rate, 0.1)) - elapsed)
            if sleep_for:
                time.sleep(sleep_for)
    finally:
        producer.flush()
        producer.close()

    print("Done.", json.dumps(sent), f"open_orders_remaining={len(open_orders)}")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Fashion lakehouse Kafka producer")
    p.add_argument("--duration", type=int, default=120, help="Seconds to produce")
    p.add_argument("--rate", type=float, default=EVENTS_PER_SEC, help="Approx events/sec")
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP, help="Kafka bootstrap servers")
    return p.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run(args.duration, args.rate, args.bootstrap)
