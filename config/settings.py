"""Shared project settings. Paths work both in Docker and on the host."""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Prefer Docker-mounted lakehouse root; fall back to local ./data
DELTA_ROOT = Path(os.getenv("DELTA_ROOT", PROJECT_ROOT / "data" / "delta"))
CHECKPOINT_ROOT = Path(os.getenv("CHECKPOINT_ROOT", PROJECT_ROOT / "data" / "checkpoints"))
SEED_ROOT = Path(os.getenv("SEED_ROOT", PROJECT_ROOT / "data" / "seed"))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

TOPICS = {
    "clickstream": "clickstream",
    "orders": "orders",
    "product_updates": "product_updates",
    "customer_updates": "customer_updates",
}

# Catalog sizes sized for 8 GB RAM + broadcast join
N_PRODUCTS = int(os.getenv("N_PRODUCTS", "8000"))
N_CUSTOMERS = int(os.getenv("N_CUSTOMERS", "20000"))

# EORS hero brands (~65% of traffic)
HERO_BRANDS = ("Roadster", "HRX", "H&M")
EORS_SKEW_RATIO = float(os.getenv("EORS_SKEW_RATIO", "0.65"))

# Fashion return / RTO modeling
RETURN_RATE = float(os.getenv("RETURN_RATE", "0.30"))
# Must stay within fact MERGE prune window
MERGE_PRUNE_DAYS = int(os.getenv("MERGE_PRUNE_DAYS", "60"))
MAX_RETURN_LAG_DAYS = min(MERGE_PRUNE_DAYS - 1, int(os.getenv("MAX_RETURN_LAG_DAYS", "45")))

EVENTS_PER_SEC = float(os.getenv("EVENTS_PER_SEC", "20"))

BRONZE_TABLES = {
    "clickstream": "bronze_clickstream",
    "orders": "bronze_orders",
    "product_updates": "bronze_product_updates",
    "customer_updates": "bronze_customer_updates",
}

INSIDER_TIERS = ("NONE", "INSIDER", "ELITE", "ICON")

CATEGORIES = {
    "Men": ["Tshirts", "Casual Shoes", "Jeans", "Shirts", "Track Pants"],
    "Women": ["Kurtas", "Handbags", "Heels", "Dresses", "Sarees"],
    "Kids": ["Tshirts", "Shorts", "Sandals"],
}

OTHER_BRANDS = (
    "Nike",
    "Puma",
    "Adidas",
    "Levis",
    "Only",
    "Vero Moda",
    "Wrogn",
    "UCB",
    "Van Heusen",
    "Allen Solly",
)


def delta_path(table: str) -> str:
    return str(DELTA_ROOT / table)


def checkpoint_path(name: str) -> str:
    return str(CHECKPOINT_ROOT / name)
