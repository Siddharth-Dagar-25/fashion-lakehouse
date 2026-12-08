"""Bootstrap product / customer / date seed catalogs for dims + broadcast joins.

Writes JSONL under data/seed/ so Spark can load into Delta without Kafka.
Run once before streaming:
    python -m generator.seed_catalog
"""

from __future__ import annotations

import json
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

# Allow `python -m generator.seed_catalog` from project root
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from config.settings import (  # noqa: E402
    CATEGORIES,
    HERO_BRANDS,
    INSIDER_TIERS,
    N_CUSTOMERS,
    N_PRODUCTS,
    OTHER_BRANDS,
    SEED_ROOT,
)

RNG = random.Random(42)


def _style_id(i: int) -> str:
    return f"STY{i:07d}"


def _product_id(i: int) -> str:
    return f"P{i:07d}"


def _customer_id(i: int) -> str:
    return f"C{i:07d}"


def build_products(n: int | None = None) -> list[dict]:
    n = N_PRODUCTS if n is None else n
    brands = list(HERO_BRANDS) + list(OTHER_BRANDS)
    products: list[dict] = []
    for i in range(1, n + 1):
        # First ~15% of SKUs are hero-brand flash-sale styles (join skew source)
        if i <= int(n * 0.15):
            brand = HERO_BRANDS[i % len(HERO_BRANDS)]
            is_hero = True
        else:
            brand = brands[i % len(brands)]
            is_hero = brand in HERO_BRANDS

        gender = RNG.choice(list(CATEGORIES.keys()))
        article_type = RNG.choice(CATEGORIES[gender])
        mrp = RNG.choice([499, 699, 999, 1299, 1499, 1999, 2499, 2999])
        discount_pct = RNG.choice([0, 10, 20, 30, 40, 50, 60]) if is_hero else RNG.choice([0, 10, 20, 30])
        listing_price = round(mrp * (1 - discount_pct / 100), 2)

        products.append(
            {
                "product_id": _product_id(i),
                "style_id": _style_id(i),
                "brand": brand,
                "gender": gender,
                "article_type": article_type,
                "category": gender,
                "mrp": mrp,
                "discount_pct": discount_pct,
                "listing_price": listing_price,
                "is_hero_sku": is_hero,
                "effective_from": "2024-01-01T00:00:00Z",
                "effective_to": None,
                "is_current": True,
            }
        )
    return products


def build_customers(n: int | None = None) -> list[dict]:
    n = N_CUSTOMERS if n is None else n
    cities = [
        "Bengaluru",
        "Mumbai",
        "Delhi",
        "Hyderabad",
        "Chennai",
        "Pune",
        "Kolkata",
        "Jaipur",
        "Ahmedabad",
        "Chandigarh",
    ]
    # Hot guest / bot users for EORS skew experiments
    hot_users = {_customer_id(i) for i in range(1, 21)}
    customers: list[dict] = []
    for i in range(1, n + 1):
        cid = _customer_id(i)
        customers.append(
            {
                "customer_id": cid,
                "city": RNG.choice(cities),
                "loyalty_tier": RNG.choices(INSIDER_TIERS, weights=[55, 25, 15, 5])[0],
                "is_hot_user": cid in hot_users,
                "effective_from": "2024-01-01T00:00:00Z",
                "effective_to": None,
                "is_current": True,
            }
        )
    return customers


def build_dates(start: date = date(2024, 1, 1), days: int = 800) -> list[dict]:
    rows: list[dict] = []
    for offset in range(days):
        d = start + timedelta(days=offset)
        rows.append(
            {
                "date_key": d.strftime("%Y%m%d"),
                "full_date": d.isoformat(),
                "year": d.year,
                "month": d.month,
                "day": d.day,
                "day_of_week": d.strftime("%A"),
                "is_weekend": d.weekday() >= 5,
            }
        )
    return rows


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=True) + "\n")


def main() -> None:
    SEED_ROOT.mkdir(parents=True, exist_ok=True)
    products = build_products()
    customers = build_customers()
    dates = build_dates()

    _write_jsonl(SEED_ROOT / "dim_product.jsonl", products)
    _write_jsonl(SEED_ROOT / "dim_customer.jsonl", customers)
    _write_jsonl(SEED_ROOT / "dim_date.jsonl", dates)

    meta = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "n_products": len(products),
        "n_customers": len(customers),
        "n_dates": len(dates),
        "hero_brands": list(HERO_BRANDS),
        "hero_sku_count": sum(1 for p in products if p["is_hero_sku"]),
    }
    (SEED_ROOT / "manifest.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(f"Seeded catalog under {SEED_ROOT}")
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
