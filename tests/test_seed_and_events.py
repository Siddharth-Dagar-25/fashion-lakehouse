"""Unit tests that do not require Kafka or Spark."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from generator.producer import Catalog, make_click, make_order_placed, make_order_transition
from generator.seed_catalog import build_customers, build_dates, build_products


def test_seed_products_have_hero_skew():
    products = build_products(n=1000)
    heroes = [p for p in products if p["brand"] in ("Roadster", "HRX", "H&M")]
    assert len(products) == 1000
    assert len(heroes) >= 100
    assert all("listing_price" in p for p in products)


def test_seed_customers_have_hot_users():
    customers = build_customers(n=500)
    hot = [c for c in customers if c.get("is_hot_user")]
    assert len(hot) == 20


def test_dates_cover_range():
    dates = build_dates(days=10)
    assert len(dates) == 10
    assert dates[0]["date_key"] == "20240101"


@pytest.fixture()
def tiny_catalog() -> Catalog:
    products = build_products(n=50)
    customers = build_customers(n=50)
    cat = Catalog(products=products, customers=customers)
    cat.hero_products = [p for p in products if p.get("is_hero_sku")]
    cat.other_products = [p for p in products if not p.get("is_hero_sku")]
    cat.hot_customers = [c for c in customers if c.get("is_hot_user")]
    cat.other_customers = [c for c in customers if not c.get("is_hot_user")]
    return cat


def test_click_event_shape(tiny_catalog: Catalog):
    event = make_click(tiny_catalog)
    assert event["event_type"] in ("page_view", "size_select", "wishlist_add", "add_to_cart")
    assert event["event_id"]
    assert event["product_id"].startswith("P")


def test_order_return_net_revenue_zero(tiny_catalog: Catalog):
    placed, open_order = make_order_placed(tiny_catalog)
    assert placed["order_status"] == "PLACED"
    assert placed["gmv"] == placed["net_revenue"]
    now = datetime.now(timezone.utc)
    returned = make_order_transition(open_order, "REFUNDED", now)
    assert returned["gmv"] == open_order.gmv
    assert returned["net_revenue"] == 0.0


def test_seed_script_writes_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from generator import seed_catalog

    monkeypatch.setattr(seed_catalog, "SEED_ROOT", tmp_path)
    monkeypatch.setattr(seed_catalog, "N_PRODUCTS", 20)
    monkeypatch.setattr(seed_catalog, "N_CUSTOMERS", 20)
    seed_catalog.main()
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["n_products"] == 20
    assert (tmp_path / "dim_product.jsonl").exists()
