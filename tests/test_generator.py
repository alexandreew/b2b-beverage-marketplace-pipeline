import csv
import json
from datetime import date
from pathlib import Path

import pytest

from generator.config import GeneratorConfig
from generator.dirty import STATE_VARIANTS
from generator.simulation import Simulation


def run(tmp_path: Path, dirty_rate: float, seed: int = 7) -> Path:
    out = tmp_path / f"raw_{dirty_rate}_{seed}"
    config = GeneratorConfig(start=date(2025, 1, 1), end=date(2025, 3, 31), retailers=200,
                             seed=seed, dirty_rate=dirty_rate, output_dir=out)
    Simulation(config).run(progress=False)
    return out


def read_csv(root: Path, entity: str) -> list[dict]:
    rows = []
    for path in sorted((root / "erp" / entity).glob("*.csv")):
        with path.open(encoding="utf-8") as f:
            rows += list(csv.DictReader(f))
    return rows


def read_jsonl(root: Path, system: str, entity: str) -> list[dict]:
    rows = []
    for path in sorted((root / system / entity).glob("*.jsonl")):
        rows += [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    return rows


@pytest.fixture(scope="module")
def clean(tmp_path_factory) -> Path:
    return run(tmp_path_factory.mktemp("clean"), dirty_rate=0.0)


@pytest.fixture(scope="module")
def dirty(tmp_path_factory) -> Path:
    return run(tmp_path_factory.mktemp("dirty"), dirty_rate=0.05)


def test_writes_every_entity_in_its_system(clean):
    expected = {
        "erp": {"distribution_centers", "suppliers", "products", "retailers", "promotions",
                "orders", "order_items"},
        "logistics": {"deliveries"},
        "finance": {"payments"},
        "warehouse": {"inventory_snapshots", "fulfillment_events"},
    }
    for system, entities in expected.items():
        found = {p.name for p in (clean / system).iterdir()}
        assert entities <= found, system


def test_daily_files_are_named_by_date(clean):
    files = sorted(p.name for p in (clean / "erp" / "orders").glob("*.csv"))
    assert files[0] == "orders_20250101.csv"
    assert files[-1] == "orders_20250331.csv"


def test_same_seed_gives_identical_output(tmp_path, clean):
    again = run(tmp_path, dirty_rate=0.0)
    for path in clean.rglob("*.*"):
        assert path.read_bytes() == (again / path.relative_to(clean)).read_bytes(), path


def test_clean_run_has_referential_integrity(clean):
    orders = read_csv(clean, "orders")
    items = read_csv(clean, "order_items")
    order_ids = {o["order_id"] for o in orders}
    product_ids = {p["product_id"] for p in read_csv(clean, "products")}
    retailer_ids = {r["retailer_id"] for r in read_csv(clean, "retailers")}
    assert len(order_ids) == len(orders), "no duplicated orders without dirt"
    assert {i["order_id"] for i in items} <= order_ids
    assert {i["product_id"] for i in items} <= product_ids
    assert {o["retailer_id"] for o in orders} <= retailer_ids
    payments = read_jsonl(clean, "finance", "payments")
    assert {p["order_id"] for p in payments} <= order_ids


def test_clean_run_has_no_quality_errors(clean):
    items = read_csv(clean, "order_items")
    assert all(int(i["quantity"]) > 0 for i in items)
    assert all(i["unit_price"] for i in items)
    valid_states = set(STATE_VARIANTS)
    assert {o["state"] for o in read_csv(clean, "orders")} <= valid_states


def test_dirty_run_injects_errors(dirty):
    orders = read_csv(dirty, "orders")
    items = read_csv(dirty, "order_items")
    assert len({o["order_id"] for o in orders}) < len(orders), "duplicated orders"
    assert any(int(i["quantity"]) < 0 for i in items), "negative quantities"
    assert any(o["state"] not in STATE_VARIANTS for o in orders), "inconsistent states"
    assert any(not o["channel"] for o in orders), "missing values"
    payments = read_jsonl(dirty, "finance", "payments")
    assert any(isinstance(p["amount"], str) for p in payments), "amount as text"


def test_deliveries_have_schedule_then_outcome(clean):
    deliveries = read_jsonl(clean, "logistics", "deliveries")
    statuses = {d["status"] for d in deliveries}
    assert {"scheduled", "delivered"} <= statuses
    delivered = [d for d in deliveries if d["status"] == "delivered"]
    late = [d for d in delivered if d["delivered_at"] > d["window_end"]]
    assert 0 < len(late) < len(delivered)


def test_credit_payments_open_then_some_get_paid(clean):
    payments = read_jsonl(clean, "finance", "payments")
    credit = [p for p in payments if p["method"] == "credit"]
    assert any(p["status"] == "open" for p in credit)
    assert all(p["status"] == "paid" for p in payments if p["method"] != "credit")


def test_partner_stock_reports_have_no_distribution_center(clean):
    snapshots = read_jsonl(clean, "warehouse", "inventory_snapshots")
    sources = {s["stock_source"] for s in snapshots}
    assert sources == {"own_dc", "partner_reported"}
    assert all(s["distribution_center_id"] is None
               for s in snapshots if s["stock_source"] == "partner_reported")


@pytest.mark.parametrize("kwargs", [
    {"start": date(2025, 2, 1), "end": date(2025, 1, 1)},
    {"retailers": 0},
    {"dirty_rate": 1.5},
])
def test_invalid_config_is_rejected(kwargs):
    with pytest.raises(ValueError):
        GeneratorConfig(**kwargs)
