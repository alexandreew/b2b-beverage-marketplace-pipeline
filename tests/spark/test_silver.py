import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pipeline.silver import (  # noqa: E402
    silver_order_items,
    silver_orders,
    silver_retailers,
)
from pipeline.spark import get_spark  # noqa: E402

pytestmark = pytest.mark.spark

AUDIT = ("raw/file.csv", None)


@pytest.fixture(scope="module")
def spark():
    session = get_spark("silver-test")
    yield session
    session.stop()


def bronze(spark, columns, rows):
    """DataFrame shaped like Bronze: every column as text, plus the audit columns."""
    cols = ", ".join(f"{c} string" for c in [*columns, "_source_file"])
    schema = f"{cols}, _ingested_at timestamp"
    return spark.createDataFrame([(*r, *AUDIT) for r in rows], schema)


ORDER_COLS = ["order_id", "retailer_id", "order_ts", "channel", "state", "distribution_center_id"]


def test_orders_removes_duplicates(spark):
    row = ("O1", "R1", "2024-12-01T10:00:00", "app", "SP", "DC01")
    out = silver_orders(bronze(spark, ORDER_COLS, [row, row]))
    assert out.count() == 1


@pytest.mark.parametrize("raw", ["SP", "sp", " SP", "S.P.", "Sao Paulo"])
def test_orders_normalizes_state(spark, raw):
    row = ("O1", "R1", "2024-12-01T10:00:00", "app", raw, "DC01")
    out = silver_orders(bronze(spark, ORDER_COLS, [row])).first()
    assert out.state == "SP"
    assert out.state_raw == raw
    assert out._dq_issues == []


def test_orders_flags_problems(spark):
    row = ("O1", "R1", "not a date", None, "Atlantis", "DC01")
    out = silver_orders(bronze(spark, ORDER_COLS, [row])).first()
    assert sorted(out._dq_issues) == ["invalid_order_ts", "missing_channel", "unknown_state"]


ITEM_COLS = ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "list_price",
             "promotion_id"]


def test_order_items_types_and_flags(spark):
    rows = [
        ("I1", "O1", "P1", "2", "79.51", "79.51", ""),
        ("I2", "O1", "P2", "-3", None, "10.00", "PR1"),
    ]
    out = {r.order_item_id: r for r in silver_order_items(bronze(spark, ITEM_COLS, rows)).collect()}

    assert out["I1"].quantity == 2
    assert str(out["I1"].unit_price) == "79.51"
    assert out["I1"].promotion_id is None
    assert out["I1"]._dq_issues == []

    assert out["I2"].promotion_id == "PR1"
    assert sorted(out["I2"]._dq_issues) == ["missing_unit_price", "non_positive_quantity"]


RETAILER_COLS = ["retailer_id", "cnpj", "name", "retailer_type", "state", "city", "signup_date",
                 "credit_eligible"]


def test_retailers_types_and_flags(spark):
    rows = [
        ("R1", "22.768.040/0001-10", "Bar A", "bar", "rj", "Rio", "2024-06-18", "False"),
        ("R1", "22.768.040/0001-10", "Bar A", "bar", "rj", "Rio", "2024-06-18", "False"),
        ("R2", None, "Bar B", "bar", "Minas Gerais", "BH", "2024-01-02", "True"),
    ]
    out = {r.retailer_id: r for r in silver_retailers(bronze(spark, RETAILER_COLS, rows)).collect()}

    assert len(out) == 2
    assert out["R1"].state == "RJ"
    assert out["R1"].credit_eligible is False
    assert str(out["R1"].signup_date) == "2024-06-18"
    assert out["R2"].state == "MG"
    assert out["R2"].credit_eligible is True
    assert out["R2"]._dq_issues == ["missing_cnpj"]
