import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")

from pyspark.sql import functions as F  # noqa: E402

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


PAYMENT_COLS = ["payment_id", "order_id", "retailer_id", "amount", "method", "terms_days",
                "due_date", "status", "paid_at", "updated_at"]


def test_payments_keeps_latest_version_and_parses_brazilian_amount(spark):
    rows = [
        ("PY1", "O1", "R1", "1710,90", "credit", "28", "2024-12-29", "open", None,
         "2024-12-01T18:24:33"),
        ("PY1", "O1", "R1", "1710,90", "credit", "28", "2024-12-29", "paid",
         "2024-12-24T10:01:00", "2024-12-24T10:01:00"),
        ("PY2", "O2", "R2", "79.51", "pix", "0", "2024-12-01", "paid", None,
         "2024-12-01T13:37:37"),
    ]
    from pipeline.silver import silver_payments

    out = {r.payment_id: r for r in silver_payments(bronze(spark, PAYMENT_COLS, rows)).collect()}

    assert len(out) == 2
    assert out["PY1"].status == "paid"
    assert str(out["PY1"].amount) == "1710.90"
    assert out["PY1"]._dq_issues == []
    assert str(out["PY2"].amount) == "79.51"
    assert out["PY2"]._dq_issues == ["paid_without_paid_at"]


DELIVERY_COLS = ["delivery_id", "order_id", "shipped_by", "supplier_id", "distribution_center_id",
                 "scheduled_date", "window_start", "window_end", "status", "delivered_at",
                 "updated_at"]


@pytest.mark.parametrize("raw", ["2024-12-03T10:15:00", "03/12/2024 10:15"])
def test_deliveries_parses_both_timestamp_formats(spark, raw):
    from pipeline.silver import silver_deliveries

    base = ("D1", "O1", "platform", None, "DC01", "2024-12-03", "2024-12-03T08:00:00",
            "2024-12-03T12:00:00")
    rows = [
        (*base, "scheduled", None, "2024-12-01T13:10:37"),
        (*base, "delivered", raw, "2024-12-03T10:15:00"),
    ]
    df = silver_deliveries(bronze(spark, DELIVERY_COLS, rows))
    # Format inside Spark: collect() would convert to the Python process time zone.
    out = df.withColumn(
        "delivered_str", F.date_format("delivered_at", "yyyy-MM-dd HH:mm")
    ).collect()

    assert len(out) == 1
    assert out[0].status == "delivered"
    assert out[0].delivered_str == "2024-12-03 10:15"
    assert out[0]._dq_issues == []


def test_deliveries_flags_delivered_without_timestamp(spark):
    from pipeline.silver import silver_deliveries

    row = ("D1", "O1", "platform", None, "DC01", "2024-12-03", "2024-12-03T08:00:00",
           "2024-12-03T12:00:00", "delivered", None, "2024-12-03T10:15:00")
    out = silver_deliveries(bronze(spark, DELIVERY_COLS, [row])).first()
    assert out._dq_issues == ["delivered_without_delivered_at"]


def test_inventory_flags_negative_stock(spark):
    from pipeline.silver import silver_inventory_snapshots

    cols = ["snapshot_date", "product_id", "distribution_center_id", "stock_source",
            "quantity_on_hand"]
    rows = [
        ("2024-12-01", "P1", "DC01", "own_dc", "-15"),
        ("2024-12-01", "P2", "DC01", "own_dc", "10"),
    ]
    out = {r.product_id: r for r in silver_inventory_snapshots(bronze(spark, cols, rows)).collect()}
    assert out["P1"]._dq_issues == ["negative_quantity_on_hand"]
    assert out["P2"].quantity_on_hand == 10
    assert out["P2"]._dq_issues == []


def test_promotions_flags_bad_dates_and_discount(spark):
    from pipeline.silver import silver_promotions

    cols = ["promotion_id", "product_id", "discount_pct", "start_date", "end_date", "funded_by"]
    rows = [("PR1", "P1", "150.00", "2024-12-10", "2024-12-01", "platform")]
    out = silver_promotions(bronze(spark, cols, rows)).first()
    assert sorted(out._dq_issues) == ["end_before_start", "invalid_discount"]
