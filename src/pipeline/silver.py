"""Silver layer: cleans and types the Bronze tables.

Rules for this layer:
- remove duplicates (the same record delivered twice);
- cast every column to its proper type (date, number, boolean);
- standardize the state to its two-letter code;
- never drop a row for bad data: list the failed checks in `_dq_issues`,
  so Gold decides what to do with it and data quality can be measured.
"""

from itertools import chain

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from pipeline.settings import layer_path
from pipeline.spark import get_spark

UF_BY_NAME = {
    "SAO PAULO": "SP",
    "RIO DE JANEIRO": "RJ",
    "MINAS GERAIS": "MG",
    "PARANA": "PR",
    "SANTA CATARINA": "SC",
    "RIO GRANDE DO SUL": "RS",
    "BAHIA": "BA",
    "PERNAMBUCO": "PE",
    "CEARA": "CE",
    "GOIAS": "GO",
    "DISTRITO FEDERAL": "DF",
    "PARA": "PA",
    "AMAZONAS": "AM",
    "ESPIRITO SANTO": "ES",
}

AUDIT_COLUMNS = ["_source_file", "_ingested_at"]


def normalize_state(col: Column) -> Column:
    """' SP', 'sp', 'S.P.' and 'Sao Paulo' become 'SP'. Anything unrecognized becomes null."""
    cleaned = F.upper(F.trim(F.regexp_replace(col, r"\.", "")))
    by_name = F.create_map(*[F.lit(x) for x in chain(*UF_BY_NAME.items())])
    return (
        F.when(cleaned.isin(*UF_BY_NAME.values()), cleaned)
        .otherwise(by_name[cleaned])
    )


def dq_issues(**checks: Column) -> Column:
    """Collect the names of the failed checks in an array; empty when the row is clean."""
    flags = [F.when(cond, F.lit(name)) for name, cond in checks.items()]
    return F.filter(F.array(*flags), lambda x: x.isNotNull())


def dedupe(df: DataFrame) -> DataFrame:
    """Drop exact copies, ignoring the Bronze audit columns."""
    business = [c for c in df.columns if c not in AUDIT_COLUMNS]
    return df.dropDuplicates(business)


def silver_orders(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "order_id",
        "retailer_id",
        F.try_to_timestamp(F.col("order_ts")).alias("order_ts"),
        "channel",
        F.col("state").alias("state_raw"),
        normalize_state(F.col("state")).alias("state"),
        "distribution_center_id",
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            missing_channel=F.col("channel").isNull(),
            invalid_order_ts=F.col("order_ts").isNull(),
            unknown_state=F.col("state").isNull(),
        ),
    )


def silver_order_items(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "order_item_id",
        "order_id",
        "product_id",
        F.col("quantity").try_cast("int").alias("quantity"),
        F.col("unit_price").try_cast("decimal(12,2)").alias("unit_price"),
        F.col("list_price").try_cast("decimal(12,2)").alias("list_price"),
        F.when(F.col("promotion_id") != "", F.col("promotion_id")).alias("promotion_id"),
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            non_positive_quantity=F.col("quantity") <= 0,
            missing_unit_price=F.col("unit_price").isNull(),
        ),
    )


def silver_retailers(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "retailer_id",
        "cnpj",
        "name",
        "retailer_type",
        F.col("state").alias("state_raw"),
        normalize_state(F.col("state")).alias("state"),
        "city",
        F.try_to_date(F.col("signup_date")).alias("signup_date"),
        (F.lower("credit_eligible") == "true").alias("credit_eligible"),
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            missing_cnpj=F.col("cnpj").isNull(),
            unknown_state=F.col("state").isNull(),
        ),
    )


def latest_version(df: DataFrame, key: str, order_col: str = "updated_at") -> DataFrame:
    """Keep only the most recent version of each record.

    Deliveries and payments arrive once per status change (scheduled, then delivered;
    open, then paid), so the same id shows up several times with a newer `updated_at`.
    """
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def parse_timestamp(col: Column) -> Column:
    """ISO timestamps, plus the 'dd/MM/yyyy HH:mm' format some source systems send."""
    return F.coalesce(F.try_to_timestamp(col), F.try_to_timestamp(col, F.lit("dd/MM/yyyy HH:mm")))


def parse_amount(col: Column) -> Column:
    """'1710.90' and the Brazilian-formatted '1710,90' both become 1710.90."""
    return F.regexp_replace(col, ",", ".").try_cast("decimal(12,2)")


def silver_products(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "product_id",
        "sku",
        "name",
        "category",
        "supplier_id",
        F.col("list_price").try_cast("decimal(12,2)").alias("list_price"),
        F.col("pack_size").try_cast("int").alias("pack_size"),
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            invalid_list_price=F.col("list_price").isNull() | (F.col("list_price") <= 0),
            invalid_pack_size=F.col("pack_size").isNull() | (F.col("pack_size") <= 0),
        ),
    )


def silver_suppliers(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select("supplier_id", "name", "supplier_type", *AUDIT_COLUMNS)
    return df.withColumn(
        "_dq_issues",
        dq_issues(unknown_supplier_type=~F.col("supplier_type").isin("own", "partner")),
    )


def silver_promotions(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "promotion_id",
        "product_id",
        F.col("discount_pct").try_cast("decimal(5,2)").alias("discount_pct"),
        F.try_to_date(F.col("start_date")).alias("start_date"),
        F.try_to_date(F.col("end_date")).alias("end_date"),
        "funded_by",
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            invalid_discount=~F.col("discount_pct").between(0, 100),
            end_before_start=F.col("end_date") < F.col("start_date"),
        ),
    )


def silver_distribution_centers(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "distribution_center_id",
        "city",
        normalize_state(F.col("state")).alias("state"),
        *AUDIT_COLUMNS,
    )
    return df.withColumn("_dq_issues", dq_issues(unknown_state=F.col("state").isNull()))


def silver_payments(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "payment_id",
        "order_id",
        "retailer_id",
        F.col("amount").alias("amount_raw"),
        parse_amount(F.col("amount")).alias("amount"),
        "method",
        F.col("terms_days").try_cast("int").alias("terms_days"),
        F.try_to_date(F.col("due_date")).alias("due_date"),
        "status",
        parse_timestamp(F.col("paid_at")).alias("paid_at"),
        parse_timestamp(F.col("updated_at")).alias("updated_at"),
        *AUDIT_COLUMNS,
    )
    df = latest_version(df, "payment_id")
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            invalid_amount=F.col("amount").isNull() | (F.col("amount") <= 0),
            paid_without_paid_at=(F.col("status") == "paid") & F.col("paid_at").isNull(),
        ),
    )


def silver_deliveries(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "delivery_id",
        "order_id",
        "shipped_by",
        "supplier_id",
        "distribution_center_id",
        F.try_to_date(F.col("scheduled_date")).alias("scheduled_date"),
        parse_timestamp(F.col("window_start")).alias("window_start"),
        parse_timestamp(F.col("window_end")).alias("window_end"),
        "status",
        F.col("delivered_at").alias("delivered_at_raw"),
        parse_timestamp(F.col("delivered_at")).alias("delivered_at"),
        parse_timestamp(F.col("updated_at")).alias("updated_at"),
        *AUDIT_COLUMNS,
    )
    df = latest_version(df, "delivery_id")
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            delivered_without_delivered_at=(F.col("status") == "delivered")
            & F.col("delivered_at").isNull(),
        ),
    )


def silver_inventory_snapshots(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        F.try_to_date(F.col("snapshot_date")).alias("snapshot_date"),
        "product_id",
        "distribution_center_id",
        "stock_source",
        F.col("quantity_on_hand").try_cast("int").alias("quantity_on_hand"),
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(negative_quantity_on_hand=F.col("quantity_on_hand") < 0),
    )


def silver_fulfillment_events(bronze: DataFrame) -> DataFrame:
    df = dedupe(bronze).select(
        "event_id",
        "order_id",
        "order_item_id",
        "product_id",
        "distribution_center_id",
        "stock_source",
        F.col("requested_quantity").try_cast("int").alias("requested_quantity"),
        F.col("fulfilled_quantity").try_cast("int").alias("fulfilled_quantity"),
        "reason",
        parse_timestamp(F.col("event_ts")).alias("event_ts"),
        *AUDIT_COLUMNS,
    )
    return df.withColumn(
        "_dq_issues",
        dq_issues(
            fulfilled_above_requested=F.col("fulfilled_quantity") > F.col("requested_quantity"),
        ),
    )


TABLES = {
    ("erp", "orders"): silver_orders,
    ("erp", "order_items"): silver_order_items,
    ("erp", "retailers"): silver_retailers,
    ("erp", "products"): silver_products,
    ("erp", "suppliers"): silver_suppliers,
    ("erp", "promotions"): silver_promotions,
    ("erp", "distribution_centers"): silver_distribution_centers,
    ("finance", "payments"): silver_payments,
    ("logistics", "deliveries"): silver_deliveries,
    ("warehouse", "inventory_snapshots"): silver_inventory_snapshots,
    ("warehouse", "fulfillment_events"): silver_fulfillment_events,
}


def silver(spark, system, table, transform):
    bronze_df = spark.read.format("delta").load(layer_path("bronze", system, table))
    silver_path = layer_path("silver", system, table)
    (
        transform(bronze_df)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", True)
        .save(silver_path)
    )

    df = spark.read.format("delta").load(silver_path)
    total = df.count()
    with_issues = df.filter(F.size("_dq_issues") > 0).count()
    print(f"{system}/{table}: {total} rows, {with_issues} with data-quality issues")


def main():
    spark = get_spark("silver")
    for (system, table), transform in TABLES.items():
        silver(spark, system, table, transform)


if __name__ == "__main__":
    main()
