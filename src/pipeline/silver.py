"""Silver layer: cleans and types the Bronze tables.

Rules for this layer:
- remove duplicates (the same record delivered twice);
- cast every column to its proper type (date, number, boolean);
- standardize the state to its two-letter code;
- never drop a row for bad data: list the failed checks in `_dq_issues`,
  so Gold decides what to do with it and data quality can be measured.
"""

from itertools import chain

from pyspark.sql import Column, DataFrame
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


TABLES = {
    ("erp", "orders"): silver_orders,
    ("erp", "order_items"): silver_order_items,
    ("erp", "retailers"): silver_retailers,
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
