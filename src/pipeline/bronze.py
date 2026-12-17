"""Bronze layer: loads Raw files into Delta tables as delivered, with no cleaning."""

from pyspark.sql import functions as F

from pipeline.settings import layer_path
from pipeline.spark import get_spark

TABLES = [
    ("erp", "distribution_centers", "csv"),
    ("erp", "order_items", "csv"),
    ("erp", "orders", "csv"),
    ("erp", "products", "csv"),
    ("erp", "promotions", "csv"),
    ("erp", "retailers", "csv"),
    ("erp", "suppliers", "csv"),
    ("finance", "payments", "json"),
    ("logistics", "deliveries", "json"),
    ("warehouse", "fulfillment_events", "json"),
    ("warehouse", "inventory_snapshots", "json"),
]


def bronze(spark, system, table, file_format):
    """Load one Raw table into Bronze as delivered, adding the source file and load time."""
    raw_path = layer_path("raw", system, table)

    if file_format == "csv":
        df = spark.read.option("header", True).csv(raw_path)
    elif file_format == "json":
        df = spark.read.option("primitivesAsString", True).json(raw_path)
    else:
        raise ValueError(f"unknown file format: {file_format}")

    df = df.withColumn("_source_file", F.input_file_name())
    df = df.withColumn("_ingested_at", F.current_timestamp())

    bronze_path = layer_path("bronze", system, table)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).save(bronze_path)

    total = spark.read.format("delta").load(bronze_path).count()
    print(f"{system}/{table}: {total} rows written")


def main():
    spark = get_spark("bronze")
    for system, table, file_format in TABLES:
        bronze(spark, system, table, file_format)


if __name__ == "__main__":
    main()
