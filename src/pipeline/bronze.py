"""Camada Bronze: copia os arquivos
do Raw para tabelas Delta, 
sem tratar nada."""

from pyspark.sql import functions as F

from pipeline.settings import layer_path
from pipeline.spark import get_spark


def main():
    """Pega os arquivos CSV 
    de pedidos da Raw e grava na Bronze,
    exatamente do mesmo jeito que vieram, 
    com o nome do arquivo de origem 
    e a hora da carga"""
    spark = get_spark("bronze")
    df = spark.read.option("header", True).csv(layer_path("raw", "erp", "orders"))
    df = df.withColumn("_source_file", F.input_file_name())
    df = df.withColumn("_ingested_at", F.current_timestamp())

    bronze_path = layer_path("bronze", "erp", "orders")

    df.write.format("delta").mode("overwrite").save(bronze_path)
    
    print("linhas gravadas:", spark.read.format("delta").load(bronze_path).count())


if __name__ == "__main__":
    main()