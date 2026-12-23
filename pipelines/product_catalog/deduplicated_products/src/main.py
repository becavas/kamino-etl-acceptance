"""Publica silver.deduplicated_products limpio, validado y deduplicado desde bronze.raw_products.

Punto de entrada autosuficiente para ``spark_python_task`` (solo biblioteca estándar y
``pyspark``), compatible con Databricks serverless en el entorno 4.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F  # noqa: N812

SOURCE_TABLE = "bronze.raw_products"
OUTPUT_TABLE = "silver.deduplicated_products"
SESSION_TIMEZONE = "UTC"
OUTPUT_COLUMNS = (
    ("product_id", "STRING"),
    ("name", "STRING"),
    ("category", "STRING"),
    ("price_usd", "DECIMAL(10,2)"),
    ("updated_at", "TIMESTAMP"),
)
SOURCE_COLUMNS = tuple(name for name, _ in OUTPUT_COLUMNS)


def _clean_text(column):
    """Aplica trim y colapsa espacios internos consecutivos a uno solo (TR-01)."""
    return F.trim(F.regexp_replace(F.col(column).cast("string"), " +", " "))


def transform(raw_products: DataFrame) -> DataFrame:
    """Limpia, valida y deduplica bronze.raw_products según TR-01..TR-03, QR-01 y QR-02.

    La función es pura: no lee ni escribe tablas. ``updated_at`` se interpreta como
    TIMESTAMP en la zona horaria de sesión, que el punto de entrada fija en UTC.
    """
    typed = dict(OUTPUT_COLUMNS)
    cleaned = raw_products.select(
        F.upper(_clean_text("product_id")).alias("product_id"),
        _clean_text("name").alias("name"),
        _clean_text("category").alias("category"),
        F.col("price_usd").cast(typed["price_usd"]).alias("price_usd"),
        F.col("updated_at").cast(typed["updated_at"]).alias("updated_at"),
    )
    valid = cleaned.where(
        F.col("product_id").isNotNull()
        & (F.col("product_id") != "")
        & F.col("price_usd").isNotNull()
        & (F.col("price_usd") > 0)
    )
    latest_first = Window.partitionBy("product_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("price_usd").desc_nulls_last(),
        F.col("name").asc_nulls_last(),
    )
    deduplicated = (
        valid.withColumn("_rank", F.row_number().over(latest_first))
        .where(F.col("_rank") == 1)
        .drop("_rank")
    )
    return deduplicated.select(
        *[F.col(name).cast(data_type).alias(name) for name, data_type in OUTPUT_COLUMNS]
    )


def qualified_name(catalog: str, table: str) -> str:
    """Resuelve un nombre lógico de dos niveles dentro del catálogo físico indicado."""
    parts = [catalog, *table.split(".")]
    return ".".join("`" + part.replace("`", "``") + "`" for part in parts)


def run(spark: SparkSession, catalog: str) -> None:
    """Lee la fuente, transforma y sobrescribe la salida Delta de forma idempotente."""
    spark.conf.set("spark.sql.session.timeZone", SESSION_TIMEZONE)
    raw_products = spark.table(qualified_name(catalog, SOURCE_TABLE)).select(*SOURCE_COLUMNS)
    (
        transform(raw_products)
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(qualified_name(catalog, OUTPUT_TABLE))
    )


def main() -> None:
    """Recibe el catálogo físico de ejecución y publica silver.deduplicated_products."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, help="Catálogo físico de ejecución.")
    arguments = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    run(spark, arguments.catalog)


if __name__ == "__main__":
    main()
