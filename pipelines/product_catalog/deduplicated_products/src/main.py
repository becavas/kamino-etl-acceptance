"""Limpia, valida y deduplica bronze.raw_products hacia silver.deduplicated_products.

Orden ratificado: limpiar (TR-01), validar (QR-01, QR-02) y deduplicar (TR-02, TR-03).
Script autosuficiente para `spark_python_task`: solo usa la biblioteca estándar y `pyspark`.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import DecimalType, StringType, TimestampType

SOURCE_TABLE = "bronze.raw_products"
OUTPUT_TABLE = "silver.deduplicated_products"
TIMEZONE = "UTC"
OUTPUT_COLUMNS = (
    ("product_id", StringType()),
    ("name", StringType()),
    ("category", StringType()),
    ("price_usd", DecimalType(10, 2)),
    ("updated_at", TimestampType()),
)


def qualified_name(catalog: str, table: str) -> str:
    """Devuelve el nombre de tres niveles con cada parte entre comillas invertidas."""
    parts = [catalog, *table.split(".")]
    return ".".join("`" + part.replace("`", "``") + "`" for part in parts)


def _clean_text(column: str):
    """Aplica trim y colapsa los espacios internos consecutivos a uno solo."""
    return F.regexp_replace(F.trim(F.col(column).cast(StringType())), " {2,}", " ")


def clean(raw: DataFrame) -> DataFrame:
    """TR-01: normaliza textos, `product_id` en mayúsculas y tipa precio e instante UTC."""
    return raw.select(
        F.upper(_clean_text("product_id")).alias("product_id"),
        _clean_text("name").alias("name"),
        _clean_text("category").alias("category"),
        F.col("price_usd").cast(DecimalType(10, 2)).alias("price_usd"),
        F.col("updated_at").cast(TimestampType()).alias("updated_at"),
    )


def validate(cleaned: DataFrame) -> DataFrame:
    """QR-01 y QR-02: excluye `product_id` nulo o vacío y `price_usd` nulo o no positivo."""
    return cleaned.filter(
        F.col("product_id").isNotNull()
        & (F.length("product_id") > 0)
        & F.col("price_usd").isNotNull()
        & (F.col("price_usd") > F.lit(0))
    )


def deduplicate(valid: DataFrame) -> DataFrame:
    """TR-02 y TR-03: una fila por `product_id` según `updated_at`, `price_usd` y `name`."""
    ranking = Window.partitionBy("product_id").orderBy(
        F.col("updated_at").desc_nulls_last(),
        F.col("price_usd").desc_nulls_last(),
        F.col("name").asc_nulls_last(),
    )
    return (
        valid.withColumn("_rank", F.row_number().over(ranking))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def transform(raw: DataFrame) -> DataFrame:
    """Encadena limpiar, validar y deduplicar y fija columnas y tipos declarados."""
    result = deduplicate(validate(clean(raw)))
    return result.select(*(F.col(name).cast(dtype).alias(name) for name, dtype in OUTPUT_COLUMNS))


def run(spark: SparkSession, catalog: str) -> None:
    """Lee la fuente del catálogo indicado y sobrescribe la tabla silver declarada."""
    spark.conf.set("spark.sql.session.timeZone", TIMEZONE)
    raw = spark.table(qualified_name(catalog, SOURCE_TABLE))
    (
        transform(raw)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(qualified_name(catalog, OUTPUT_TABLE))
    )


def main() -> None:
    """Recibe el catálogo físico de ejecución y publica silver.deduplicated_products."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, help="Catálogo físico de ejecución.")
    args = parser.parse_args()
    run(SparkSession.builder.getOrCreate(), args.catalog)


if __name__ == "__main__":
    main()
