"""Limpia, valida y deduplica bronze.raw_products hacia silver.deduplicated_products.

Se ejecuta como `spark_python_task` con el argumento obligatorio `--catalog`. Solo depende de
la biblioteca estándar y de `pyspark`, sin APIs RDD ni persistencia en memoria, para ser
compatible con serverless (entorno 4).
"""

import argparse

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as sf

SOURCE_TABLE = ("bronze", "raw_products")
TARGET_TABLE = ("silver", "deduplicated_products")
SESSION_TIMEZONE = "UTC"

# Contrato de salida declarado en package.toml: (columna, tipo SQL), todas no nulas.
OUTPUT_COLUMNS = (
    ("product_id", "string"),
    ("name", "string"),
    ("category", "string"),
    ("price_usd", "decimal(10,2)"),
    ("updated_at", "timestamp"),
)
OUTPUT_NAMES = tuple(name for name, _ in OUTPUT_COLUMNS)


def parse_args(argv=None):
    """Interpreta los argumentos de línea de comandos del Job."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--catalog", required=True, help="Catálogo físico de ejecución.")
    arguments = parser.parse_args(argv)
    if not arguments.catalog.strip():
        parser.error("--catalog no puede estar vacío.")
    return arguments


def quote_identifier(identifier):
    """Delimita un identificador SQL con acentos graves escapando los internos."""
    return "`" + identifier.replace("`", "``") + "`"


def qualified_name(catalog, schema, table):
    """Construye el nombre de tres niveles delimitado de una tabla."""
    return ".".join(quote_identifier(part) for part in (catalog, schema, table))


def clean_text(column):
    """TR-01: aplica trim y colapsa los espacios internos consecutivos a uno solo."""
    return sf.regexp_replace(sf.trim(column.cast("string")), " {2,}", " ")


def transform(raw):
    """Normaliza (TR-01), rechaza (QR-01, QR-02) y deduplica (TR-02, TR-03) los productos."""
    missing = [name for name in OUTPUT_NAMES if name not in raw.columns]
    if missing:
        raise ValueError(f"Faltan columnas esperadas en la fuente: {', '.join(missing)}.")

    cleaned = raw.select(
        sf.upper(clean_text(sf.col("product_id"))).alias("product_id"),
        clean_text(sf.col("name")).alias("name"),
        clean_text(sf.col("category")).alias("category"),
        sf.col("price_usd").cast("decimal(10,2)").alias("price_usd"),
        # Las marcas sin zona explícita se interpretan en la zona de sesión, fijada en UTC.
        sf.col("updated_at").cast("timestamp").alias("updated_at"),
    )

    valid = cleaned.where(
        sf.col("product_id").isNotNull()
        & (sf.col("product_id") != "")
        & sf.col("price_usd").isNotNull()
        & (sf.col("price_usd") > 0)
    )

    ordering: list[Column] = [
        sf.col("updated_at").desc_nulls_last(),
        sf.col("price_usd").desc_nulls_last(),
        sf.col("name").asc_nulls_last(),
        # Criterio técnico final: solo fija el resultado si las reglas TR-02 y TR-03 empatan.
        sf.col("category").asc_nulls_last(),
    ]
    latest = Window.partitionBy("product_id").orderBy(*ordering)
    return (
        valid.withColumn("_version_rank", sf.row_number().over(latest))
        .where(sf.col("_version_rank") == 1)
        .select(*OUTPUT_NAMES)
    )


def _output_ddl():
    """Devuelve la lista de columnas del contrato de salida en DDL, todas NOT NULL."""
    return ", ".join(f"{name} {data_type.upper()} NOT NULL" for name, data_type in OUTPUT_COLUMNS)


def _has_output_contract(spark, target):
    """Indica si la tabla existente tiene exactamente las columnas, tipos y nulabilidad."""
    observed = [
        (field.name, field.dataType.simpleString(), field.nullable)
        for field in spark.table(target).schema.fields
    ]
    return observed == [(name, data_type, False) for name, data_type in OUTPUT_COLUMNS]


def publish(spark, frame, target):
    """Sobrescribe la tabla Delta de salida respetando el contrato de columnas no nulas."""
    ddl = _output_ddl()
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({ddl}) USING DELTA")
    if not _has_output_contract(spark, target):
        spark.sql(f"CREATE OR REPLACE TABLE {target} ({ddl}) USING DELTA")
    frame.select(*OUTPUT_NAMES).writeTo(target).overwrite(sf.lit(True))


def run(spark, catalog):
    """Lee la fuente del catálogo indicado, transforma y publica la salida."""
    spark.conf.set("spark.sql.session.timeZone", SESSION_TIMEZONE)
    raw: DataFrame = spark.table(qualified_name(catalog, *SOURCE_TABLE))
    publish(spark, transform(raw), qualified_name(catalog, *TARGET_TABLE))


def main(argv=None):
    """Punto de entrada del Job: `main.py --catalog <catalogo>`."""
    arguments = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    run(spark, arguments.catalog.strip())


if __name__ == "__main__":
    main()
