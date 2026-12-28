"""Ingesta de pedidos CSV del volumen landing.orders_files hacia bronze.orders."""

import argparse
import os

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as sf

# >>> factory:names
# Generado desde package.toml. No editar: se compara byte a byte.
SOURCES = {"orders_csv": "landing.orders_files"}
OUTPUTS = ("bronze.orders",)
CSV_COLUMNS = {
    "orders_csv": (
        "order_id",
        "customer_id",
        "order_date",
        "order_status",
        "net_amount_usd",
        "updated_at",
    ),
}
CSV_DELIMITER = {"orders_csv": ","}
CSV_NULL_VALUE = {"orders_csv": ""}
CSV_TIMESTAMP_FORMAT = {"orders_csv": "yyyy-MM-dd'T'HH:mm:ssXXX"}


def parse_arguments():
    """Lee el catálogo y, en las pruebas, el expediente o la carpeta de archivos."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--dossier-schema", default="none")
    parser.add_argument("--volume-root")
    return parser.parse_args()


def _physical(arguments, prefix, name):
    if arguments.dossier_schema == "none":
        return f"{arguments.catalog}.{name}"
    flat = name.replace(".", "__")
    return f"{arguments.catalog}.{arguments.dossier_schema}.{prefix}__{flat}"


def source_table(arguments, source_id):
    """Nombre físico de un origen de tipo tabla."""
    return _physical(arguments, "in", SOURCES[source_id])


def output_table(arguments, name):
    """Nombre físico de una salida, para escribirla o leerla desde otra tarea."""
    if name not in OUTPUTS:
        raise ValueError("Salida no declarada en el contrato.")
    return _physical(arguments, "out", name)


def load_files(spark, arguments, source_id):
    """Añade los archivos nuevos a la tabla técnica de texto y devuelve su nombre."""
    staging = output_table(arguments, OUTPUTS[0]) + "__staging"
    fields = ", ".join(f"`{column}` STRING" for column in CSV_COLUMNS[source_id])
    create = "CREATE OR REPLACE TABLE" if arguments.volume_root else "CREATE TABLE IF NOT EXISTS"
    spark.sql(f"{create} {staging} ({fields}) USING DELTA")
    if arguments.volume_root:
        folder = f"{arguments.volume_root}/{source_id}"
    elif arguments.dossier_schema == "none":
        folder = f"/Volumes/{arguments.catalog}/{SOURCES[source_id].replace('.', '/')}"
    else:
        folder = f"/Volumes/{arguments.catalog}/{arguments.dossier_schema}/in__files/{source_id}"
    if not os.path.isdir(folder) or not any(name.endswith(".csv") for name in os.listdir(folder)):
        return staging
    if arguments.volume_root:
        rows = spark.read.csv(
            folder,
            header=True,
            inferSchema=False,
            sep=CSV_DELIMITER[source_id],
            quote='"',
            escape='"',
            nullValue=CSV_NULL_VALUE[source_id],
            encoding="UTF-8",
            pathGlobFilter="*.csv",
        )
        rows.select(*CSV_COLUMNS[source_id]).write.format("delta").mode("append").saveAsTable(
            staging
        )
        return staging
    selected = ", ".join(f"`{column}`" for column in CSV_COLUMNS[source_id])
    spark.sql(
        f"COPY INTO {staging} FROM (SELECT {selected} FROM '{folder}') "  # noqa: S608
        "FILEFORMAT = CSV PATTERN = '*.csv' "
        "FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', "
        f"'delimiter' = '{CSV_DELIMITER[source_id]}', "
        """'quote' = '"', 'escape' = '"', 'encoding' = 'UTF-8', """
        f"'nullValue' = '{CSV_NULL_VALUE[source_id]}') "
        "COPY_OPTIONS ('mergeSchema' = 'false')"
    )
    return staging


# <<< factory:names


SOURCE_ID = "orders_csv"
OUTPUT_NAME = "bronze.orders"
KEY_COLUMN = "order_id"
DEFAULT_STATUS = "UNKNOWN"
OUTPUT_COLUMNS = (
    "order_id",
    "customer_id",
    "order_date",
    "order_status",
    "net_amount_usd",
    "updated_at",
)
OUTPUT_DDL_COLUMNS = (
    "`order_id` STRING NOT NULL, "
    "`customer_id` STRING NOT NULL, "
    "`order_date` DATE NOT NULL, "
    "`order_status` STRING NOT NULL, "
    "`net_amount_usd` DECIMAL(12,2) NOT NULL, "
    "`updated_at` TIMESTAMP NOT NULL"
)
# Texto que DECIMAL(12,2) representa sin redondear: hasta dos decimales; el desborde lo
# detecta `try_cast`.
AMOUNT_PATTERN = r"^[+-]?[0-9]+(\.[0-9]{1,2})?$"
# Fecha completa: evita que `try_cast` complete textos parciales como `2026-12`.
DATE_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"


def _clean_key(column):
    """Quita los espacios laterales y pasa la clave a mayúsculas (TR-01)."""
    return sf.upper(sf.trim(sf.col(column)))


def typed_orders(raw):
    """Normaliza, convierte y descarta las filas inválidas de la tabla técnica de texto."""
    amount_text = sf.trim(sf.col("net_amount_usd"))
    date_text = sf.trim(sf.col("order_date"))
    status_text = sf.col("order_status")
    typed = raw.select(
        _clean_key("order_id").alias("order_id"),
        _clean_key("customer_id").alias("customer_id"),
        sf.when(date_text.rlike(DATE_PATTERN), date_text.try_cast("DATE")).alias("order_date"),
        sf.when(status_text.isNull() | (sf.trim(status_text) == ""), sf.lit(DEFAULT_STATUS))
        .otherwise(status_text)
        .alias("order_status"),
        sf.when(amount_text.rlike(AMOUNT_PATTERN), amount_text.try_cast("DECIMAL(12,2)")).alias(
            "net_amount_usd"
        ),
        sf.try_to_timestamp("updated_at", sf.lit(CSV_TIMESTAMP_FORMAT[SOURCE_ID])).alias(
            "updated_at"
        ),
    )
    return typed.where(
        sf.col("order_id").isNotNull()
        & (sf.col("order_id") != "")
        & sf.col("customer_id").isNotNull()
        & (sf.col("customer_id") != "")
        & sf.col("order_date").isNotNull()
        & sf.col("net_amount_usd").isNotNull()
        & sf.col("updated_at").isNotNull()
    )


def latest_orders(orders):
    """Conserva una fila por order_id: la más reciente y, si empatan, la de mayor importe."""
    ranking = Window.partitionBy(KEY_COLUMN).orderBy(
        sf.col("updated_at").desc(),
        sf.col("net_amount_usd").desc(),
        sf.col("order_status").asc(),
        sf.col("customer_id").asc(),
        sf.col("order_date").desc(),
    )
    return (
        orders.withColumn("_rank", sf.row_number().over(ranking))
        .where(sf.col("_rank") == 1)
        .select(*OUTPUT_COLUMNS)
    )


def merge_orders(spark, target, orders):
    """Crea la salida si falta y fusiona las filas por order_id."""
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({OUTPUT_DDL_COLUMNS}) USING DELTA")
    (
        DeltaTable.forName(spark, target)
        .alias("target")
        .merge(orders.alias("source"), f"target.{KEY_COLUMN} = source.{KEY_COLUMN}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    """Ejecuta la tarea ingest_orders declarada en el contrato."""
    spark = SparkSession.builder.getOrCreate()
    arguments = parse_arguments()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    staging = load_files(spark, arguments, SOURCE_ID)
    orders = latest_orders(typed_orders(spark.table(staging)))
    merge_orders(spark, output_table(arguments, OUTPUT_NAME), orders)


if __name__ == "__main__":
    main()
