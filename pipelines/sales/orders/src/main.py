"""Ingesta incremental de pedidos CSV de landing.orders_files hacia bronze.orders."""

import argparse
import os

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
TARGET = "bronze.orders"
UNKNOWN_STATUS = "UNKNOWN"
OUTPUT_COLUMNS = (
    ("order_id", "STRING"),
    ("customer_id", "STRING"),
    ("order_date", "DATE"),
    ("order_status", "STRING"),
    ("net_amount_usd", "DECIMAL(12,2)"),
    ("updated_at", "TIMESTAMP"),
)
# Notación decimal simple con dos decimales como máximo; try_cast decide además el rango.
AMOUNT_PATTERN = r"^[+-]?([0-9]+(\.[0-9]{0,2})?|\.[0-9]{1,2})$"
# Fecha de calendario completa; try_cast rechaza meses o días imposibles.
DATE_PATTERN = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"


def _blank_to_null(column):
    """Devuelve la columna sin espacios laterales, o NULL si queda vacía."""
    from pyspark.sql import functions as sf

    trimmed = sf.trim(sf.col(column))
    return sf.when(trimmed != "", trimmed)


def clean_orders(raw):
    """Normaliza claves y estado, convierte tipos y excluye las filas rechazadas (QR-01 a QR-04)."""
    from pyspark.sql import functions as sf

    amount_text = _blank_to_null("net_amount_usd")
    date_text = _blank_to_null("order_date")
    timestamp_text = _blank_to_null("updated_at")
    status_text = _blank_to_null("order_status")
    typed = raw.select(
        sf.upper(_blank_to_null("order_id")).alias("order_id"),
        sf.upper(_blank_to_null("customer_id")).alias("customer_id"),
        sf.when(date_text.rlike(DATE_PATTERN), date_text.try_cast("DATE")).alias("order_date"),
        sf.when(status_text.isNotNull(), sf.col("order_status"))
        .otherwise(sf.lit(UNKNOWN_STATUS))
        .alias("order_status"),
        sf.when(amount_text.rlike(AMOUNT_PATTERN), amount_text.try_cast("DECIMAL(12,2)")).alias(
            "net_amount_usd"
        ),
        sf.try_to_timestamp(timestamp_text, sf.lit(CSV_TIMESTAMP_FORMAT[SOURCE_ID])).alias(
            "updated_at"
        ),
    )
    valid = sf.lit(True)
    for column, _ in OUTPUT_COLUMNS:
        valid = valid & sf.col(column).isNotNull()
    return typed.where(valid)


def latest_per_order(orders):
    """Conserva una fila por order_id: updated_at más reciente y, si empatan, importe mayor."""
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    ranking = Window.partitionBy("order_id").orderBy(
        sf.col("updated_at").desc(),
        sf.col("net_amount_usd").desc(),
        # Desempate técnico solo para que la elección sea estable entre ejecuciones.
        sf.col("customer_id").desc(),
        sf.col("order_date").desc(),
        sf.col("order_status").desc(),
    )
    return (
        orders.withColumn("_rank", sf.row_number().over(ranking))
        .where(sf.col("_rank") == 1)
        .select(*(sf.col(column).cast(data_type) for column, data_type in OUTPUT_COLUMNS))
    )


def publish(spark, orders, target):
    """Crea la salida si falta y fusiona por order_id las filas nuevas y actualizadas."""
    fields = ", ".join(f"`{column}` {data_type} NOT NULL" for column, data_type in OUTPUT_COLUMNS)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {target} ({fields}) USING DELTA")
    view = "orders_merge_source"
    orders.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"MERGE INTO {target} AS target USING {view} AS source "
            "ON target.order_id = source.order_id "
            "WHEN MATCHED THEN UPDATE SET * "
            "WHEN NOT MATCHED THEN INSERT *"
        )
    finally:
        spark.catalog.dropTempView(view)


def main():
    """Carga los archivos nuevos y publica bronze.orders con una fila por pedido en UTC."""
    from pyspark.sql import SparkSession

    arguments = parse_arguments()
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    staging = load_files(spark, arguments, SOURCE_ID)
    orders = latest_per_order(clean_orders(spark.table(staging)))
    publish(spark, orders, output_table(arguments, TARGET))


if __name__ == "__main__":
    main()
