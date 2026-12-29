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


# >>> factory:publication
# Generado desde package.toml. No editar: se compara byte a byte.
OUTPUT_SCHEMAS = {
    "bronze.orders": (
        ("order_id", "STRING", False),
        ("customer_id", "STRING", False),
        ("order_date", "DATE", False),
        ("order_status", "STRING", False),
        ("net_amount_usd", "DECIMAL(12,2)", False),
        ("updated_at", "TIMESTAMP", False),
        ("order_status_group", "STRING", False),
        ("is_high_value", "BOOLEAN", False),
    ),
}


def migrate_output(spark, arguments, name, backfill):
    """Crea la salida o completa una migración aditiva antes del MERGE."""
    columns = OUTPUT_SCHEMAS[name]
    target = output_table(arguments, name)
    expected = {column: (kind.lower(), nullable) for column, kind, nullable in columns}
    if not spark.catalog.tableExists(target):
        ddl = ", ".join(
            f"`{column}` {kind}" + ("" if nullable else " NOT NULL")
            for column, kind, nullable in columns
        )
        spark.sql(f"CREATE TABLE {target} ({ddl}) USING DELTA")  # noqa: S608
        return

    detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
    if detail["format"] != "delta":
        raise ValueError(f"La salida {name} debe ser una tabla Delta.")
    property_name = "factory.pendingBackfill"
    marker = detail["properties"].get(property_name, "")
    pending = set(marker.split(",")) if marker else set()
    current = {
        field.name: (field.dataType, field.nullable) for field in spark.catalog.listColumns(target)
    }
    incompatible = (current.keys() | pending) - expected.keys()
    for column in current.keys() & expected.keys():
        kind, nullable = current[column]
        resuming = column in pending and nullable and (kind, False) == expected[column]
        if current[column] != expected[column] and not resuming:
            incompatible.add(column)
    if incompatible:
        names = ", ".join(sorted(incompatible))
        raise ValueError(f"{name}: cambio de esquema no aditivo en {names}.")
    missing = expected.keys() - current.keys()
    remaining = pending | missing
    if not remaining:
        return
    if any(
        not isinstance(backfill.get(column), str) or not backfill[column].strip()
        for column in remaining
    ):
        raise ValueError(f"{name}: falta una expresión de relleno para una columna pendiente.")

    history = f"DESCRIBE HISTORY {target} LIMIT 1"
    previous = spark.sql(history).first()["version"]
    print(f"{name}: versión Delta anterior al intento de migración: {previous}.", flush=True)
    if remaining != pending:
        # Persiste la intención antes del DDL, incluso si el esquema final admite nulos.
        marker = ",".join(sorted(remaining))
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('{property_name}' = '{marker}')")
    if missing:
        additions = ", ".join(
            f"`{column}` {kind}" for column, kind, _ in columns if column in missing
        )
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({additions})")

    for column in expected:
        if column not in remaining:
            continue
        kind, nullable = expected[column]
        quoted = f"`{column}`"
        if current.get(column) == (kind, False):
            print(f"{name}.{column}: 0 filas rellenadas en este intento.", flush=True)
            continue
        nulls = f"{quoted} IS NULL"
        expression = f"CAST(({backfill[column]}) AS {kind})"
        predicate = f"{nulls} AND {expression} IS NOT NULL"
        rows = 0
        if spark.table(target).where(predicate).take(1):
            spark.sql(
                f"UPDATE {target} SET {quoted} = {expression} WHERE {predicate}"  # noqa: S608
            )
            metrics = spark.sql(history).first()["operationMetrics"] or {}
            rows = metrics.get("numUpdatedRows", "por confirmar")
        print(f"{name}.{column}: {rows} filas rellenadas en este intento.", flush=True)
        if not nullable:
            if spark.table(target).where(nulls).take(1):
                raise ValueError(f"{name}.{column}: quedan nulos después del relleno.")
            spark.sql(f"ALTER TABLE {target} ALTER COLUMN {quoted} SET NOT NULL")
    spark.sql(f"ALTER TABLE {target} UNSET TBLPROPERTIES ('{property_name}')")
    print(f"{name}: migración aditiva completada.", flush=True)


# <<< factory:publication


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
    "order_status_group",
    "is_high_value",
)
OUTPUT_DDL_COLUMNS = (
    "`order_id` STRING NOT NULL, "
    "`customer_id` STRING NOT NULL, "
    "`order_date` DATE NOT NULL, "
    "`order_status` STRING NOT NULL, "
    "`net_amount_usd` DECIMAL(12,2) NOT NULL, "
    "`updated_at` TIMESTAMP NOT NULL, "
    "`order_status_group` STRING NOT NULL, "
    "`is_high_value` BOOLEAN NOT NULL"
)
# TR-06: grupo del estado ya normalizado por TR-02. Expresión SQL determinista compartida por la
# proyección normal (`sf.expr`) y por el relleno de las filas publicadas (LG-05@1).
STATUS_GROUP_SQL = (
    "CASE "
    "WHEN order_status IN ('PENDING', 'CONFIRMED', 'UNKNOWN') THEN 'OPEN' "
    "WHEN order_status IN ('SHIPPED', 'DELIVERED') THEN 'CLOSED' "
    "WHEN order_status = 'CANCELLED' THEN 'CANCELLED' "
    "ELSE 'OTHER' "
    "END"
)
# TR-07: marca de importe alto sobre el DECIMAL(12,2) de la fila ganadora. Expresión SQL
# determinista compartida por la proyección normal y por el relleno de la migración (LG-05@1).
HIGH_VALUE_SQL = "COALESCE(net_amount_usd >= CAST(100.00 AS DECIMAL(12,2)), FALSE)"
# LG-05@1: el mapa conserva el relleno de order_status_group para destinos aún pendientes.
OUTPUT_BACKFILL = {
    "order_status_group": STATUS_GROUP_SQL,
    "is_high_value": HIGH_VALUE_SQL,
}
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
    """Conserva una fila por order_id (TR-04), clasifica su estado (TR-06) y su importe (TR-07)."""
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
        .withColumn("order_status_group", sf.expr(STATUS_GROUP_SQL))
        .withColumn("is_high_value", sf.expr(HIGH_VALUE_SQL))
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
    # LG-05@1: migra la salida entregada antes del MERGE, también sin archivos nuevos.
    migrate_output(spark, arguments, "bronze.orders", OUTPUT_BACKFILL)
    staging = load_files(spark, arguments, SOURCE_ID)
    orders = latest_orders(typed_orders(spark.table(staging)))
    merge_orders(spark, output_table(arguments, OUTPUT_NAME), orders)


if __name__ == "__main__":
    main()
