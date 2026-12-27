"""Transforma bronze.orders y bronze.customers en silver.enriched_orders."""

import argparse

# >>> factory:names
# Generado desde package.toml. No editar: se compara byte a byte.
SOURCES = {"orders": "bronze.orders", "customers": "bronze.customers"}
OUTPUTS = ("silver.enriched_orders",)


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


# <<< factory:names


# >>> factory:publication
# Generado desde package.toml. No editar: se compara byte a byte.
OUTPUT_SCHEMAS = {
    "silver.enriched_orders": (
        ("order_id", "STRING", False),
        ("customer_id", "STRING", False),
        ("order_date", "DATE", False),
        ("order_status", "STRING", False),
        ("net_amount_usd", "DECIMAL(12,2)", False),
        ("is_known_customer", "BOOLEAN", False),
        ("updated_at", "TIMESTAMP", False),
        ("is_active_customer", "BOOLEAN", False),
    ),
}


def publish_output(spark, arguments, name, df):
    """Publica el resultado completo en la salida Delta asignada a esta tarea."""
    columns = OUTPUT_SCHEMAS[name]
    types = {column: data_type.lower() for column, data_type, _ in columns}
    target = output_table(arguments, name)
    if any(df.schema[column].dataType.simpleString() != kind for column, kind in types.items()):
        raise ValueError(f"El DataFrame debe tener los tipos del contrato para {name}.")
    ddl = ", ".join(
        f"`{column}` {kind}" + ("" if nullable else " NOT NULL")
        for column, kind, nullable in columns
    )

    if not spark.catalog.tableExists(target):
        spark.sql(f"CREATE TABLE {target} ({ddl}) USING DELTA")  # noqa: S608
        df.select(*types).write.insertInto(target)
        return

    detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
    if detail["format"] != "delta":
        raise ValueError(f"La salida {name} debe ser una tabla Delta.")
    if detail["partitionColumns"]:
        raise ValueError(f"La salida {name} tiene particiones: la fábrica no las admite.")
    current = spark.catalog.listColumns(target)
    current_schema = {(field.name, field.dataType, field.nullable) for field in current}
    expected_schema = {(column, types[column], nullable) for column, _, nullable in columns}
    if current_schema == expected_schema:
        df.select(*(field.name for field in current)).write.insertInto(target, overwrite=True)
        return

    previous = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()["version"]
    print(f"LG-01 {name}: versión anterior a la migración: {previous}.", flush=True)
    spark.sql(f"CREATE OR REPLACE TABLE {target} ({ddl}) USING DELTA")  # noqa: S608
    print(f"LG-01 {name}: se abrió la ventana vacía de migración.", flush=True)
    try:
        df.select(*types).write.insertInto(target)
    except Exception:
        latest = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()["version"]
        if latest == previous + 1:
            spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF {previous}")
            print(f"LG-01 {name}: se restauraron los datos y el esquema anteriores.", flush=True)
        raise
    print(f"LG-01 {name}: finalizó la ventana vacía de migración.", flush=True)


# <<< factory:publication


TARGET = "silver.enriched_orders"
ORDER_COLUMNS = (
    ("order_id", "STRING"),
    ("customer_id", "STRING"),
    ("order_date", "DATE"),
    ("order_status", "STRING"),
    ("net_amount_usd", "DECIMAL(12,2)"),
)
OUTPUT_COLUMNS = (
    *ORDER_COLUMNS,
    ("is_known_customer", "BOOLEAN"),
    ("updated_at", "TIMESTAMP"),
)


def known_customer_ids(customers):
    """Devuelve los customer_id distintos tras quitar espacios y pasar a mayúsculas (TR-02)."""
    from pyspark.sql import functions as sf

    normalized = sf.upper(sf.trim(sf.col("customer_id")))
    return (
        customers.select(normalized.alias("known_customer_id"))
        .where(sf.col("known_customer_id").isNotNull() & (sf.col("known_customer_id") != ""))
        .distinct()
    )


def enrich_orders(orders, customers):
    """Copia cada pedido sin cambios y marca si su cliente es conocido (TR-01, TR-03)."""
    from pyspark.sql import functions as sf

    known = known_customer_ids(customers)
    joined = orders.join(known, orders["customer_id"] == known["known_customer_id"], how="left")
    return joined.select(
        *(sf.col(column).cast(data_type).alias(column) for column, data_type in ORDER_COLUMNS),
        sf.col("known_customer_id").isNotNull().cast("BOOLEAN").alias("is_known_customer"),
        sf.col("updated_at").cast("TIMESTAMP").alias("updated_at"),
    )


def publish(spark, enriched, target):
    """Reescribe la salida entera con tipos y nulabilidad explícitos (TR-05)."""
    fields = ", ".join(f"`{column}` {data_type} NOT NULL" for column, data_type in OUTPUT_COLUMNS)
    spark.sql(f"CREATE OR REPLACE TABLE {target} ({fields}) USING DELTA")
    enriched.select(*(column for column, _ in OUTPUT_COLUMNS)).write.insertInto(target)


def main():
    """Publica silver.enriched_orders con una fila por pedido y la marca de cliente conocido."""
    from pyspark.sql import SparkSession

    arguments = parse_arguments()
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    orders = spark.table(source_table(arguments, "orders"))
    customers = spark.table(source_table(arguments, "customers"))
    publish(spark, enrich_orders(orders, customers), output_table(arguments, TARGET))


if __name__ == "__main__":
    main()
