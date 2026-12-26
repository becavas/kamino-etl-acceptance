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
    enriched.select(*(column for column, _ in OUTPUT_COLUMNS)).limit(0).write.insertInto(target)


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
