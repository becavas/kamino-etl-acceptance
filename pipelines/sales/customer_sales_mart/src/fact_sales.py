"""Tarea build_fact_sales: publica gold.fact_sales con la dimensión de la corrida."""

import argparse

# >>> factory:names
# Generado desde package.toml. No editar: se compara byte a byte.
SOURCES = {"bronze_customers": "bronze.customers", "enriched_orders": "silver.enriched_orders"}
OUTPUTS = ("gold.dim_customer", "gold.fact_sales")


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


DIMENSION = "gold.dim_customer"
TARGET = "gold.fact_sales"
OUTPUT_COLUMNS = (
    ("order_id", "STRING"),
    ("customer_id", "STRING"),
    ("customer_segment", "STRING"),
    ("country_code", "STRING"),
    ("order_date", "DATE"),
    ("net_amount_usd", "DECIMAL(12,2)"),
    ("updated_at", "TIMESTAMP"),
)
COMPLETED_STATUS = "COMPLETED"


def build_fact(orders, dimension):
    """Cruza los pedidos completados de importe positivo con la dimensión (TR-04)."""
    from pyspark.sql import functions as sf

    completed = orders.where(
        (sf.col("order_status") == COMPLETED_STATUS) & (sf.col("net_amount_usd") > 0)
    ).select("order_id", "customer_id", "order_date", "net_amount_usd", "updated_at")
    customers = dimension.select("customer_id", "customer_segment", "country_code")
    joined = completed.join(customers, on="customer_id", how="inner")
    return joined.select(
        sf.col("order_id").cast("STRING").alias("order_id"),
        sf.col("customer_id").cast("STRING").alias("customer_id"),
        sf.col("customer_segment").cast("STRING").alias("customer_segment"),
        sf.col("country_code").cast("STRING").alias("country_code"),
        sf.col("order_date").cast("DATE").alias("order_date"),
        sf.col("net_amount_usd").cast("DECIMAL(12,2)").alias("net_amount_usd"),
        sf.col("updated_at").cast("TIMESTAMP").alias("updated_at"),
    )


def publish(spark, frame, target):
    """Reescribe la salida entera con tipos y nulabilidad explícitos (TR-06)."""
    fields = ", ".join(f"`{column}` {data_type} NOT NULL" for column, data_type in OUTPUT_COLUMNS)
    spark.sql(f"CREATE OR REPLACE TABLE {target} ({fields}) USING DELTA")
    frame.select(*(column for column, _ in OUTPUT_COLUMNS)).write.insertInto(target)


def main():
    """Publica gold.fact_sales leyendo la dimensión producida por la tarea anterior (TR-05)."""
    from pyspark.sql import SparkSession

    arguments = parse_arguments()
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    orders = spark.table(source_table(arguments, "enriched_orders"))
    dimension = spark.table(output_table(arguments, DIMENSION))
    publish(spark, build_fact(orders, dimension), output_table(arguments, TARGET))


if __name__ == "__main__":
    main()
