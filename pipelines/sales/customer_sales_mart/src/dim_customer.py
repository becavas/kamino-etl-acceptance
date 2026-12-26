"""Tarea build_dim_customer: publica gold.dim_customer desde bronze.customers."""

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


TARGET = "gold.dim_customer"
OUTPUT_COLUMNS = (
    ("customer_id", "STRING"),
    ("customer_name", "STRING"),
    ("customer_segment", "STRING"),
    ("country_code", "STRING"),
    ("is_active", "BOOLEAN"),
    ("updated_at", "TIMESTAMP"),
)
DEFAULT_SEGMENT = "STANDARD"
COUNTRY_CODE_PATTERN = "^[A-Z]{2}$"


def clean_customers(customers):
    """Limpia el texto y aplica los valores por defecto de cada cliente (TR-01, TR-02)."""
    from pyspark.sql import functions as sf

    segment = sf.upper(sf.trim(sf.col("customer_segment")))
    return customers.select(
        sf.upper(sf.trim(sf.col("customer_id"))).alias("customer_id"),
        sf.regexp_replace(sf.trim(sf.col("customer_name")), " {2,}", " ").alias("customer_name"),
        sf.when(segment.isNull() | (segment == ""), sf.lit(DEFAULT_SEGMENT))
        .otherwise(segment)
        .alias("customer_segment"),
        sf.upper(sf.trim(sf.col("country_code"))).alias("country_code"),
        sf.coalesce(sf.col("is_active").cast("BOOLEAN"), sf.lit(False)).alias("is_active"),
        sf.col("updated_at").cast("TIMESTAMP").alias("updated_at"),
    )


def accepted_customers(cleaned):
    """Descarta los clientes que incumplen QR-01 a QR-04 tras la limpieza."""
    from pyspark.sql import functions as sf

    valid = (
        sf.col("customer_id").isNotNull()
        & (sf.col("customer_id") != "")
        & sf.col("country_code").isNotNull()
        & sf.col("country_code").rlike(COUNTRY_CODE_PATTERN)
        & sf.col("customer_name").isNotNull()
        & (sf.col("customer_name") != "")
        & sf.col("updated_at").isNotNull()
    )
    return cleaned.where(valid)


def latest_customers(accepted):
    """Deja una fila por customer_id: updated_at más reciente y, en empate, nombre menor (TR-03)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as sf

    ranking = Window.partitionBy("customer_id").orderBy(
        sf.col("updated_at").desc(),
        sf.col("customer_name").asc(),
        sf.col("customer_segment").asc(),
        sf.col("country_code").asc(),
        sf.col("is_active").asc(),
    )
    return (
        accepted.withColumn("_rank", sf.row_number().over(ranking))
        .where(sf.col("_rank") == 1)
        .drop("_rank")
    )


def build_dimension(customers):
    """Construye gold.dim_customer a partir de bronze.customers."""
    return latest_customers(accepted_customers(clean_customers(customers)))


def publish(spark, frame, target):
    """Reescribe la salida entera con tipos y nulabilidad explícitos (TR-06)."""
    fields = ", ".join(f"`{column}` {data_type} NOT NULL" for column, data_type in OUTPUT_COLUMNS)
    spark.sql(f"CREATE OR REPLACE TABLE {target} ({fields}) USING DELTA")
    frame.select(*(column for column, _ in OUTPUT_COLUMNS)).write.insertInto(target)


def main():
    """Publica gold.dim_customer con una fila vigente por cliente válido (TR-05, paso 1)."""
    from pyspark.sql import SparkSession

    arguments = parse_arguments()
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    customers = spark.table(source_table(arguments, "bronze_customers"))
    publish(spark, build_dimension(customers), output_table(arguments, TARGET))


if __name__ == "__main__":
    main()
