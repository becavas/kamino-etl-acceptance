"""Comprueba la calidad de silver.enriched_orders sin escribir nada (QR-01)."""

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
KEY = "order_id"


def count_violations(published):
    """Cuenta los order_id repetidos y las filas con algún valor nulo (QR-01)."""
    from pyspark.sql import functions as sf

    duplicated = (
        published.groupBy(KEY).count().where(sf.col(KEY).isNull() | (sf.col("count") > 1)).count()
    )
    any_null = sf.lit(False)
    for column in published.columns:
        any_null = any_null | sf.col(column).isNull()
    with_nulls = published.where(any_null).count()
    return duplicated, with_nulls


def main():
    """Comprueba silver.enriched_orders sin escribir nada y falla si incumple QR-01."""
    from pyspark.sql import SparkSession

    arguments = parse_arguments()
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    published = spark.table(output_table(arguments, TARGET))
    duplicated, with_nulls = count_violations(published)
    if duplicated or with_nulls:
        raise RuntimeError(
            f"QR-01 incumplida en {TARGET}: {duplicated} order_id repetidos o nulos y "
            f"{with_nulls} filas con valores nulos."
        )


if __name__ == "__main__":
    main()
