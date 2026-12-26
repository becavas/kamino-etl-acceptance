"""Entrada de la unidad ETL pendiente de implementación."""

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


def main():
    """Ejecuta la tarea declarada en el contrato."""
    parse_arguments()
    raise NotImplementedError("La transformación está pendiente de implementación.")


if __name__ == "__main__":
    main()
