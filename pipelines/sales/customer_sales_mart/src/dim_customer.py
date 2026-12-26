"""Entrada de la unidad ETL pendiente de implementación."""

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


def main():
    """Ejecuta la tarea declarada en el contrato."""
    parse_arguments()
    raise NotImplementedError("La transformación está pendiente de implementación.")


if __name__ == "__main__":
    main()
