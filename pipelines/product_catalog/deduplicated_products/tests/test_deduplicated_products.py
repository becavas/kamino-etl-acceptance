"""Escenarios aprobados de `data-scenarios.toml` para silver.deduplicated_products.

Cada escenario carga su lote sintético en `bronze.raw_products`, ejecuta la unidad por su
interfaz pública (`main --catalog`) y compara la salida con el oráculo mediante EXCEPT ALL
en ambos sentidos, además de verificar columnas, tipos, nulos, unicidad y UTC.
"""

import importlib
import sys
import tomllib
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import functions as F  # noqa: N812
from pyspark.sql.types import (
    DecimalType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

UNIT_DIR = Path(__file__).resolve().parents[1]
UNIT_MODULE = "pipelines.product_catalog.deduplicated_products.src.main"
RUN_CATALOG = "spark_catalog"


def _load_toml(name):
    return tomllib.loads((UNIT_DIR / name).read_text(encoding="utf-8"))


PACKAGE = _load_toml("package.toml")
CONTRACT = _load_toml("data-scenarios.toml")
SOURCE_TABLE = PACKAGE["sources"][0]["table"]
OUTPUT = next(item for item in PACKAGE["outputs"] if item["table"] == CONTRACT["target_table"])
OUTPUT_TABLE = OUTPUT["table"]
OUTPUT_COLUMNS = [column["name"] for column in OUTPUT["columns"]]
PRIMARY_KEY = OUTPUT["primary_key"]
SCENARIOS = {scenario["id"]: scenario for scenario in CONTRACT["scenarios"]}

# Columnas crudas ratificadas de bronze.raw_products; los valores sintéticos son cadenas.
SOURCE_COLUMNS = ["product_id", "name", "category", "price_usd", "updated_at"]
SPARK_TYPES = {
    "STRING": StringType(),
    "DECIMAL(10,2)": DecimalType(10, 2),
    "TIMESTAMP": TimestampType(),
}
UTC_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def _schema_name(table):
    return table.split(".")[0]


@pytest.fixture(autouse=True)
def isolated_tables(spark):
    """Garantiza que cada escenario parte de tablas vacías y no deja restos."""

    def drop():
        for table in (SOURCE_TABLE, OUTPUT_TABLE):
            spark.sql(f"DROP TABLE IF EXISTS {table}")

    for table in (SOURCE_TABLE, OUTPUT_TABLE):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {_schema_name(table)}")
    drop()
    yield
    drop()


def _load_source(spark, rows):
    """Escribe el lote sintético como tabla Delta; una columna ausente es un nulo."""
    schema = StructType([StructField(column, StringType(), True) for column in SOURCE_COLUMNS])
    data = [tuple(row.get(column) for column in SOURCE_COLUMNS) for row in rows]
    (
        spark.createDataFrame(data, schema)
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(SOURCE_TABLE)
    )


def _expected_frame(spark, rows):
    """Construye el oráculo con los tipos declarados en `package.toml`."""
    schema = StructType(
        [
            StructField(column["name"], SPARK_TYPES[column["data_type"]], column["nullable"])
            for column in OUTPUT["columns"]
        ]
    )
    converters = {
        "STRING": str,
        "DECIMAL(10,2)": Decimal,
        "TIMESTAMP": datetime.fromisoformat,
    }
    data = [
        tuple(converters[column["data_type"]](row[column["name"]]) for column in OUTPUT["columns"])
        for row in rows
    ]
    return spark.createDataFrame(data, schema)


def _run_unit(monkeypatch):
    """Ejecuta la unidad por su punto de entrada con el catálogo local de la sesión."""
    unit = importlib.import_module(UNIT_MODULE)
    monkeypatch.setattr(sys, "argv", ["main.py", "--catalog", RUN_CATALOG])
    unit.main()


@pytest.mark.parametrize("scenario_id", list(SCENARIOS))
def test_scenario_matches_oracle(spark, monkeypatch, scenario_id):
    """La salida coincide con el oráculo del escenario con EXCEPT ALL bidireccional."""
    scenario = SCENARIOS[scenario_id]
    _load_source(spark, scenario["input"])

    _run_unit(monkeypatch)

    assert spark.catalog.tableExists(OUTPUT_TABLE), f"No se publicó {OUTPUT_TABLE}."
    actual = spark.table(OUTPUT_TABLE)

    # Contrato de salida: exactamente las columnas declaradas, en orden y con sus tipos.
    assert actual.columns == OUTPUT_COLUMNS
    actual_types = {field.name: field.dataType for field in actual.schema.fields}
    for column in OUTPUT["columns"]:
        assert actual_types[column["name"]] == SPARK_TYPES[column["data_type"]], column["name"]

    # Columnas no nulas y clave única product_id.
    for column in OUTPUT["columns"]:
        if not column["nullable"]:
            nulls = actual.filter(F.col(column["name"]).isNull()).count()
            assert nulls == 0, f"{column['name']} contiene {nulls} nulos."
    total = actual.count()
    assert actual.select(*PRIMARY_KEY).distinct().count() == total, "Clave duplicada."

    # Multiplicidad y contenido: EXCEPT ALL en ambos sentidos con 0 sobrantes y 0 faltantes.
    expected = _expected_frame(spark, scenario["expected"])
    actual_rows = actual.select(*OUTPUT_COLUMNS)
    surplus = actual_rows.exceptAll(expected).count()
    missing = expected.exceptAll(actual_rows).count()
    assert (surplus, missing) == (0, 0), f"Sobrantes: {surplus}; faltantes: {missing}."
    assert total == len(scenario["expected"])

    # Instantes publicados en UTC, idénticos a los del oráculo.
    published = sorted(
        (row.product_id, row.updated_at_utc)
        for row in actual.select(
            "product_id", F.date_format("updated_at", UTC_FORMAT).alias("updated_at_utc")
        ).collect()
    )
    oracle = sorted((row["product_id"], row["updated_at"]) for row in scenario["expected"])
    assert published == oracle
