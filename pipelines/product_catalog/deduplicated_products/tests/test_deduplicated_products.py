"""Pruebas de conducta de silver.deduplicated_products frente a los contratos aprobados."""

import importlib
import sys
import tomllib
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
UNIT_MODULE = "pipelines.product_catalog.deduplicated_products.src.main"
SOURCE_COLUMNS = ("product_id", "name", "category", "price_usd", "updated_at")
LOCAL_CATALOG = "spark_catalog"
UTC_PATTERN = "yyyy-MM-dd'T'HH:mm:ss'Z'"
SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))[
    "scenarios"
]


def _unit_module():
    """Importa el punto de entrada de la unidad ETL."""
    return importlib.import_module(UNIT_MODULE)


def _transform():
    """Obtiene la transformación pura declarada por la tarea I08."""
    transform = getattr(_unit_module(), "transform", None)
    assert callable(transform), "src.main debe exponer transform(raw_products) -> DataFrame."
    return transform


def _output_columns(package):
    """Devuelve las columnas declaradas de la única salida de la unidad."""
    return package["outputs"][0]["columns"]


def _raw_frame(spark, rows):
    """Construye un lote sintético de bronze.raw_products; una clave ausente es un nulo."""
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([StructField(column, StringType(), True) for column in SOURCE_COLUMNS])
    data = [tuple(row.get(column) for column in SOURCE_COLUMNS) for row in rows]
    return spark.createDataFrame(data, schema)


def _utc_text(value):
    """Normaliza una marca ISO 8601 del oráculo a texto UTC con sufijo Z."""
    return datetime.fromisoformat(value).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _expected_frame(spark, rows, package):
    """Construye el oráculo tipado según package.toml."""
    columns = _output_columns(package)
    ddl = ", ".join(f"{column['name']} {column['data_type']}" for column in columns)
    data = [
        (
            row["product_id"],
            row["name"],
            row["category"],
            Decimal(row["price_usd"]),
            datetime.fromisoformat(row["updated_at"]).astimezone(UTC),
        )
        for row in rows
    ]
    return spark.createDataFrame(data, ddl)


def _assert_output_contract(actual, package):
    """Comprueba columnas, tipos, no nulidad y unicidad de la clave primaria (T16)."""
    from pyspark.sql import DataFrame
    from pyspark.sql import functions as F  # noqa: N812

    assert isinstance(actual, DataFrame), "La transformación debe devolver un DataFrame."
    columns = _output_columns(package)
    assert actual.columns == [column["name"] for column in columns]
    assert [field.dataType.simpleString() for field in actual.schema.fields] == [
        column["data_type"].lower() for column in columns
    ]
    not_nullable = [column["name"] for column in columns if not column["nullable"]]
    nulls = actual.select(
        *[F.sum(F.col(name).isNull().cast("int")).alias(name) for name in not_nullable]
    ).first()
    assert all(not nulls[name] for name in not_nullable), "Hay nulos en columnas no nulas."
    key = package["outputs"][0]["primary_key"]
    assert actual.count() == actual.select(*key).distinct().count(), "Clave primaria repetida."


def _assert_matches_oracle(spark, actual, expected_rows, package):
    """Compara con EXCEPT ALL en ambos sentidos y con el texto UTC de cada fila."""
    from pyspark.sql import functions as F  # noqa: N812

    expected = _expected_frame(spark, expected_rows, package)
    names = [column["name"] for column in _output_columns(package)]
    surplus = actual.select(*names).exceptAll(expected).count()
    missing = expected.exceptAll(actual.select(*names)).count()
    assert (surplus, missing) == (0, 0), "EXCEPT ALL no coincide con el oráculo."
    rendered = actual.select(
        "product_id",
        "name",
        "category",
        F.col("price_usd").cast("string"),
        F.date_format("updated_at", UTC_PATTERN),
    ).collect()
    assert sorted(tuple(row) for row in rendered) == sorted(
        (
            row["product_id"],
            row["name"],
            row["category"],
            row["price_usd"],
            _utc_text(row["updated_at"]),
        )
        for row in expected_rows
    ), "Las filas publicadas no coinciden en valor, multiplicidad u orden temporal UTC."


@pytest.mark.parametrize("scenario", SCENARIOS, ids=[scenario["id"] for scenario in SCENARIOS])
def test_scenario(spark, package_contract, scenario):
    """Cada escenario aprobado produce exactamente su oráculo con cualquier orden de llegada."""
    transform = _transform()
    rows = scenario.get("input", [])
    for arrival in (rows, rows[::-1]):
        actual = transform(_raw_frame(spark, arrival))
        _assert_output_contract(actual, package_contract)
        _assert_matches_oracle(spark, actual, scenario.get("expected", []), package_contract)


def test_entrypoint_publishes_only_output_table(
    spark_provider, package_contract, scenarios_contract, monkeypatch
):
    """El punto de entrada solo crea o actualiza la salida declarada, de forma idempotente."""
    spark = spark_provider.session()
    nominal = next(
        item for item in scenarios_contract["scenarios"] if item["id"] == "nominal-reference-batch"
    )
    source = package_contract["sources"][0]["table"]
    output = package_contract["outputs"][0]["table"]
    assert output == scenarios_contract["target_table"]
    schemas = sorted({source.split(".")[0], output.split(".")[0]})
    try:
        for schema in schemas:
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {LOCAL_CATALOG}.{schema}")
        raw = _raw_frame(spark, nominal["input"])
        raw.write.format("delta").mode("overwrite").saveAsTable(f"{LOCAL_CATALOG}.{source}")
        source_versions = spark.sql(f"DESCRIBE HISTORY {LOCAL_CATALOG}.{source}").count()
        module = _unit_module()
        for _ in range(2):
            monkeypatch.setattr(sys, "argv", ["main.py", "--catalog", LOCAL_CATALOG])
            module.main()
            spark = spark_provider.session()
            published = spark.table(f"{LOCAL_CATALOG}.{output}")
            _assert_output_contract(published, package_contract)
            _assert_matches_oracle(spark, published, nominal["expected"], package_contract)
        detail = spark.sql(f"DESCRIBE DETAIL {LOCAL_CATALOG}.{output}").first()
        assert detail["format"] == "delta", "La salida debe publicarse en formato Delta."
        tables = {
            f"{database.name}.{table.name}"
            for database in spark.catalog.listDatabases()
            for table in spark.catalog.listTables(database.name)
            if not table.isTemporary
        }
        assert tables == {source, output}, "La ejecución creó tablas no declaradas."
        assert spark.sql(f"DESCRIBE HISTORY {LOCAL_CATALOG}.{source}").count() == source_versions
        stored = spark.table(f"{LOCAL_CATALOG}.{source}")
        assert stored.exceptAll(raw).count() == 0 and raw.exceptAll(stored).count() == 0
    finally:
        spark = spark_provider.session()
        for schema in schemas:
            spark.sql(f"DROP DATABASE IF EXISTS {LOCAL_CATALOG}.{schema} CASCADE")
