"""Pruebas conductuales de silver.deduplicated_products a partir de los contratos aprobados."""

import importlib
import sys
import tomllib
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
MODULE = "pipelines.product_catalog.deduplicated_products.src.main"
CATALOG = "spark_catalog"
SOURCE_TABLE = "bronze.raw_products"
TARGET_TABLE = "silver.deduplicated_products"
COLUMNS = ("product_id", "name", "category", "price_usd", "updated_at")

SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))
PACKAGE = tomllib.loads((UNIT_DIR / "package.toml").read_text(encoding="utf-8"))
RATIFIED_BATCH_ID = "nominal-ratified-batch-9-rows"


def _scenario(scenario_id):
    """Devuelve un escenario aprobado por su identificador."""
    return next(item for item in SCENARIOS["scenarios"] if item["id"] == scenario_id)


def _raw_schema():
    """Esquema crudo de bronze: texto ISO 8601 UTC y decimales como texto."""
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([StructField(column, StringType(), True) for column in COLUMNS])


def _rows(records):
    """Convierte filas TOML en tuplas; una columna ausente representa un nulo."""
    return [tuple(record.get(column) for column in COLUMNS) for record in records]


def _expected_frame(spark, records):
    """Construye el oráculo tipado con los tipos de salida declarados."""
    from pyspark.sql import functions as sf

    frame = spark.createDataFrame(_rows(records), _raw_schema())
    return frame.select(
        sf.col("product_id"),
        sf.col("name"),
        sf.col("category"),
        sf.col("price_usd").cast("decimal(10,2)").alias("price_usd"),
        sf.to_timestamp("updated_at", "yyyy-MM-dd'T'HH:mm:ssXXX").alias("updated_at"),
    )


def _epoch_seconds(text):
    """Segundos Unix de una marca ISO 8601 con zona UTC explícita."""
    moment = datetime.fromisoformat(text)
    assert moment.utcoffset() is not None and moment.utcoffset().total_seconds() == 0
    return int(moment.timestamp())


def _prepare_source(spark, records):
    """Recrea bronze.raw_products con el lote del escenario y elimina salidas previas."""
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
    spark.sql("CREATE DATABASE IF NOT EXISTS silver")
    spark.sql(f"DROP TABLE IF EXISTS {TARGET_TABLE}")
    frame = spark.createDataFrame(_rows(records), _raw_schema())
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        SOURCE_TABLE
    )


def _run_unit(monkeypatch):
    """Ejecuta la entrada de la unidad como lo hace el Job con `--catalog`."""
    monkeypatch.setattr(sys, "argv", ["main.py", "--catalog", CATALOG])
    sys.modules.pop(MODULE, None)
    module = importlib.import_module(MODULE)
    try:
        module.main()
    except SystemExit as exit_signal:
        assert exit_signal.code in (0, None), "La unidad terminó con un código distinto de cero."


def _published(spark):
    """Lee la tabla de salida publicada en el catálogo local."""
    assert spark.catalog.tableExists(TARGET_TABLE), "No se publicó silver.deduplicated_products."
    return spark.table(f"{CATALOG}.{TARGET_TABLE}")


def _assert_output_types(frame):
    """Comprueba nombres, orden y tipos de las cinco columnas declaradas."""
    from pyspark.sql.types import DecimalType, StringType, TimestampType

    expected = {
        "product_id": StringType(),
        "name": StringType(),
        "category": StringType(),
        "price_usd": DecimalType(10, 2),
        "updated_at": TimestampType(),
    }
    observed = [(field.name, field.dataType) for field in frame.schema.fields]
    assert observed == [(column, expected[column]) for column in COLUMNS]


@pytest.mark.parametrize(
    "scenario",
    SCENARIOS["scenarios"],
    ids=[item["id"] for item in SCENARIOS["scenarios"]],
)
def test_scenario(spark, monkeypatch, scenario):
    """Cada escenario aprobado coincide con su oráculo por EXCEPT ALL bidireccional."""
    from pyspark.sql import functions as sf

    _prepare_source(spark, scenario["input"])
    _run_unit(monkeypatch)
    observed = _published(spark)
    _assert_output_types(observed)

    expected = _expected_frame(spark, scenario["expected"])
    observed = observed.select(*COLUMNS)
    assert observed.exceptAll(expected).count() == 0, "La salida contiene filas sobrantes."
    assert expected.exceptAll(observed).count() == 0, "A la salida le faltan filas del oráculo."
    assert observed.count() == len(scenario["expected"])

    duplicated = observed.groupBy("product_id").count().where(sf.col("count") > 1).count()
    assert duplicated == 0, "product_id no es único en la salida."
    invalid = observed.where(
        sf.col("product_id").isNull()
        | (sf.trim(sf.col("product_id")) == "")
        | sf.col("price_usd").isNull()
        | (sf.col("price_usd") <= 0)
        | sf.col("name").isNull()
        | sf.col("category").isNull()
        | sf.col("updated_at").isNull()
    ).count()
    assert invalid == 0, "La salida contiene filas que incumplen QR-01, QR-02 o nulabilidad."

    instants = {
        row["product_id"]: (row["epoch"], row["price_usd"])
        for row in observed.select(
            "product_id", sf.unix_timestamp("updated_at").alias("epoch"), "price_usd"
        ).collect()
    }
    assert instants == {
        record["product_id"]: (_epoch_seconds(record["updated_at"]), Decimal(record["price_usd"]))
        for record in scenario["expected"]
    }, "Los instantes UTC o los importes publicados no coinciden con el oráculo."


def test_ratified_batch_publishes_only_oracle_products(spark, monkeypatch):
    """El lote ratificado de 9 filas publica solo P-001, P-002, P-003 y P-005."""
    scenario = _scenario(RATIFIED_BATCH_ID)
    assert len(scenario["input"]) == 9
    _prepare_source(spark, scenario["input"])
    _run_unit(monkeypatch)
    rows = _published(spark).orderBy("product_id").collect()
    assert [row["product_id"] for row in rows] == ["P-001", "P-002", "P-003", "P-005"]
    assert {row["product_id"]: row["name"] for row in rows} == {
        "P-001": "Wireless Mouse",
        "P-002": "USB-C Cable",
        "P-003": "Laptop Stand Pro",
        "P-005": "Ceiling Lamp",
    }


def test_output_contract(spark, monkeypatch):
    """T15: esquema, nulabilidad, formato Delta, clave única y ausencia de tablas no declaradas."""
    from pyspark.sql import functions as sf

    _prepare_source(spark, _scenario(RATIFIED_BATCH_ID)["input"])
    _run_unit(monkeypatch)
    published = _published(spark)
    _assert_output_types(published)

    (output,) = [item for item in PACKAGE["outputs"] if item["table"] == TARGET_TABLE]
    assert [column["name"] for column in output["columns"]] == list(COLUMNS)
    nullability = {field.name: field.nullable for field in published.schema.fields}
    assert nullability == {column["name"]: column["nullable"] for column in output["columns"]}

    detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.{TARGET_TABLE}").collect()[0]
    assert detail["format"] == "delta"

    keys = output["primary_key"]
    assert published.groupBy(*keys).count().where(sf.col("count") > 1).count() == 0
    assert published.count() == published.select(*keys).distinct().count()

    declared = {item["table"] for item in PACKAGE["sources"] + PACKAGE["outputs"]}
    present = {
        f"{database.name}.{table.name}"
        for database in spark.catalog.listDatabases()
        for table in spark.catalog.listTables(database.name)
    }
    assert present == declared, "La unidad creó o eliminó tablas no declaradas."
