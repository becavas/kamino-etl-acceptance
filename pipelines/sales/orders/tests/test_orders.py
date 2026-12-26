"""Pruebas conductuales de bronze.orders a partir de los contratos aprobados en la PR 1."""

import csv
import importlib
import sys
import tomllib
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
MODULE = "pipelines.sales.orders.src.main"
CATALOG = "spark_catalog"
SOURCE_ID = "orders_csv"
TARGET_TABLE = "bronze.orders"
STAGING_TABLE = "bronze.orders__staging"
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"

SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))
PACKAGE = tomllib.loads((UNIT_DIR / "package.toml").read_text(encoding="utf-8"))
(SOURCE,) = [item for item in PACKAGE["sources"] if item["id"] == SOURCE_ID]
(OUTPUT,) = [item for item in PACKAGE["outputs"] if item["table"] == TARGET_TABLE]
SOURCE_COLUMNS = tuple(column["name"] for column in SOURCE["columns"])
COLUMNS = tuple(column["name"] for column in OUTPUT["columns"])
KEY = tuple(OUTPUT["primary_key"])

# Pedidos sintéticos propios de las pruebas de carga incremental; no coinciden con los escenarios.
FIRST_FILE = [
    {
        "order_id": "o-9001 ",
        "customer_id": " c-901",
        "order_date": "2026-12-20",
        "order_status": "PENDING",
        "net_amount_usd": "10.00",
        "updated_at": "2026-12-20T10:00:00Z",
    },
    {
        "order_id": "O-9002",
        "customer_id": "C-902",
        "order_date": "2026-12-20",
        "order_status": "SHIPPED",
        "net_amount_usd": "20.00",
        "updated_at": "2026-12-20T11:00:00-03:00",
    },
]
SECOND_FILE = [
    {
        "order_id": "O-9001",
        "customer_id": "C-901",
        "order_date": "2026-12-20",
        "order_status": "DELIVERED",
        "net_amount_usd": "12.50",
        "updated_at": "2026-12-21T09:30:00Z",
    },
    {
        "order_id": " o-9003",
        "customer_id": "c-903 ",
        "order_date": "2026-12-21",
        "net_amount_usd": "30.00",
        "updated_at": "2026-12-21T12:00:00+01:00",
    },
]
FIRST_FILE_EXPECTED = [
    {
        "order_id": "O-9001",
        "customer_id": "C-901",
        "order_date": "2026-12-20",
        "order_status": "PENDING",
        "net_amount_usd": "10.00",
        "updated_at": "2026-12-20T10:00:00Z",
    },
    {
        "order_id": "O-9002",
        "customer_id": "C-902",
        "order_date": "2026-12-20",
        "order_status": "SHIPPED",
        "net_amount_usd": "20.00",
        "updated_at": "2026-12-20T14:00:00Z",
    },
]
BOTH_FILES_EXPECTED = [
    {
        "order_id": "O-9001",
        "customer_id": "C-901",
        "order_date": "2026-12-20",
        "order_status": "DELIVERED",
        "net_amount_usd": "12.50",
        "updated_at": "2026-12-21T09:30:00Z",
    },
    FIRST_FILE_EXPECTED[1],
    {
        "order_id": "O-9003",
        "customer_id": "C-903",
        "order_date": "2026-12-21",
        "order_status": "UNKNOWN",
        "net_amount_usd": "30.00",
        "updated_at": "2026-12-21T11:00:00Z",
    },
]


def _batch(scenario):
    """Lote de aceptación del escenario; el contrato toma 1 si falta."""
    return scenario.get("acceptance_batch", 1)


def _batch_inputs(number):
    """Filas de origen de todos los escenarios de un lote, en el orden del contrato."""
    return [
        row
        for scenario in SCENARIOS["scenarios"]
        if _batch(scenario) == number
        for row in scenario["inputs"][SOURCE_ID]
    ]


def _expected_up_to(number):
    """Respuesta esperada acumulada de los lotes hasta `number`, como en DEV."""
    return [
        row
        for scenario in SCENARIOS["scenarios"]
        if _batch(scenario) <= number
        for row in scenario["expected"][TARGET_TABLE]
    ]


def _reset_store(spark):
    """Elimina la salida y la tabla técnica para aislar cada prueba."""
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze")
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{TARGET_TABLE}")
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{STAGING_TABLE}")


def _write_file(volume_root, number, rows):
    """Escribe `batch_0N.csv` como el cargador de aceptación; una columna ausente es celda vacía."""
    folder = volume_root / SOURCE_ID
    folder.mkdir(exist_ok=True)
    null_value = SOURCE["csv_options"]["null_value"]
    with (folder / f"batch_0{number}.csv").open("w", encoding="utf-8", newline="") as target:
        writer = csv.writer(
            target,
            delimiter=SOURCE["csv_options"]["delimiter"],
            quotechar='"',
            doublequote=True,
            lineterminator="\n",
        )
        writer.writerow(SOURCE_COLUMNS)
        for row in rows:
            writer.writerow([row.get(column, null_value) for column in SOURCE_COLUMNS])


def _run_unit(monkeypatch, volume_root):
    """Ejecuta la entrada de la unidad como el Job, con la carpeta local como volumen."""
    monkeypatch.setattr(
        sys,
        "argv",
        ["main.py", "--catalog", CATALOG, "--volume-root", str(volume_root)],
    )
    sys.modules.pop(MODULE, None)
    module = importlib.import_module(MODULE)
    try:
        module.main()
    except SystemExit as exit_signal:
        assert exit_signal.code in (0, None), "La unidad terminó con un código distinto de cero."


def _published(spark):
    """Lee bronze.orders publicada en el catálogo local."""
    assert spark.catalog.tableExists(TARGET_TABLE), "No se publicó bronze.orders."
    return spark.table(f"{CATALOG}.{TARGET_TABLE}")


def _assert_output_types(frame):
    """Comprueba nombres, orden y tipos de las seis columnas declaradas en package.toml."""
    observed = [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]
    declared = [(column["name"], column["data_type"].lower()) for column in OUTPUT["columns"]]
    assert observed == declared, "Columnas o tipos de bronze.orders distintos del contrato."


def _expected_frame(spark, records):
    """Construye el oráculo tipado: fechas, decimales y horas UTC escritos como texto ISO 8601."""
    from pyspark.sql import functions as sf
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType([StructField(column, StringType(), True) for column in COLUMNS])
    frame = spark.createDataFrame(
        [tuple(record.get(column) for column in COLUMNS) for record in records], schema
    )
    return frame.select(
        sf.col("order_id"),
        sf.col("customer_id"),
        sf.to_date("order_date", "yyyy-MM-dd").alias("order_date"),
        sf.col("order_status"),
        sf.col("net_amount_usd").cast("decimal(12,2)").alias("net_amount_usd"),
        sf.to_timestamp("updated_at", TIMESTAMP_FORMAT).alias("updated_at"),
    )


def _utc_epoch(text):
    """Segundos Unix de una marca ISO 8601 que el oráculo escribe en UTC explícito."""
    moment = datetime.fromisoformat(text)
    assert moment.utcoffset() is not None and moment.utcoffset().total_seconds() == 0
    return int(moment.timestamp())


def _snapshot(frame):
    """Filas publicadas por order_id con instantes UTC en segundos Unix."""
    from pyspark.sql import functions as sf

    rows = frame.select(*COLUMNS, sf.unix_timestamp("updated_at").alias("epoch")).collect()
    return sorted(
        (
            row["order_id"],
            row["customer_id"],
            row["order_date"],
            row["order_status"],
            row["net_amount_usd"],
            row["epoch"],
        )
        for row in rows
    )


def _oracle_snapshot(records):
    """Mismo formato que `_snapshot`, calculado en Python a partir del oráculo."""
    return sorted(
        (
            record["order_id"],
            record["customer_id"],
            date.fromisoformat(record["order_date"]),
            record["order_status"],
            Decimal(record["net_amount_usd"]),
            _utc_epoch(record["updated_at"]),
        )
        for record in records
    )


def _assert_matches(spark, published, records):
    """Tipos, EXCEPT ALL bidireccional, multiplicidad, nulidad, clave única e instantes UTC."""
    from pyspark.sql import functions as sf

    _assert_output_types(published)
    observed = published.select(*COLUMNS)
    expected = _expected_frame(spark, records)
    assert expected.where(sf.col("updated_at").isNull()).count() == 0
    assert observed.exceptAll(expected).count() == 0, "La salida contiene filas sobrantes."
    assert expected.exceptAll(observed).count() == 0, "A la salida le faltan filas del oráculo."
    assert observed.count() == len(records), "La multiplicidad de la salida no es la esperada."

    duplicated = observed.groupBy(*KEY).count().where(sf.col("count") > 1).count()
    assert duplicated == 0, "order_id no es único en bronze.orders."
    nulls = observed.where(
        sf.greatest(*[sf.col(column).isNull().cast("int") for column in COLUMNS]) > 0
    ).count()
    assert nulls == 0, "bronze.orders contiene nulos en columnas obligatorias."
    blank_keys = observed.where(
        (sf.trim(sf.col("order_id")) == "") | (sf.trim(sf.col("customer_id")) == "")
    ).count()
    assert blank_keys == 0, "bronze.orders contiene claves vacías (QR-01)."
    assert _snapshot(observed) == _oracle_snapshot(records), (
        "Los valores o instantes UTC publicados no coinciden con el oráculo."
    )


@pytest.mark.parametrize(
    "scenario",
    SCENARIOS["scenarios"],
    ids=[item["id"] for item in SCENARIOS["scenarios"]],
)
def test_scenario(spark, monkeypatch, volume_root, scenario):
    """Cada escenario aprobado coincide con su oráculo por EXCEPT ALL bidireccional."""
    from pyspark.sql import functions as sf

    _reset_store(spark)
    if _batch(scenario) == 1:
        _write_file(volume_root, 1, scenario["inputs"][SOURCE_ID])
        _run_unit(monkeypatch, volume_root)
        _assert_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])
        return

    # Escenario de segundo archivo: se reproduce la secuencia de DEV con los lotes previos.
    for number in range(1, _batch(scenario)):
        _write_file(volume_root, number, _batch_inputs(number))
        _run_unit(monkeypatch, volume_root)
    _write_file(volume_root, _batch(scenario), scenario["inputs"][SOURCE_ID])
    _run_unit(monkeypatch, volume_root)
    published = _published(spark)
    _assert_matches(spark, published, _expected_up_to(_batch(scenario)))

    own_keys = sorted({row["order_id"] for row in scenario["expected"][TARGET_TABLE]})
    own = published.where(sf.col("order_id").isin(own_keys))
    _assert_matches(spark, own, scenario["expected"][TARGET_TABLE])


def test_second_file_updates_existing_and_appends_new(spark, monkeypatch, volume_root):
    """T16: un segundo archivo actualiza por order_id la fila existente y añade la nueva."""
    _reset_store(spark)
    _write_file(volume_root, 1, FIRST_FILE)
    _run_unit(monkeypatch, volume_root)
    _assert_matches(spark, _published(spark), FIRST_FILE_EXPECTED)

    _write_file(volume_root, 2, SECOND_FILE)
    _run_unit(monkeypatch, volume_root)
    _assert_matches(spark, _published(spark), BOTH_FILES_EXPECTED)


def test_rerun_without_new_files_keeps_table(spark, monkeypatch, volume_root):
    """T17: repetir la ejecución sin archivos nuevos deja bronze.orders sin cambios."""
    _reset_store(spark)
    _write_file(volume_root, 1, FIRST_FILE)
    _run_unit(monkeypatch, volume_root)
    _write_file(volume_root, 2, SECOND_FILE)
    _run_unit(monkeypatch, volume_root)
    before = _snapshot(_published(spark))
    assert before == _oracle_snapshot(BOTH_FILES_EXPECTED)

    _run_unit(monkeypatch, volume_root)
    _assert_matches(spark, _published(spark), BOTH_FILES_EXPECTED)
    _run_unit(monkeypatch, volume_root)
    after = _published(spark)
    _assert_matches(spark, after, BOTH_FILES_EXPECTED)
    assert _snapshot(after) == before, "Repetir sin archivos nuevos cambió bronze.orders."


def test_output_contract(spark, monkeypatch, volume_root):
    """T18: esquema, nulabilidad, formato Delta, clave única y ausencia de tablas no declaradas."""
    from pyspark.sql import functions as sf

    _reset_store(spark)
    _write_file(volume_root, 1, _batch_inputs(1))
    _run_unit(monkeypatch, volume_root)
    published = _published(spark)
    _assert_output_types(published)

    nullability = {field.name: field.nullable for field in published.schema.fields}
    assert nullability == {column["name"]: column["nullable"] for column in OUTPUT["columns"]}

    detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.{TARGET_TABLE}").collect()[0]
    assert detail["format"] == "delta"

    assert published.groupBy(*KEY).count().where(sf.col("count") > 1).count() == 0
    assert published.count() == published.select(*KEY).distinct().count()
    _assert_matches(spark, published, _expected_up_to(1))

    allowed = {TARGET_TABLE, STAGING_TABLE}
    present = {
        f"{database.name}.{table.name}"
        for database in spark.catalog.listDatabases()
        for table in spark.catalog.listTables(database.name)
        if not table.isTemporary
    }
    assert TARGET_TABLE in present
    assert present <= allowed, "La unidad creó tablas no declaradas."
