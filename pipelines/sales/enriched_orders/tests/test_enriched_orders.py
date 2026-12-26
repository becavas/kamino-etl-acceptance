"""Pruebas conductuales de silver.enriched_orders a partir de los contratos aprobados en la PR 1."""

import importlib
import sys
import tomllib
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
PACKAGE_MODULE = "pipelines.sales.enriched_orders"
CATALOG = "spark_catalog"
TARGET_TABLE = "silver.enriched_orders"
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"

SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))
PACKAGE = tomllib.loads((UNIT_DIR / "package.toml").read_text(encoding="utf-8"))
SOURCES = {item["id"]: item for item in PACKAGE["sources"]}
SOURCE_TABLES = {source_id: item["table"] for source_id, item in SOURCES.items()}
(OUTPUT,) = [item for item in PACKAGE["outputs"] if item["table"] == TARGET_TABLE]
COLUMNS = tuple(column["name"] for column in OUTPUT["columns"])
KEY = tuple(OUTPUT["primary_key"])
DECLARED_TABLES = {*SOURCE_TABLES.values(), TARGET_TABLE}


def _ordered_modules():
    """Módulos de las tareas del contrato en orden de dependencias (`depends_on`)."""
    pending = {task["task_key"]: task for task in PACKAGE["tasks"]}
    done, ordered = set(), []
    while pending:
        ready = [key for key, task in pending.items() if set(task["depends_on"]) <= done]
        assert ready, "Las dependencias de las tareas del contrato forman un ciclo."
        for key in ready:
            entrypoint = pending.pop(key)["entrypoint"].removesuffix(".py").replace("/", ".")
            ordered.append(f"{PACKAGE_MODULE}.{entrypoint}")
            done.add(key)
    return ordered


TASK_MODULES = _ordered_modules()
(TRANSFORM_MODULE,) = [
    f"{PACKAGE_MODULE}.{task['entrypoint'].removesuffix('.py').replace('/', '.')}"
    for task in PACKAGE["tasks"]
    if TARGET_TABLE in task["outputs"]
]
(CHECK_MODULE,) = [module for module in TASK_MODULES if module != TRANSFORM_MODULE]

# Datos sintéticos propios de las pruebas de control e idempotencia; no coinciden con escenarios.
VALID_OUTPUT = [
    {
        "order_id": "EO-9001",
        "customer_id": "CU-901",
        "order_date": "2026-12-20",
        "order_status": "SHIPPED",
        "net_amount_usd": "10.00",
        "is_known_customer": True,
        "updated_at": "2026-12-20T10:00:00Z",
    },
    {
        "order_id": "EO-9002",
        "customer_id": "CU-902",
        "order_date": "2026-12-21",
        "order_status": "PENDING",
        "net_amount_usd": "20.50",
        "is_known_customer": False,
        "updated_at": "2026-12-21T23:30:00Z",
    },
]
STALE_OUTPUT = [
    {
        "order_id": "EO-9901",
        "customer_id": "CU-991",
        "order_date": "2026-11-30",
        "order_status": "DELIVERED",
        "net_amount_usd": "99.99",
        "is_known_customer": True,
        "updated_at": "2026-11-30T12:00:00Z",
    },
]


def _all_inputs(source_id):
    """Filas de un origen de todos los escenarios, como el expediente de aceptación de DEV."""
    return [row for scenario in SCENARIOS["scenarios"] for row in scenario["inputs"][source_id]]


def _all_expected():
    """Respuesta esperada de todos los escenarios juntos; sus claves son exclusivas."""
    return [
        row for scenario in SCENARIOS["scenarios"] for row in scenario["expected"][TARGET_TABLE]
    ]


def _typed_frame(spark, records, columns):
    """DataFrame con los tipos del contrato; fechas, decimales y horas llegan en texto ISO 8601."""
    from pyspark.sql import functions as sf
    from pyspark.sql.types import BooleanType, StringType, StructField, StructType

    raw = StructType(
        [
            StructField(
                column["name"],
                BooleanType() if column["data_type"] == "BOOLEAN" else StringType(),
                True,
            )
            for column in columns
        ]
    )
    frame = spark.createDataFrame(
        [tuple(record.get(column["name"]) for column in columns) for record in records], raw
    )
    projections = []
    for column in columns:
        name, data_type = column["name"], column["data_type"]
        if data_type == "DATE":
            projections.append(sf.to_date(name, "yyyy-MM-dd").alias(name))
        elif data_type == "TIMESTAMP":
            projections.append(sf.to_timestamp(name, TIMESTAMP_FORMAT).alias(name))
        elif data_type.startswith("DECIMAL"):
            projections.append(sf.col(name).cast(data_type.lower()).alias(name))
        else:
            projections.append(sf.col(name))
    return frame.select(*projections)


def _reset_store(spark):
    """Elimina orígenes y salida para aislar cada prueba."""
    for table in sorted({table.split(".")[0] for table in DECLARED_TABLES}):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {table}")
    for table in sorted(DECLARED_TABLES):
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{table}")


def _prepare_sources(spark, orders, customers):
    """Recrea bronze.orders y bronze.customers como tablas Delta tipadas según el contrato."""
    _reset_store(spark)
    for source_id, records in (("orders", orders), ("customers", customers)):
        frame = _typed_frame(spark, records, SOURCES[source_id]["columns"])
        frame.write.format("delta").mode("overwrite").saveAsTable(
            f"{CATALOG}.{SOURCE_TABLES[source_id]}"
        )


def _write_output(spark, records, not_null=True):
    """Escribe directamente silver.enriched_orders, como si la hubiera dejado otra corrida."""
    definition = ", ".join(
        f"{column['name']} {column['data_type']}{' NOT NULL' if not_null else ''}"
        for column in OUTPUT["columns"]
    )
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{TARGET_TABLE}")
    spark.sql(f"CREATE TABLE {CATALOG}.{TARGET_TABLE} ({definition}) USING DELTA")
    if records:
        _typed_frame(spark, records, OUTPUT["columns"]).write.insertInto(
            f"{CATALOG}.{TARGET_TABLE}"
        )


def _invoke(monkeypatch, module_name):
    """Importa de nuevo la entrada de una tarea y llama a `main()` con los argumentos del Job."""
    script = module_name.rsplit(".", 1)[-1] + ".py"
    monkeypatch.setattr(sys, "argv", [script, "--catalog", CATALOG])
    for name in TASK_MODULES:
        sys.modules.pop(name, None)
    module = importlib.import_module(module_name)
    module.main()


def _run_task(monkeypatch, module_name):
    """Ejecuta una tarea y exige que termine con éxito."""
    try:
        _invoke(monkeypatch, module_name)
    except SystemExit as exit_signal:
        assert exit_signal.code in (0, None), "La tarea terminó con un código distinto de cero."


def _run_job(monkeypatch):
    """Ejecuta todas las tareas del Job en el orden de dependencias del contrato."""
    for module_name in TASK_MODULES:
        _run_task(monkeypatch, module_name)


def _quality_passes(monkeypatch):
    """Ejecuta la tarea de control; indica si termina bien o si hace fallar la corrida."""
    try:
        _invoke(monkeypatch, CHECK_MODULE)
    except NotImplementedError:
        raise
    except SystemExit as exit_signal:
        return exit_signal.code in (0, None)
    except Exception:
        return False
    return True


def _published(spark):
    """Lee silver.enriched_orders publicada en el catálogo local."""
    assert spark.catalog.tableExists(TARGET_TABLE), "No se publicó silver.enriched_orders."
    return spark.table(f"{CATALOG}.{TARGET_TABLE}")


def _assert_output_types(frame):
    """Comprueba nombres, orden y tipos de las siete columnas declaradas en package.toml."""
    observed = [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]
    declared = [(column["name"], column["data_type"].lower()) for column in OUTPUT["columns"]]
    assert observed == declared, (
        "Columnas o tipos de silver.enriched_orders distintos del contrato."
    )


def _utc_epoch(text):
    """Segundos Unix de una marca ISO 8601 que el oráculo escribe en UTC explícito."""
    moment = datetime.fromisoformat(text)
    assert moment.utcoffset() is not None and moment.utcoffset().total_seconds() == 0
    return int(moment.timestamp())


def _snapshot(frame):
    """Filas publicadas ordenadas por instante UTC y order_id, con horas en segundos Unix."""
    from pyspark.sql import functions as sf

    rows = frame.select(*COLUMNS, sf.unix_timestamp("updated_at").alias("epoch")).collect()
    return sorted(
        (
            (
                row["epoch"],
                row["order_id"],
                row["customer_id"],
                row["order_date"],
                row["order_status"],
                row["net_amount_usd"],
                row["is_known_customer"],
            )
            for row in rows
        ),
        key=lambda item: (item[0], item[1]),
    )


def _oracle_snapshot(records):
    """Mismo formato que `_snapshot`, calculado en Python a partir del oráculo."""
    return sorted(
        (
            (
                _utc_epoch(record["updated_at"]),
                record["order_id"],
                record["customer_id"],
                date.fromisoformat(record["order_date"]),
                record["order_status"],
                Decimal(record["net_amount_usd"]),
                record["is_known_customer"],
            )
            for record in records
        ),
        key=lambda item: (item[0], item[1]),
    )


def _assert_matches(spark, published, records):
    """Tipos, EXCEPT ALL bidireccional, multiplicidad, nulidad, clave única y orden UTC."""
    from pyspark.sql import functions as sf

    _assert_output_types(published)
    observed = published.select(*COLUMNS)
    expected = _typed_frame(spark, records, OUTPUT["columns"])
    assert expected.where(sf.col("updated_at").isNull()).count() == 0
    assert observed.exceptAll(expected).count() == 0, "La salida contiene filas sobrantes."
    assert expected.exceptAll(observed).count() == 0, "A la salida le faltan filas del oráculo."
    assert observed.count() == len(records), "La multiplicidad de la salida no es la esperada."

    duplicated = observed.groupBy(*KEY).count().where(sf.col("count") > 1).count()
    assert duplicated == 0, "order_id no es único en silver.enriched_orders."
    nulls = observed.where(
        sf.greatest(*[sf.col(column).isNull().cast("int") for column in COLUMNS]) > 0
    ).count()
    assert nulls == 0, "silver.enriched_orders contiene nulos en columnas obligatorias."
    assert _snapshot(observed) == _oracle_snapshot(records), (
        "Los valores, la marca de cliente o el orden de instantes UTC no coinciden con el oráculo."
    )


def _store_state(spark):
    """Tablas presentes, su última versión Delta y los archivos del almacén."""
    tables = {}
    for database in spark.catalog.listDatabases():
        for table in spark.catalog.listTables(database.name):
            if table.isTemporary:
                continue
            name = f"{database.name}.{table.name}"
            history = spark.sql(f"DESCRIBE HISTORY {CATALOG}.{name} LIMIT 1").collect()
            tables[name] = history[0]["version"] if history else None
    warehouse = Path(unquote(urlparse(spark.conf.get("spark.sql.warehouse.dir")).path))
    files = sorted(
        (str(path.relative_to(warehouse)), path.stat().st_size, path.stat().st_mtime_ns)
        for path in warehouse.rglob("*")
        if path.is_file()
    )
    return tables, files


@pytest.mark.parametrize(
    "scenario",
    SCENARIOS["scenarios"],
    ids=[item["id"] for item in SCENARIOS["scenarios"]],
)
def test_scenario(spark, monkeypatch, scenario):
    """Cada escenario aprobado coincide con su oráculo por EXCEPT ALL bidireccional."""
    _prepare_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    _run_job(monkeypatch)
    _assert_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])


def test_quality_check_rejects_duplicate_order_id(spark, monkeypatch):
    """T15: la tarea de control falla si silver.enriched_orders repite un order_id."""
    _reset_store(spark)
    duplicated = [VALID_OUTPUT[0], {**VALID_OUTPUT[1], "order_id": VALID_OUTPUT[0]["order_id"]}]
    _write_output(spark, duplicated)
    before = _store_state(spark)
    assert not _quality_passes(monkeypatch), "El control aceptó un order_id repetido (QR-01)."
    assert _store_state(spark) == before, "La tarea de control escribió en el almacén."


@pytest.mark.parametrize("column", COLUMNS)
def test_quality_check_rejects_null_value(spark, monkeypatch, column):
    """T16: la tarea de control falla si alguna de las siete columnas contiene un nulo."""
    _reset_store(spark)
    with_null = [VALID_OUTPUT[0], {k: v for k, v in VALID_OUTPUT[1].items() if k != column}]
    _write_output(spark, with_null, not_null=False)
    before = _store_state(spark)
    assert not _quality_passes(monkeypatch), f"El control aceptó un nulo en {column} (QR-01)."
    assert _store_state(spark) == before, "La tarea de control escribió en el almacén."


def test_quality_check_accepts_valid_output_without_writes(spark, monkeypatch):
    """T17: la tarea de control termina con éxito sobre una salida válida y no escribe nada."""
    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _write_output(spark, VALID_OUTPUT)
    before = _store_state(spark)
    assert _quality_passes(monkeypatch), "El control rechazó una salida válida."
    assert _store_state(spark) == before, "La tarea de control creó o modificó tablas."
    _assert_matches(spark, _published(spark), VALID_OUTPUT)


def test_rerun_with_same_sources_keeps_table(spark, monkeypatch):
    """T18: repetir el Job con los mismos orígenes deja silver.enriched_orders idéntica."""
    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _run_job(monkeypatch)
    first = _published(spark)
    _assert_matches(spark, first, _all_expected())
    before = _snapshot(first)

    _run_job(monkeypatch)
    after = _published(spark)
    _assert_matches(spark, after, _all_expected())
    assert _snapshot(after) == before, "Repetir con los mismos orígenes cambió la salida."


def test_rerun_replaces_rows_not_derived_from_sources(spark, monkeypatch):
    """T18: la corrida reescribe la tabla entera y elimina filas previas que ya no derivan."""
    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _write_output(spark, STALE_OUTPUT)
    _run_job(monkeypatch)
    _assert_matches(spark, _published(spark), _all_expected())

    (scenario,) = [
        item for item in SCENARIOS["scenarios"] if item["id"] == "edge-customer-key-normalization"
    ]
    for source_id in ("orders", "customers"):
        _typed_frame(
            spark, scenario["inputs"][source_id], SOURCES[source_id]["columns"]
        ).write.format("delta").mode("overwrite").saveAsTable(
            f"{CATALOG}.{SOURCE_TABLES[source_id]}"
        )
    _run_job(monkeypatch)
    _assert_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])


def test_output_contract(spark, monkeypatch):
    """T19: esquema, nulabilidad, formato Delta, clave única y ausencia de tablas no declaradas."""
    from pyspark.sql import functions as sf

    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _run_job(monkeypatch)
    published = _published(spark)
    _assert_output_types(published)

    nullability = {field.name: field.nullable for field in published.schema.fields}
    assert nullability == {column["name"]: column["nullable"] for column in OUTPUT["columns"]}

    detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.{TARGET_TABLE}").collect()[0]
    assert detail["format"] == "delta"

    assert published.groupBy(*KEY).count().where(sf.col("count") > 1).count() == 0
    assert published.count() == published.select(*KEY).distinct().count()
    assert published.count() == len(_all_inputs("orders")), "No hay una fila por pedido."
    _assert_matches(spark, published, _all_expected())

    present = set(_store_state(spark)[0])
    assert TARGET_TABLE in present
    assert present <= DECLARED_TABLES, "La unidad creó tablas no declaradas."
