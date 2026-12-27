"""Pruebas conductuales de silver.enriched_orders a partir de los contratos aprobados en la PR 1.

Cambio `update-enriched-orders-v2`: los casos entregados en la v1 se conservan como regresiones
proyectadas sobre los siete campos entregados; los casos nuevos exigen la octava columna
`is_active_customer` (TR-07), la reescritura completa (TR-06) y la publicación de LG-01.
"""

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
TIMEZONE_KEY = "spark.sql.session.timeZone"
# Zona sin horario de verano y con desfase -03:00: sus instantes nocturnos cruzan la medianoche UTC.
FOREIGN_TIMEZONE = "America/Sao_Paulo"

SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))
PACKAGE = tomllib.loads((UNIT_DIR / "package.toml").read_text(encoding="utf-8"))
SOURCES = {item["id"]: item for item in PACKAGE["sources"]}
SOURCE_TABLES = {source_id: item["table"] for source_id, item in SOURCES.items()}
(OUTPUT,) = [item for item in PACKAGE["outputs"] if item["table"] == TARGET_TABLE]
COLUMNS = tuple(column["name"] for column in OUTPUT["columns"])
KEY = tuple(OUTPUT["primary_key"])
DECLARED_TABLES = {*SOURCE_TABLES.values(), TARGET_TABLE}
ACTIVE_COLUMN = "is_active_customer"

# Contrato de salida entregado en la v1: siete campos cuyo nombre, tipo y nulabilidad se conservan.
V1_OUTPUT_COLUMNS = (
    {"name": "order_id", "data_type": "STRING", "nullable": False},
    {"name": "customer_id", "data_type": "STRING", "nullable": False},
    {"name": "order_date", "data_type": "DATE", "nullable": False},
    {"name": "order_status", "data_type": "STRING", "nullable": False},
    {"name": "net_amount_usd", "data_type": "DECIMAL(12,2)", "nullable": False},
    {"name": "is_known_customer", "data_type": "BOOLEAN", "nullable": False},
    {"name": "updated_at", "data_type": "TIMESTAMP", "nullable": False},
)
V1_COLUMNS = tuple(column["name"] for column in V1_OUTPUT_COLUMNS)
# Escenarios entregados en la v1; sus selectores `test_scenario[...]` se conservan como regresión.
V1_SCENARIO_IDS = (
    "nominal-known-and-unknown-customers",
    "nominal-customers-without-orders-ignored",
    "edge-customer-key-normalization",
    "edge-inactive-customer-known",
    "edge-empty-customers",
    "edge-empty-orders",
    "edge-order-values-unchanged",
    "duplicates-repeated-customer",
    "duplicates-customer-variants-after-normalization",
    "nulls-null-customer-id-discarded",
    "nulls-customer-attributes-null-still-known",
    "rejection-blank-customer-ids-discarded",
    "temporal-utc-offsets-preserve-instant",
    "temporal-utc-customer-timestamp-ignored",
)
DELIVERED_SCENARIOS = [item for item in SCENARIOS["scenarios"] if item["id"] in V1_SCENARIO_IDS]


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
        "is_active_customer": True,
    },
    {
        "order_id": "EO-9002",
        "customer_id": "CU-902",
        "order_date": "2026-12-21",
        "order_status": "PENDING",
        "net_amount_usd": "20.50",
        "is_known_customer": False,
        "updated_at": "2026-12-21T23:30:00Z",
        "is_active_customer": False,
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
        "is_active_customer": True,
    },
]


def _scenario(scenario_id):
    """Escenario aprobado de data-scenarios.toml por su identificador."""
    (scenario,) = [item for item in SCENARIOS["scenarios"] if item["id"] == scenario_id]
    return scenario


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


def _replace_sources(spark, orders, customers):
    """Reescribe bronze.orders y bronze.customers sin tocar la salida publicada."""
    for source_id, records in (("orders", orders), ("customers", customers)):
        frame = _typed_frame(spark, records, SOURCES[source_id]["columns"])
        frame.write.format("delta").mode("overwrite").saveAsTable(
            f"{CATALOG}.{SOURCE_TABLES[source_id]}"
        )


def _prepare_sources(spark, orders, customers):
    """Recrea bronze.orders y bronze.customers como tablas Delta tipadas según el contrato."""
    _reset_store(spark)
    _replace_sources(spark, orders, customers)


def _write_output(spark, records, not_null=True, columns=None):
    """Escribe directamente silver.enriched_orders, como si la hubiera dejado otra corrida."""
    columns = OUTPUT["columns"] if columns is None else columns
    definition = ", ".join(
        f"{column['name']} {column['data_type']}{' NOT NULL' if not_null else ''}"
        for column in columns
    )
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{TARGET_TABLE}")
    spark.sql(f"CREATE TABLE {CATALOG}.{TARGET_TABLE} ({definition}) USING DELTA")
    if records:
        _typed_frame(spark, records, columns).write.insertInto(f"{CATALOG}.{TARGET_TABLE}")


def _load(monkeypatch, module_name):
    """Importa de nuevo la entrada de una tarea con los argumentos del Job."""
    script = module_name.rsplit(".", 1)[-1] + ".py"
    monkeypatch.setattr(sys, "argv", [script, "--catalog", CATALOG])
    for name in TASK_MODULES:
        sys.modules.pop(name, None)
    return importlib.import_module(module_name)


def _invoke(monkeypatch, module_name):
    """Importa de nuevo la entrada de una tarea y llama a `main()` con los argumentos del Job."""
    _load(monkeypatch, module_name).main()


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


def _task_succeeds(monkeypatch, module_name):
    """Ejecuta una tarea; indica si termina bien o si hace fallar la corrida."""
    try:
        _invoke(monkeypatch, module_name)
    except NotImplementedError:
        raise
    except SystemExit as exit_signal:
        return exit_signal.code in (0, None)
    except Exception:
        return False
    return True


def _quality_passes(monkeypatch):
    """Ejecuta la tarea de control; indica si termina bien o si hace fallar la corrida."""
    return _task_succeeds(monkeypatch, CHECK_MODULE)


def _published(spark):
    """Lee silver.enriched_orders publicada en el catálogo local."""
    assert spark.catalog.tableExists(TARGET_TABLE), "No se publicó silver.enriched_orders."
    return spark.table(f"{CATALOG}.{TARGET_TABLE}")


def _assert_output_types(frame, columns=None, exact=True):
    """Comprueba nombres, orden y tipos de las columnas declaradas.

    Con `exact` el esquema debe ser exactamente el de package.toml; sin él basta con que las
    columnas indicadas (los siete campos entregados en la v1) encabecen el esquema publicado.
    """
    columns = OUTPUT["columns"] if columns is None else columns
    observed = [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]
    declared = [(column["name"], column["data_type"].lower()) for column in columns]
    if not exact:
        observed = observed[: len(declared)]
    assert observed == declared, (
        "Columnas o tipos de silver.enriched_orders distintos del contrato."
    )


def _utc_epoch(text):
    """Segundos Unix de una marca ISO 8601 que el oráculo escribe en UTC explícito."""
    moment = datetime.fromisoformat(text)
    assert moment.utcoffset() is not None and moment.utcoffset().total_seconds() == 0
    return int(moment.timestamp())


def _snapshot(frame, columns=None):
    """Filas publicadas ordenadas por instante UTC y order_id, con horas en segundos Unix."""
    from pyspark.sql import functions as sf

    names = [column["name"] for column in (OUTPUT["columns"] if columns is None else columns)]
    values = [name for name in names if name != "updated_at"]
    rows = frame.select(*values, sf.unix_timestamp("updated_at").alias("epoch")).collect()
    return sorted(
        ((row["epoch"], *(row[name] for name in values)) for row in rows),
        key=lambda item: (item[0], item[1]),
    )


def _oracle_value(column, value):
    """Valor Python con el que Spark devuelve una celda del oráculo escrita en texto."""
    if column["data_type"] == "DATE":
        return date.fromisoformat(value)
    if column["data_type"].startswith("DECIMAL"):
        return Decimal(value)
    return value


def _oracle_snapshot(records, columns=None):
    """Mismo formato que `_snapshot`, calculado en Python a partir del oráculo."""
    columns = OUTPUT["columns"] if columns is None else columns
    values = [column for column in columns if column["name"] != "updated_at"]
    return sorted(
        (
            (
                _utc_epoch(record["updated_at"]),
                *(_oracle_value(column, record[column["name"]]) for column in values),
            )
            for record in records
        ),
        key=lambda item: (item[0], item[1]),
    )


def _assert_matches(spark, published, records, columns=None, exact=True):
    """Tipos, EXCEPT ALL bidireccional, multiplicidad, nulidad, clave única y orden UTC."""
    from pyspark.sql import functions as sf

    columns = OUTPUT["columns"] if columns is None else columns
    names = [column["name"] for column in columns]
    _assert_output_types(published, columns, exact)
    observed = published.select(*names)
    expected = _typed_frame(spark, records, columns)
    assert expected.where(sf.col("updated_at").isNull()).count() == 0
    assert observed.exceptAll(expected).count() == 0, "La salida contiene filas sobrantes."
    assert expected.exceptAll(observed).count() == 0, "A la salida le faltan filas del oráculo."
    assert observed.count() == len(records), "La multiplicidad de la salida no es la esperada."

    duplicated = observed.groupBy(*KEY).count().where(sf.col("count") > 1).count()
    assert duplicated == 0, "order_id no es único en silver.enriched_orders."
    nulls = observed.where(
        sf.greatest(*[sf.col(name).isNull().cast("int") for name in names]) > 0
    ).count()
    assert nulls == 0, "silver.enriched_orders contiene nulos en columnas obligatorias."
    assert _snapshot(observed, columns) == _oracle_snapshot(records, columns), (
        "Los valores, las marcas de cliente o el orden UTC no coinciden con el oráculo."
    )


def _assert_delivered_matches(spark, published, records):
    """Regresión de la v1: los siete campos entregados coinciden con el oráculo."""
    _assert_matches(spark, published, records, V1_OUTPUT_COLUMNS, exact=False)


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


def _latest_version(spark):
    """Última versión Delta de silver.enriched_orders."""
    (latest,) = spark.sql(f"DESCRIBE HISTORY {CATALOG}.{TARGET_TABLE} LIMIT 1").collect()
    return latest["version"]


def _table_schema(frame):
    """Nombre, tipo y nulabilidad de cada columna, en orden."""
    return [
        (field.name, field.dataType.simpleString(), field.nullable) for field in frame.schema.fields
    ]


def _table_rows(frame):
    """Filas materializadas y ordenadas, para comparar estados de la tabla."""
    return sorted(tuple(row) for row in frame.collect())


def _version(spark, version):
    """silver.enriched_orders tal como quedó en una versión Delta concreta."""
    return spark.read.option("versionAsOf", version).table(f"{CATALOG}.{TARGET_TABLE}")


def _assert_contract_schema(published):
    """Ocho columnas del contrato con tipos, orden y nulabilidad; los siete campos v1 intactos."""
    _assert_output_types(published)
    declared = [
        (column["name"], column["data_type"].lower(), column["nullable"])
        for column in OUTPUT["columns"]
    ]
    assert _table_schema(published) == declared, "Nulabilidad distinta de la del contrato."
    delivered = [
        (column["name"], column["data_type"].lower(), column["nullable"])
        for column in V1_OUTPUT_COLUMNS
    ]
    assert _table_schema(published)[: len(delivered)] == delivered, (
        "Los siete campos entregados en la v1 cambiaron de nombre, tipo o nulabilidad."
    )
    assert _table_schema(published)[-1] == (ACTIVE_COLUMN, "boolean", False), (
        "is_active_customer no es la última columna BOOLEAN no nula."
    )


# --- Regresiones conservadas de la v1 (siete campos entregados) ---------------------------------


@pytest.mark.parametrize(
    "scenario",
    DELIVERED_SCENARIOS,
    ids=[item["id"] for item in DELIVERED_SCENARIOS],
)
def test_scenario(spark, monkeypatch, scenario):
    """Cada escenario entregado conserva en sus siete campos v1 el oráculo por EXCEPT ALL."""
    _prepare_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    _run_job(monkeypatch)
    _assert_delivered_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])


def test_quality_check_rejects_duplicate_order_id(spark, monkeypatch):
    """T10: la tarea de control falla si silver.enriched_orders repite un order_id."""
    _reset_store(spark)
    duplicated = [VALID_OUTPUT[0], {**VALID_OUTPUT[1], "order_id": VALID_OUTPUT[0]["order_id"]}]
    _write_output(spark, duplicated)
    before = _store_state(spark)
    assert not _quality_passes(monkeypatch), "El control aceptó un order_id repetido (QR-01)."
    assert _store_state(spark) == before, "La tarea de control escribió en el almacén."


@pytest.mark.parametrize("column", V1_COLUMNS)
def test_quality_check_rejects_null_value(spark, monkeypatch, column):
    """T11: la tarea de control falla si alguno de los siete campos v1 contiene un nulo."""
    _reset_store(spark)
    with_null = [VALID_OUTPUT[0], {k: v for k, v in VALID_OUTPUT[1].items() if k != column}]
    _write_output(spark, with_null, not_null=False)
    before = _store_state(spark)
    assert not _quality_passes(monkeypatch), f"El control aceptó un nulo en {column} (QR-01)."
    assert _store_state(spark) == before, "La tarea de control escribió en el almacén."


def test_quality_check_accepts_valid_output_without_writes(spark, monkeypatch):
    """T12: la tarea de control termina con éxito sobre una salida válida y no escribe nada."""
    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _write_output(spark, VALID_OUTPUT)
    before = _store_state(spark)
    assert _quality_passes(monkeypatch), "El control rechazó una salida válida."
    assert _store_state(spark) == before, "La tarea de control creó o modificó tablas."
    _assert_matches(spark, _published(spark), VALID_OUTPUT)


def test_rerun_with_same_sources_keeps_table(spark, monkeypatch):
    """T09: repetir el Job con los mismos orígenes deja idénticos los campos entregados."""
    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _run_job(monkeypatch)
    first = _published(spark)
    _assert_delivered_matches(spark, first, _all_expected())
    before = _snapshot(first, V1_OUTPUT_COLUMNS)

    _run_job(monkeypatch)
    after = _published(spark)
    _assert_delivered_matches(spark, after, _all_expected())
    assert _snapshot(after, V1_OUTPUT_COLUMNS) == before, (
        "Repetir con los mismos orígenes cambió la salida."
    )


def test_rerun_replaces_rows_not_derived_from_sources(spark, monkeypatch):
    """T09: la corrida reescribe la tabla entera y elimina filas previas que ya no derivan."""
    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _write_output(spark, STALE_OUTPUT)
    _run_job(monkeypatch)
    _assert_delivered_matches(spark, _published(spark), _all_expected())

    scenario = _scenario("edge-customer-key-normalization")
    _replace_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    _run_job(monkeypatch)
    _assert_delivered_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])


def test_output_contract(spark, monkeypatch):
    """T13: campos v1, nulabilidad, formato Delta, clave única y sin tablas no declaradas."""
    from pyspark.sql import functions as sf

    _prepare_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _run_job(monkeypatch)
    published = _published(spark)
    _assert_output_types(published, V1_OUTPUT_COLUMNS, exact=False)

    nullability = {
        field.name: field.nullable for field in published.schema.fields if field.name in V1_COLUMNS
    }
    assert nullability == {column["name"]: column["nullable"] for column in V1_OUTPUT_COLUMNS}

    detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.{TARGET_TABLE}").collect()[0]
    assert detail["format"] == "delta"

    assert published.groupBy(*KEY).count().where(sf.col("count") > 1).count() == 0
    assert published.count() == published.select(*KEY).distinct().count()
    assert published.count() == len(_all_inputs("orders")), "No hay una fila por pedido."
    _assert_delivered_matches(spark, published, _all_expected())

    present = set(_store_state(spark)[0])
    assert TARGET_TABLE in present
    assert present <= DECLARED_TABLES, "La unidad creó tablas no declaradas."


# --- Conducta pendiente de la v2: is_active_customer (TR-07), TR-06 y LG-01 ---------------------


def test_active_and_inactive_customers_then_second_run(spark, monkeypatch):
    """T02 y T08: activo frente a inactivo; la segunda corrida reemplaza la salida (TR-06)."""
    from pyspark.sql import functions as sf

    scenario = _scenario("nominal-active-and-inactive-customers")
    orders, customers = scenario["inputs"]["orders"], scenario["inputs"]["customers"]
    _prepare_sources(spark, orders, customers)
    _run_job(monkeypatch)
    _assert_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])

    # Segunda corrida: se retira EO-1202, EO-1201 cambia de estado y hora y su cliente pasa a
    # inactivo, y llega el pedido nuevo EO-1203 de un cliente activo.
    (modified,) = [row for row in orders if row["order_id"] == "EO-1201"]
    (modified_customer,) = [row for row in customers if row["customer_id"] == "CU-121"]
    kept_customers = [row for row in customers if row["customer_id"] != "CU-121"]
    second_orders = [
        {**modified, "order_status": "DELIVERED", "updated_at": "2026-12-16T00:20:00+01:00"},
        {
            "order_id": "EO-1203",
            "customer_id": "CU-123",
            "order_date": "2026-12-16",
            "order_status": "PENDING",
            "net_amount_usd": "47.00",
            "updated_at": "2026-12-16T08:00:00Z",
        },
    ]
    second_customers = [
        {**modified_customer, "is_active": False, "updated_at": "2026-12-15T12:00:00Z"},
        *kept_customers,
        {
            "customer_id": "CU-123",
            "customer_name": "Cliente Nuevo",
            "customer_segment": "RETAIL",
            "country_code": "ES",
            "is_active": True,
            "updated_at": "2026-12-14T09:00:00Z",
        },
    ]
    second_expected = [
        {
            "order_id": "EO-1201",
            "customer_id": "CU-121",
            "order_date": "2026-12-15",
            "order_status": "DELIVERED",
            "net_amount_usd": "45.00",
            "is_known_customer": True,
            "updated_at": "2026-12-15T23:20:00Z",
            "is_active_customer": False,
        },
        {
            "order_id": "EO-1203",
            "customer_id": "CU-123",
            "order_date": "2026-12-16",
            "order_status": "PENDING",
            "net_amount_usd": "47.00",
            "is_known_customer": True,
            "updated_at": "2026-12-16T08:00:00Z",
            "is_active_customer": True,
        },
    ]
    _replace_sources(spark, second_orders, second_customers)
    _run_job(monkeypatch)
    published = _published(spark)
    _assert_matches(spark, published, second_expected)
    assert published.where(sf.col("order_id") == "EO-1202").count() == 0, (
        "El pedido retirado sigue publicado tras la segunda corrida."
    )
    assert published.where(sf.col("order_id") == "EO-1201").count() == 1, (
        "El pedido modificado no aparece exactamente una vez."
    )


def test_active_match_after_normalization_published_once(spark, monkeypatch):
    """T03 y T14: main() llama una sola vez a publish_output con la salida tipada del contrato."""
    from pyspark.sql import SparkSession

    scenario = _scenario("edge-active-match-only-after-normalization")
    _prepare_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    calls = []

    def _record(*call_args, **call_kwargs):
        calls.append([*call_args, *call_kwargs.values()])

    module = _load(monkeypatch, TRANSFORM_MODULE)
    monkeypatch.setattr(module, "publish_output", _record, raising=False)
    module.main()

    assert len(calls) == 1, "main() no llamó exactamente una vez a publish_output (LG-01)."
    (call,) = calls
    assert len(call) == 4, "publish_output no recibió (spark, args, nombre, df)."
    session, arguments, name, frame = call
    assert isinstance(session, SparkSession)
    assert getattr(arguments, "catalog", None) == CATALOG
    assert name == TARGET_TABLE, "publish_output no recibió el nombre literal de la salida."
    _assert_matches(spark, frame, scenario["expected"][TARGET_TABLE])
    assert not spark.catalog.tableExists(TARGET_TABLE), "main() escribió fuera de publish_output."


def test_contradictory_states_replace_existing_output_in_one_commit(spark, monkeypatch):
    """T04, T15 y T09: con el mismo esquema, cada corrida reemplaza la salida en un commit."""
    scenario = _scenario("duplicates-contradictory-active-states")
    expected = scenario["expected"][TARGET_TABLE]
    _prepare_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    _write_output(spark, STALE_OUTPUT)
    before = _latest_version(spark)

    _run_job(monkeypatch)
    published = _published(spark)
    _assert_matches(spark, published, expected)
    _assert_contract_schema(published)
    assert _latest_version(spark) == before + 1, (
        "Reemplazar una salida con el mismo esquema no ocurrió en un solo commit (LG-01)."
    )
    first = _snapshot(published)

    _run_job(monkeypatch)
    again = _published(spark)
    _assert_matches(spark, again, expected)
    assert _latest_version(spark) == before + 2, "La repetición no ocurrió en un solo commit."
    assert _snapshot(again) == first, "Repetir con los mismos orígenes cambió la salida (TR-05)."


def test_null_active_states_migrate_v1_output(spark, monkeypatch):
    """T05, T16, T01, T13, T11 y T12: migración desde la v1, contrato y control de calidad."""
    from pyspark.sql import functions as sf

    scenario = _scenario("nulls-null-active-states")
    _prepare_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    _write_output(spark, STALE_OUTPUT, columns=V1_OUTPUT_COLUMNS)
    before = _latest_version(spark)

    # Migración: salida v1 de siete columnas con datos hacia el esquema de ocho columnas.
    _run_task(monkeypatch, TRANSFORM_MODULE)
    published = _published(spark)
    _assert_matches(spark, published, scenario["expected"][TARGET_TABLE])
    _assert_contract_schema(published)
    latest = _latest_version(spark)
    empty_window = [
        version
        for version in range(before + 1, latest)
        if _version(spark, version).columns == list(COLUMNS)
        and _version(spark, version).count() == 0
    ]
    assert empty_window, "La migración no publicó con DDL explícito una versión vacía (LG-01)."

    # Todos los escenarios juntos: los catorce entregados con is_active_customer y los nuevos.
    _replace_sources(spark, _all_inputs("orders"), _all_inputs("customers"))
    _run_task(monkeypatch, TRANSFORM_MODULE)
    published = _published(spark)
    _assert_contract_schema(published)
    _assert_matches(spark, published, _all_expected())
    assert published.count() == len(_all_inputs("orders")), "No hay una fila por pedido."
    assert published.count() == published.select(*KEY).distinct().count()
    detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.{TARGET_TABLE}").collect()[0]
    assert detail["format"] == "delta"
    assert set(_store_state(spark)[0]) <= DECLARED_TABLES, "La unidad creó tablas no declaradas."

    # Control de calidad sobre la salida de ocho columnas: acepta la válida y rechaza un nulo en
    # is_active_customer, sin escribir en ningún caso.
    before_check = _store_state(spark)
    assert _quality_passes(monkeypatch), "El control rechazó la salida válida de ocho columnas."
    assert _store_state(spark) == before_check, "La tarea de control creó o modificó tablas."
    rows = scenario["expected"][TARGET_TABLE]
    _write_output(
        spark,
        [rows[0], {k: v for k, v in rows[1].items() if k != ACTIVE_COLUMN}],
        not_null=False,
    )
    assert _published(spark).where(sf.col(ACTIVE_COLUMN).isNull()).count() == 1
    before_check = _store_state(spark)
    assert not _quality_passes(monkeypatch), "El control aceptó un nulo en is_active_customer."
    assert _store_state(spark) == before_check, "La tarea de control escribió en el almacén."


def test_discarded_active_record_restores_failed_migration(spark, monkeypatch):
    """T06 y T17: si falla la carga de la migración se restaura la salida anterior."""
    scenario = _scenario("rejection-discarded-active-record-not-counted")
    orders, customers = scenario["inputs"]["orders"], scenario["inputs"]["customers"]
    # Pedido sintético sin order_status: la carga de la salida no nula falla durante la migración.
    broken = {
        "order_id": "EO-5199",
        "customer_id": "CU-511",
        "order_date": "2026-12-19",
        "net_amount_usd": "83.00",
        "updated_at": "2026-12-19T12:20:00Z",
    }
    _prepare_sources(spark, [*orders, broken], customers)
    _write_output(spark, STALE_OUTPUT, columns=V1_OUTPUT_COLUMNS)
    schema_before = _table_schema(_published(spark))
    rows_before = _table_rows(_published(spark))
    assert rows_before, "La salida previa debe tener datos."

    assert not _task_succeeds(monkeypatch, TRANSFORM_MODULE), (
        "La corrida terminó con éxito aunque falló la escritura de la salida."
    )
    restored = _published(spark)
    assert _table_schema(restored) == schema_before, "No se restauró el esquema anterior (LG-01)."
    assert _table_rows(restored) == rows_before, "No se restauraron los datos anteriores (LG-01)."

    _replace_sources(spark, orders, customers)
    _run_job(monkeypatch)
    _assert_matches(spark, _published(spark), scenario["expected"][TARGET_TABLE])


def test_active_not_latest_record_from_foreign_session_timezone(spark, monkeypatch):
    """T07 y T18: cada punto de entrada fija UTC aunque la sesión llegue en otra zona."""
    from pyspark.sql import functions as sf

    scenario = _scenario("temporal-utc-active-not-latest-record")
    (expected,) = scenario["expected"][TARGET_TABLE]
    _prepare_sources(spark, scenario["inputs"]["orders"], scenario["inputs"]["customers"])
    try:
        for module_name in TASK_MODULES:
            spark.conf.set(TIMEZONE_KEY, FOREIGN_TIMEZONE)
            _run_task(monkeypatch, module_name)
            assert spark.conf.get(TIMEZONE_KEY) == "UTC", f"{module_name} no fijó la sesión en UTC."
    finally:
        spark.conf.set(TIMEZONE_KEY, "UTC")

    published = _published(spark)
    _assert_matches(spark, published, scenario["expected"][TARGET_TABLE])
    (row,) = published.select(
        sf.date_format("updated_at", TIMESTAMP_FORMAT).alias("instant"),
        sf.to_date("updated_at").alias("utc_day"),
        "order_date",
    ).collect()
    assert row["instant"] == expected["updated_at"], "updated_at no es el mismo instante en UTC."
    assert row["order_date"] == date.fromisoformat(expected["order_date"])
    assert row["utc_day"] == date.fromisoformat(expected["updated_at"][:10])
    assert row["utc_day"] != row["order_date"], "El instante del pedido debe cruzar la medianoche."
