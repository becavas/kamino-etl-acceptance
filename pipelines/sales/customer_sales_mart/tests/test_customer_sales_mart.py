"""Pruebas conductuales de gold.dim_customer y gold.fact_sales según los contratos de la PR 1."""

import importlib
import sys
import tomllib
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from urllib.parse import unquote, urlparse

import pytest
import yaml

UNIT_DIR = Path(__file__).resolve().parents[1]
ETL_ROOT = UNIT_DIR.parents[2]
PACKAGE_MODULE = "pipelines.sales.customer_sales_mart"
CATALOG = "spark_catalog"
DIM_TABLE = "gold.dim_customer"
FACT_TABLE = "gold.fact_sales"
DIM_TASK = "build_dim_customer"
FACT_TASK = "build_fact_sales"
JOB_FILE = ETL_ROOT / "resources" / "customer-sales-mart.job.yml"
TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"

SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))
PACKAGE = tomllib.loads((UNIT_DIR / "package.toml").read_text(encoding="utf-8"))
SOURCES = {item["id"]: item for item in PACKAGE["sources"]}
SOURCE_TABLES = {source_id: item["table"] for source_id, item in SOURCES.items()}
OUTPUTS = {item["table"]: item for item in PACKAGE["outputs"]}
DECLARED_TABLES = {*SOURCE_TABLES.values(), *OUTPUTS}
SCENARIO_IDS = [item["id"] for item in SCENARIOS["scenarios"]]


def _module_of(task):
    """Nombre importable del punto de entrada de una tarea del contrato."""
    return f"{PACKAGE_MODULE}.{task['entrypoint'].removesuffix('.py').replace('/', '.')}"


def _ordered_tasks():
    """Claves de las tareas del contrato en orden de dependencias (`depends_on`)."""
    pending = {task["task_key"]: task for task in PACKAGE["tasks"]}
    done, ordered = set(), []
    while pending:
        ready = sorted(key for key, task in pending.items() if set(task["depends_on"]) <= done)
        assert ready, "Las dependencias de las tareas del contrato forman un ciclo."
        for key in ready:
            pending.pop(key)
            ordered.append(key)
            done.add(key)
    return ordered


TASKS = {task["task_key"]: task for task in PACKAGE["tasks"]}
TASK_ORDER = _ordered_tasks()
TASK_MODULES = {key: _module_of(task) for key, task in TASKS.items()}

# Datos sintéticos propios de las pruebas de dependencia e idempotencia; sus claves no
# coinciden con las de ningún escenario aprobado.
DEPENDENCY_CUSTOMERS = [
    {
        "customer_id": "CS-901",
        "customer_name": "Nadia Ortiz",
        "customer_segment": "RETAIL",
        "country_code": "ES",
        "is_active": True,
        "updated_at": "2026-12-20T10:00:00Z",
    },
]
DEPENDENCY_ORDERS = [
    {
        "order_id": "SO-9001",
        "customer_id": "CS-901",
        "order_date": "2026-12-21",
        "order_status": "COMPLETED",
        "net_amount_usd": "10.00",
        "is_known_customer": True,
        "updated_at": "2026-12-21T10:00:00Z",
    },
    {
        "order_id": "SO-9002",
        "customer_id": "CS-902",
        "order_date": "2026-12-21",
        "order_status": "COMPLETED",
        "net_amount_usd": "20.00",
        "is_known_customer": False,
        "updated_at": "2026-12-21T11:00:00Z",
    },
]
DEPENDENCY_DIM = [
    {
        "customer_id": "CS-901",
        "customer_name": "Nadia Ortiz",
        "customer_segment": "RETAIL",
        "country_code": "ES",
        "is_active": True,
        "updated_at": "2026-12-20T10:00:00Z",
    },
]
# Dimensión sustituida entre las dos tareas: el hecho debe tomar estos valores.
REPLACED_DIM = [{**DEPENDENCY_DIM[0], "customer_segment": "PREMIUM", "country_code": "FR"}]
# Clientes que bronze.customers contiene al lanzar la segunda tarea; no deben influir en el hecho.
LATE_CUSTOMERS = [
    {**DEPENDENCY_CUSTOMERS[0], "customer_segment": "WHOLESALE", "country_code": "MX"},
    {
        "customer_id": "CS-902",
        "customer_name": "Omar Rey",
        "customer_segment": "WHOLESALE",
        "country_code": "MX",
        "is_active": True,
        "updated_at": "2026-12-20T11:00:00Z",
    },
]
DEPENDENCY_FACT = [
    {
        "order_id": "SO-9001",
        "customer_id": "CS-901",
        "customer_segment": "PREMIUM",
        "country_code": "FR",
        "order_date": "2026-12-21",
        "net_amount_usd": "10.00",
        "updated_at": "2026-12-21T10:00:00Z",
    },
]
STALE_OUTPUTS = {
    DIM_TABLE: [
        {
            "customer_id": "CS-991",
            "customer_name": "Fila Antigua",
            "customer_segment": "RETAIL",
            "country_code": "ES",
            "is_active": True,
            "updated_at": "2026-10-01T10:00:00Z",
        },
    ],
    FACT_TABLE: [
        {
            "order_id": "SO-9901",
            "customer_id": "CS-991",
            "customer_segment": "RETAIL",
            "country_code": "ES",
            "order_date": "2026-10-02",
            "net_amount_usd": "99.99",
            "updated_at": "2026-10-02T10:00:00Z",
        },
    ],
}


def _scenario(scenario_id):
    (item,) = [item for item in SCENARIOS["scenarios"] if item["id"] == scenario_id]
    return item


def _all_inputs(source_id):
    """Filas de un origen de todos los escenarios, como el expediente de aceptación de DEV."""
    return [row for scenario in SCENARIOS["scenarios"] for row in scenario["inputs"][source_id]]


def _all_expected(table):
    """Respuesta esperada de todos los escenarios juntos; sus claves son exclusivas."""
    return [row for scenario in SCENARIOS["scenarios"] for row in scenario["expected"][table]]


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
    """Elimina orígenes y salidas para aislar cada prueba."""
    for database in sorted({table.split(".")[0] for table in DECLARED_TABLES}):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    for table in sorted(DECLARED_TABLES):
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{table}")


def _write_source(spark, source_id, records):
    """Recrea un origen como tabla Delta tipada según el contrato."""
    frame = _typed_frame(spark, records, SOURCES[source_id]["columns"])
    frame.write.format("delta").mode("overwrite").saveAsTable(
        f"{CATALOG}.{SOURCE_TABLES[source_id]}"
    )


def _prepare_sources(spark, customers, orders):
    """Deja bronze.customers y silver.enriched_orders con las filas indicadas."""
    _reset_store(spark)
    _write_source(spark, "bronze_customers", customers)
    _write_source(spark, "enriched_orders", orders)


def _write_output(spark, table, records):
    """Escribe directamente una salida con su esquema declarado, como otra corrida."""
    definition = ", ".join(
        f"{column['name']} {column['data_type']} NOT NULL" for column in OUTPUTS[table]["columns"]
    )
    spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{table}")
    spark.sql(f"CREATE TABLE {CATALOG}.{table} ({definition}) USING DELTA")
    if records:
        _typed_frame(spark, records, OUTPUTS[table]["columns"]).write.insertInto(
            f"{CATALOG}.{table}"
        )


def _run_task(monkeypatch, task_key):
    """Importa de nuevo la entrada de una tarea y llama a `main()` con los argumentos del Job."""
    module_name = TASK_MODULES[task_key]
    script = Path(TASKS[task_key]["entrypoint"]).name
    monkeypatch.setattr(sys, "argv", [script, "--catalog", CATALOG])
    for name in TASK_MODULES.values():
        sys.modules.pop(name, None)
    module = importlib.import_module(module_name)
    try:
        module.main()
    except SystemExit as exit_signal:
        assert exit_signal.code in (0, None), "La tarea terminó con un código distinto de cero."


def _run_job(monkeypatch):
    """Ejecuta todas las tareas del Job en el orden de dependencias del contrato."""
    for task_key in TASK_ORDER:
        _run_task(monkeypatch, task_key)


def _published(spark, table):
    """Lee una salida publicada en el catálogo local."""
    assert spark.catalog.tableExists(table), f"No se publicó {table}."
    return spark.table(f"{CATALOG}.{table}")


def _columns(table):
    return tuple(column["name"] for column in OUTPUTS[table]["columns"])


def _assert_output_types(frame, table):
    """Comprueba nombres, orden y tipos de las columnas declaradas en package.toml."""
    observed = [(field.name, field.dataType.simpleString()) for field in frame.schema.fields]
    declared = [
        (column["name"], column["data_type"].lower()) for column in OUTPUTS[table]["columns"]
    ]
    assert observed == declared, f"Columnas o tipos de {table} distintos del contrato."


def _utc_epoch(text):
    """Segundos Unix de una marca ISO 8601 que el oráculo escribe en UTC explícito."""
    moment = datetime.fromisoformat(text)
    assert moment.utcoffset() is not None and moment.utcoffset().total_seconds() == 0
    return int(moment.timestamp())


def _snapshot(frame, table):
    """Filas publicadas ordenadas por instante UTC y clave, con horas en segundos Unix."""
    from pyspark.sql import functions as sf

    columns = OUTPUTS[table]["columns"]
    key = OUTPUTS[table]["primary_key"]
    projections = [
        sf.unix_timestamp(column["name"]).alias(column["name"])
        if column["data_type"] == "TIMESTAMP"
        else sf.col(column["name"])
        for column in columns
    ]
    rows = frame.select(*projections).collect()
    values = [tuple(row[column["name"]] for column in columns) for row in rows]
    return _sorted_snapshot(values, table, key)


def _oracle_snapshot(records, table):
    """Mismo formato que `_snapshot`, calculado en Python a partir del oráculo."""
    converters = {
        "TIMESTAMP": _utc_epoch,
        "DATE": date.fromisoformat,
    }
    columns = OUTPUTS[table]["columns"]
    values = []
    for record in records:
        row = []
        for column in columns:
            value, data_type = record[column["name"]], column["data_type"]
            if data_type.startswith("DECIMAL"):
                row.append(Decimal(value))
            else:
                row.append(converters.get(data_type, lambda item: item)(value))
        values.append(tuple(row))
    return _sorted_snapshot(values, table, OUTPUTS[table]["primary_key"])


def _sorted_snapshot(values, table, key):
    names = list(_columns(table))
    (moment,) = [
        index
        for index, column in enumerate(OUTPUTS[table]["columns"])
        if column["name"] == "updated_at"
    ]
    positions = [names.index(column) for column in key]
    return sorted(values, key=lambda row: (row[moment], *(row[position] for position in positions)))


def _assert_matches(spark, published, table, records):
    """Tipos, EXCEPT ALL bidireccional, multiplicidad, nulidad, clave única y orden UTC."""
    from pyspark.sql import functions as sf

    columns = _columns(table)
    _assert_output_types(published, table)
    observed = published.select(*columns)
    expected = _typed_frame(spark, records, OUTPUTS[table]["columns"])
    no_nulls = sf.greatest(*[sf.col(column).isNull().cast("int") for column in columns]) == 0
    assert expected.where(~no_nulls).count() == 0, "El oráculo no se pudo tipar sin nulos."
    assert observed.exceptAll(expected).count() == 0, f"{table} contiene filas sobrantes."
    assert expected.exceptAll(observed).count() == 0, f"A {table} le faltan filas del oráculo."
    assert observed.count() == len(records), f"La multiplicidad de {table} no es la esperada."

    key = OUTPUTS[table]["primary_key"]
    duplicated = observed.groupBy(*key).count().where(sf.col("count") > 1).count()
    assert duplicated == 0, f"La clave {key} no es única en {table}."
    assert observed.where(~no_nulls).count() == 0, f"{table} contiene nulos obligatorios."
    assert _snapshot(observed, table) == _oracle_snapshot(records, table), (
        f"Los valores o el orden de instantes UTC de {table} no coinciden con el oráculo."
    )


def _assert_fact_uses_dimension(spark):
    """Cada venta usa customer_segment y country_code de la dimensión publicada."""
    keys = ["customer_id", "customer_segment", "country_code"]
    fact = _published(spark, FACT_TABLE).select(*keys)
    dim = _published(spark, DIM_TABLE).select(*keys)
    orphans = fact.join(dim, keys, "left_anti").count()
    assert orphans == 0, "Hay ventas cuyo cliente, segmento o país no está en la dimensión."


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


def _run_scenario(spark, monkeypatch, scenario_id):
    scenario = _scenario(scenario_id)
    _prepare_sources(
        spark, scenario["inputs"]["bronze_customers"], scenario["inputs"]["enriched_orders"]
    )
    _run_job(monkeypatch)
    return scenario


@pytest.mark.parametrize("scenario_id", SCENARIO_IDS)
def test_dim_customer_scenario(spark, monkeypatch, scenario_id):
    """T01-T16: gold.dim_customer coincide con el oráculo de cada escenario aprobado."""
    scenario = _run_scenario(spark, monkeypatch, scenario_id)
    _assert_matches(spark, _published(spark, DIM_TABLE), DIM_TABLE, scenario["expected"][DIM_TABLE])


@pytest.mark.parametrize("scenario_id", SCENARIO_IDS)
def test_fact_sales_scenario(spark, monkeypatch, scenario_id):
    """T01-T16: gold.fact_sales coincide con el oráculo y usa la dimensión de la corrida."""
    scenario = _run_scenario(spark, monkeypatch, scenario_id)
    _assert_matches(
        spark, _published(spark, FACT_TABLE), FACT_TABLE, scenario["expected"][FACT_TABLE]
    )
    _assert_fact_uses_dimension(spark)


def test_fact_task_reads_dimension_produced_by_first_task(spark, monkeypatch):
    """T17: build_fact_sales lee gold.dim_customer escrita antes y no recalcula desde bronze."""
    assert TASKS[FACT_TASK]["depends_on"] == [DIM_TASK]
    assert TASKS[DIM_TASK]["outputs"] == [DIM_TABLE]
    assert TASKS[FACT_TASK]["outputs"] == [FACT_TABLE]
    assert TASK_ORDER.index(DIM_TASK) < TASK_ORDER.index(FACT_TASK)
    job_tasks = {
        task["task_key"]: task
        for job in yaml.safe_load(JOB_FILE.read_text(encoding="utf-8"))["resources"][
            "jobs"
        ].values()
        for task in job["tasks"]
    }
    assert [item["task_key"] for item in job_tasks[FACT_TASK].get("depends_on", [])] == [
        DIM_TASK
    ], "En el Job, la tarea del hecho no depende de la de la dimensión."

    _prepare_sources(spark, DEPENDENCY_CUSTOMERS, DEPENDENCY_ORDERS)
    _run_task(monkeypatch, DIM_TASK)
    _assert_matches(spark, _published(spark, DIM_TABLE), DIM_TABLE, DEPENDENCY_DIM)
    assert not spark.catalog.tableExists(FACT_TABLE), "La tarea de la dimensión escribió el hecho."

    # Entre tareas cambian la dimensión publicada y bronze.customers: solo debe contar la primera.
    _write_output(spark, DIM_TABLE, REPLACED_DIM)
    _write_source(spark, "bronze_customers", LATE_CUSTOMERS)
    _run_task(monkeypatch, FACT_TASK)
    _assert_matches(spark, _published(spark, FACT_TABLE), FACT_TABLE, DEPENDENCY_FACT)
    _assert_matches(spark, _published(spark, DIM_TABLE), DIM_TABLE, REPLACED_DIM)


def test_rerun_with_same_sources_keeps_tables(spark, monkeypatch):
    """T18: repetir las dos tareas con los mismos orígenes deja ambas salidas idénticas."""
    _prepare_sources(spark, _all_inputs("bronze_customers"), _all_inputs("enriched_orders"))
    _run_job(monkeypatch)
    before = {}
    for table in OUTPUTS:
        published = _published(spark, table)
        _assert_matches(spark, published, table, _all_expected(table))
        before[table] = _snapshot(published, table)

    _run_job(monkeypatch)
    for table in OUTPUTS:
        published = _published(spark, table)
        _assert_matches(spark, published, table, _all_expected(table))
        assert _snapshot(published, table) == before[table], f"Repetir cambió {table}."


def test_rerun_replaces_rows_not_derived_from_sources(spark, monkeypatch):
    """T18: cada corrida reescribe las dos salidas enteras y elimina filas previas ajenas."""
    _prepare_sources(spark, _all_inputs("bronze_customers"), _all_inputs("enriched_orders"))
    for table, records in STALE_OUTPUTS.items():
        _write_output(spark, table, records)
    _run_job(monkeypatch)
    for table in OUTPUTS:
        _assert_matches(spark, _published(spark, table), table, _all_expected(table))

    scenario = _scenario("duplicates-latest-customer-version-wins")
    _write_source(spark, "bronze_customers", scenario["inputs"]["bronze_customers"])
    _write_source(spark, "enriched_orders", scenario["inputs"]["enriched_orders"])
    _run_job(monkeypatch)
    for table in OUTPUTS:
        _assert_matches(spark, _published(spark, table), table, scenario["expected"][table])


def test_output_contract(spark, monkeypatch):
    """T19: esquema, nulabilidad, formato Delta, claves únicas y ausencia de tablas ajenas."""
    from pyspark.sql import functions as sf

    _prepare_sources(spark, _all_inputs("bronze_customers"), _all_inputs("enriched_orders"))
    _run_job(monkeypatch)
    for table, output in OUTPUTS.items():
        published = _published(spark, table)
        _assert_output_types(published, table)
        nullability = {field.name: field.nullable for field in published.schema.fields}
        declared = {column["name"]: column["nullable"] for column in output["columns"]}
        assert nullability == declared, f"La nulabilidad de {table} difiere del contrato."

        detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.{table}").collect()[0]
        assert detail["format"] == "delta", f"{table} no se publicó en formato Delta."

        key = output["primary_key"]
        assert published.groupBy(*key).count().where(sf.col("count") > 1).count() == 0
        assert published.count() == published.select(*key).distinct().count()
        _assert_matches(spark, published, table, _all_expected(table))
    _assert_fact_uses_dimension(spark)

    present = set(_store_state(spark)[0])
    assert set(OUTPUTS) <= present
    assert present <= DECLARED_TABLES, "La unidad creó tablas no declaradas."
