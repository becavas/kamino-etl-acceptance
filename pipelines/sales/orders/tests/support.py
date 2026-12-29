"""Utilidades de las pruebas de sales/orders derivadas de los contratos aprobados."""

import csv
import importlib
import io
import re
import sys
import tomllib
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as sf

UNIT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = UNIT_DIR.parents[2]
PACKAGE = tomllib.loads((UNIT_DIR / "package.toml").read_text(encoding="utf-8"))
SCENARIOS = tomllib.loads((UNIT_DIR / "data-scenarios.toml").read_text(encoding="utf-8"))

# El Job recibe el catálogo por parámetro; en local es el catálogo de sesión con Delta.
CATALOG = "spark_catalog"
# LG-04@1: la sesión arranca en una zona distinta de UTC antes de cada punto de entrada.
NON_UTC_ZONE = "America/Bogota"

SOURCE = next(item for item in PACKAGE["sources"] if item.get("kind") == "volume")
OUTPUT = next(item for item in PACKAGE["outputs"] if item["table"] == "bronze.orders")
STAGING_TABLE = OUTPUT["table"] + "__staging"


def _contract_columns(names):
    """Columnas del contrato vigente con esos nombres, en orden; los cambios son aditivos."""
    columns = [column for column in OUTPUT["columns"] if column["name"] in names]
    if [column["name"] for column in columns] != list(names):
        raise ValueError("El contrato vigente no conserva las columnas entregadas de la salida.")
    return columns


# Columnas de bronze.orders en el contrato entregado antes de update-orders-v3. Los cambios son
# solo aditivos, así que sus tipos y nulidad son los del contrato vigente.
V2_COLUMN_NAMES = (
    "order_id",
    "customer_id",
    "order_date",
    "order_status",
    "net_amount_usd",
    "updated_at",
)
V2_COLUMNS = _contract_columns(V2_COLUMN_NAMES)
# Columnas del contrato entregado antes de update-orders-v4 (versión 3, con TR-06).
DELIVERED_COLUMN_NAMES = (*V2_COLUMN_NAMES, "order_status_group")
DELIVERED_COLUMNS = _contract_columns(DELIVERED_COLUMN_NAMES)


def _entrypoint_modules():
    """Devuelve (módulo, ruta) de cada tarea en el orden de dependencias del contrato."""
    pending = {task["task_key"]: task for task in PACKAGE["tasks"]}
    ordered = []
    done = set()
    while pending:
        ready = sorted(key for key, task in pending.items() if set(task["depends_on"]) <= done)
        if not ready:
            raise ValueError("Las dependencias de las tareas forman un ciclo.")
        for key in ready:
            entrypoint = pending.pop(key)["entrypoint"]
            module = ".".join(
                [
                    "pipelines",
                    PACKAGE["domain"],
                    PACKAGE["unit"],
                    *Path(entrypoint).with_suffix("").parts,
                ]
            )
            ordered.append((module, entrypoint))
            done.add(key)
    return tuple(ordered)


ENTRYPOINTS = _entrypoint_modules()
SOURCE_PACKAGE = f"pipelines.{PACKAGE['domain']}.{PACKAGE['unit']}.src"


def scenario(scenario_id):
    """Devuelve el escenario aprobado con ese identificador."""
    return next(item for item in SCENARIOS["scenarios"] if item["id"] == scenario_id)


def scenarios_of_batch(number):
    """Devuelve, en orden, los escenarios de un lote de aceptación."""
    return [item for item in SCENARIOS["scenarios"] if item.get("acceptance_batch", 1) == number]


def render_csv(rows):
    """Escribe filas sintéticas como CSV con la cabecera y el nulo del contrato del origen."""
    columns = [column["name"] for column in SOURCE["columns"]]
    options = SOURCE["csv_options"]
    buffer = io.StringIO(newline="")
    writer = csv.writer(
        buffer,
        delimiter=options["delimiter"],
        quotechar='"',
        doublequote=True,
        lineterminator="\n",
    )
    writer.writerow(columns)
    for row in rows:
        writer.writerow([row.get(column, options["null_value"]) for column in columns])
    return buffer.getvalue().encode("utf-8")


def physical_name(table):
    """Nombre físico de una tabla lógica con `--dossier-schema none`."""
    return f"{CATALOG}.{table}"


class JobRunner:
    """Prepara el volumen local y ejecuta los puntos de entrada como lo hace el Job."""

    def __init__(self, spark, volume_root, monkeypatch):
        """Guarda la sesión, la raíz del volumen y el parche de `sys.argv`."""
        self.spark = spark
        self.volume_root = volume_root
        self.monkeypatch = monkeypatch
        self.folder = volume_root / SOURCE["id"]
        self.folder.mkdir(parents=True, exist_ok=True)

    def add_file(self, name, rows):
        """Deja un archivo CSV nuevo en la carpeta del origen."""
        (self.folder / name).write_bytes(render_csv(rows))

    def run(self):
        """Ejecuta `main()` de cada punto de entrada con los argumentos del Job."""
        self.spark.conf.set("spark.sql.session.timeZone", NON_UTC_ZONE)
        for module_name, entrypoint in ENTRYPOINTS:
            self.monkeypatch.setattr(
                sys,
                "argv",
                [
                    entrypoint,
                    "--catalog",
                    CATALOG,
                    "--dossier-schema",
                    "none",
                    "--volume-root",
                    str(self.volume_root),
                ],
            )
            for loaded in [
                name
                for name in sys.modules
                if name == SOURCE_PACKAGE or name.startswith(SOURCE_PACKAGE + ".")
            ]:
                del sys.modules[loaded]
            importlib.import_module(module_name).main()

    def publish_delivered(self, rows, columns):
        """Crea la salida con el DDL de un contrato entregado y la puebla con filas históricas."""
        target = physical_name(OUTPUT["table"])
        self.spark.sql(f"CREATE TABLE {target} ({column_ddl(columns)}) USING DELTA")
        expected_frame(self.spark, rows, columns).write.insertInto(target)

    def output(self):
        """Lee la salida publicada."""
        return self.spark.table(physical_name(OUTPUT["table"]))


# LG-05@1: `migrate_output` termina con `ALTER TABLE ... ALTER COLUMN ... SET NOT NULL`. Spark 4.0.0
# con Delta Lake 4.0.0 local rechaza pasar a NOT NULL una columna existente, aunque Databricks lo
# admite. Solo en las pruebas de migración se sustituye esa sentencia por su efecto observable.
SET_NOT_NULL = re.compile(
    r"\s*ALTER\s+TABLE\s+(\S+)\s+(?:ALTER|CHANGE)\s+(?:COLUMN\s+)?`?([A-Za-z0-9_]+)`?"
    r"\s+SET\s+NOT\s+NULL\s*",
    re.IGNORECASE,
)


class LocalSetNotNull:
    """Aplica localmente `SET NOT NULL` sobre una tabla Delta y deja pasar el resto del SQL."""

    def __init__(self, monkeypatch):
        """Envuelve `SparkSession.sql` mientras dura la prueba."""
        self.applied = []
        original = SparkSession.sql

        def sql(session, sql_query, *args, **kwargs):
            match = SET_NOT_NULL.fullmatch(sql_query) if isinstance(sql_query, str) else None
            if match is None:
                return original(session, sql_query, *args, **kwargs)
            return self._set_not_null(session, original, *match.groups())

        monkeypatch.setattr(SparkSession, "sql", sql)

    def _set_not_null(self, session, original, target, column):
        """Falla si hay nulos; si no, recrea la tabla con la columna NOT NULL y las mismas filas."""
        table = session.table(target)
        if table.where(sf.col(column).isNull()).take(1):
            raise ValueError(f"SET NOT NULL rechazado: {column} contiene nulos.")
        fields = table.schema.fields
        if column not in [field.name for field in fields]:
            raise ValueError(f"SET NOT NULL sobre una columna inexistente: {column}.")
        ddl = ", ".join(
            f"`{field.name}` {field.dataType.simpleString()}"
            + ("" if field.nullable and field.name != column else " NOT NULL")
            for field in fields
        )
        properties = original(session, f"DESCRIBE DETAIL {target}").first()["properties"] or {}
        options = ", ".join(f"'{key}' = '{value}'" for key, value in sorted(properties.items()))
        snapshot = table.localCheckpoint(eager=True)
        original(
            session,
            f"REPLACE TABLE {target} ({ddl}) USING DELTA"
            + (f" TBLPROPERTIES ({options})" if options else ""),
        )
        snapshot.select(*[field.name for field in fields]).write.insertInto(target)
        self.applied.append(column)
        return original(session, f"DESCRIBE DETAIL {target}")


def _normalize_type(data_type):
    return "".join(data_type.upper().split())


def _expected_value(value, data_type):
    kind = _normalize_type(data_type)
    if value is None:
        return None
    if kind == "STRING":
        return value
    if kind == "BOOLEAN":
        if not isinstance(value, bool):
            raise ValueError("Un valor BOOLEAN esperado debe ser true o false.")
        return value
    if kind == "DATE":
        return date.fromisoformat(value)
    if kind == "TIMESTAMP":
        return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)
    if re.fullmatch(r"DECIMAL\(\d+,\d+\)", kind):
        return Decimal(value)
    raise ValueError("Tipo no previsto en el contrato de la salida.")


def column_ddl(columns):
    """Lista de columnas DDL con los tipos y la nulidad del contrato."""
    return ", ".join(
        f"`{column['name']}` {column['data_type']}" + ("" if column["nullable"] else " NOT NULL")
        for column in columns
    )


def expected_frame(spark, rows, columns=None):
    """Construye el DataFrame esperado con los tipos y la nulidad del contrato."""
    columns = OUTPUT["columns"] if columns is None else columns
    values = [
        tuple(_expected_value(row.get(column["name"]), column["data_type"]) for column in columns)
        for row in rows
    ]
    return spark.createDataFrame(values, schema=column_ddl(columns))


def assert_output_contract(actual, columns=None):
    """Comprueba columnas, tipos, nulidad declarada, ausencia de nulos y clave única.

    Sin `columns` exige exactamente las columnas del contrato vigente. Con las columnas
    entregadas (regresión) exige que la salida las conserve con su tipo y nulidad.
    """
    selected = OUTPUT["columns"] if columns is None else columns
    expected = {
        column["name"]: (_normalize_type(column["data_type"]), column["nullable"])
        for column in selected
    }
    observed = {
        field.name: (_normalize_type(field.dataType.simpleString()), field.nullable)
        for field in actual.schema.fields
    }
    names = set(expected) | set(observed) if columns is None else set(expected)
    differing = sorted(name for name in names if expected.get(name) != observed.get(name))
    assert not differing, f"Columnas fuera del contrato de {OUTPUT['table']}: {differing}"
    required = [column["name"] for column in selected if not column["nullable"]]
    nulls = actual.where(
        sf.greatest(*[sf.col(name).isNull().cast("int") for name in required]) == 1
    ).count()
    assert nulls == 0, f"{nulls} filas con nulos en columnas obligatorias"
    key = OUTPUT["primary_key"]
    repeated = actual.groupBy(*key).count().where(sf.col("count") > 1).count()
    assert repeated == 0, f"{repeated} claves {key} repetidas"


def assert_output_matches(runner, expected_rows, columns=None):
    """Compara la salida con las filas esperadas mediante EXCEPT ALL en ambos sentidos.

    Con `columns` proyecta la comparación a esas columnas, por ejemplo las entregadas.
    """
    actual = runner.output()
    assert_output_contract(actual, columns)
    selected = OUTPUT["columns"] if columns is None else columns
    projected = actual.select(*[column["name"] for column in selected])
    expected = expected_frame(runner.spark, expected_rows, selected)
    missing = expected.exceptAll(projected).count()
    extra = projected.exceptAll(expected).count()
    assert (missing, extra) == (0, 0), f"Faltan {missing} filas y sobran {extra}"
