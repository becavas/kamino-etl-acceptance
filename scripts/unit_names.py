"""Genera y valida los bloques de los puntos de entrada ETL y el recurso del bundle."""

import argparse
import ast
import graphlib
import heapq
import itertools
import json
import math
import re
import sys
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    load_document,
    safe_path,
    unit_path,
)

MISSING_MIGRATION = (
    "LG-05: llama a migrate_output desde main() para cada salida cambiada antes del MERGE."
)
REDEFINED_MIGRATION = "LG-05: el código redefine migrate_output u OUTPUT_SCHEMAS."
# Marca de un fragmento que no se puede leer en el código.
UNKNOWN = "§"
FUNCTION = ast.FunctionDef | ast.AsyncFunctionDef
DICT_MUTATORS = {"update", "clear", "pop", "popitem", "setdefault"}

START_MARKER = "# >>> factory:names"
END_MARKER = "# <<< factory:names"
PUBLICATION_START = "# >>> factory:publication"
PUBLICATION_END = "# <<< factory:publication"
INVALID_PUBLICATION = "El bloque de publicación generado fue alterado."
# El runner de `deploy-dev.yml` y `promote-certi.yml` se corta a los 30 minutos (1800 s). En 0.2,
# `deploy_databricks_bundle.py` espera cada corrida este plazo y dos minutos más: caben dos seguidas
# (1440 s) y quedan 6 minutos para preparar, desplegar y verificar.
# La cola (`queue`) hace esperar a la segunda corrida si la primera sigue viva, por ejemplo tras un
# corte de red con reintento; sin cola, Databricks la omite.
# Cambiar estos valores cambia el recurso de las unidades 0.2 ya entregadas: su `update-…` fallaría
# en `ci_pr2`, porque el esqueleto no corre en esos cambios (contratos-piloto-2.md, §13).
# Documentación oficial de Databricks (consultada el 2026-12-24):
# - https://learn.microsoft.com/en-us/azure/databricks/jobs/configure-job
# - https://learn.microsoft.com/en-us/azure/databricks/dev-tools/bundles/resources
JOB_MAX_CONCURRENT_RUNS = 1
JOB_TIMEOUT_SECONDS = 600

ENTRYPOINT_01 = '''"""Entrada de la unidad ETL pendiente de implementación."""

import argparse


def main():
    """Recibe el catálogo físico de ejecución."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True, help="Catálogo físico de ejecución.")
    parser.parse_args()
    raise NotImplementedError("La transformación está pendiente de implementación.")


if __name__ == "__main__":
    main()
'''

_COMMON_FUNCTIONS = '''def parse_arguments():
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
    return _physical(arguments, "out", name)'''

_LOAD_FILES_FUNCTION = '''def load_files(spark, arguments, source_id):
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
            quote=\'"\',
            escape=\'"\',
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
        f"COPY INTO {staging} FROM (SELECT {selected} FROM \'{folder}\') "  # noqa: S608
        "FILEFORMAT = CSV PATTERN = \'*.csv\' "
        "FORMAT_OPTIONS (\'header\' = \'true\', \'inferSchema\' = \'false\', "
        f"\'delimiter\' = \'{CSV_DELIMITER[source_id]}\', "
        """\'quote\' = \'"\', \'escape\' = \'"\', \'encoding\' = \'UTF-8\', """
        f"\'nullValue\' = \'{CSV_NULL_VALUE[source_id]}\') "
        "COPY_OPTIONS (\'mergeSchema\' = \'false\')"
    )
    return staging'''


# Desactivado: el dueño aplazó el ensayo de `noop` en serverless (2026-12-26). Para activarlo, antes
# hay que ejecutar `investigacion/ensayo-serverless-publicacion.py`.
PRECOMPUTE_MIGRATION = False

_PRECOMPUTE_STEP = """    # Calcula todo antes del DDL: si falla, la tabla queda intacta.
    df.select(*types).write.format("noop").mode("overwrite").save()
"""

_PUBLISH_FUNCTION = (
    '''def publish_output(spark, arguments, name, df):
    """Publica el resultado completo en la salida Delta asignada a esta tarea."""
    columns = OUTPUT_SCHEMAS[name]
    types = {column: data_type.lower() for column, data_type, _ in columns}
    target = output_table(arguments, name)
    if any(df.schema[column].dataType.simpleString() != kind for column, kind in types.items()):
        raise ValueError(f"El DataFrame debe tener los tipos del contrato para {name}.")
    ddl = ", ".join(
        f"`{column}` {kind}" + ("" if nullable else " NOT NULL")
        for column, kind, nullable in columns
    )

    if not spark.catalog.tableExists(target):
        spark.sql(f"CREATE TABLE {target} ({ddl}) USING DELTA")  # noqa: S608
        df.select(*types).write.insertInto(target)
        return

    detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
    if detail["format"] != "delta":
        raise ValueError(f"La salida {name} debe ser una tabla Delta.")
    if detail["partitionColumns"]:
        raise ValueError(f"La salida {name} tiene particiones: la fábrica no las admite.")
    current = spark.catalog.listColumns(target)
    current_schema = {(field.name, field.dataType, field.nullable) for field in current}
    expected_schema = {(column, types[column], nullable) for column, _, nullable in columns}
    if current_schema == expected_schema:
        df.select(*(field.name for field in current)).write.insertInto(target, overwrite=True)
        return

'''
    + (_PRECOMPUTE_STEP if PRECOMPUTE_MIGRATION else "")
    + """    previous = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()["version"]
    print(f"LG-01 {name}: versión anterior a la migración: {previous}.", flush=True)
    spark.sql(f"CREATE OR REPLACE TABLE {target} ({ddl}) USING DELTA")  # noqa: S608
    print(f"LG-01 {name}: se abrió la ventana vacía de migración.", flush=True)
    try:
        df.select(*types).write.insertInto(target)
    except Exception:
        latest = spark.sql(f"DESCRIBE HISTORY {target} LIMIT 1").first()["version"]
        if latest == previous + 1:
            spark.sql(f"RESTORE TABLE {target} TO VERSION AS OF {previous}")
            print(f"LG-01 {name}: se restauraron los datos y el esquema anteriores.", flush=True)
        raise
    print(f"LG-01 {name}: finalizó la ventana vacía de migración.", flush=True)"""
)

_MIGRATE_FUNCTION = '''def migrate_output(spark, arguments, name, backfill):
    """Crea la salida o completa una migración aditiva antes del MERGE."""
    columns = OUTPUT_SCHEMAS[name]
    target = output_table(arguments, name)
    expected = {column: (kind.lower(), nullable) for column, kind, nullable in columns}
    if not spark.catalog.tableExists(target):
        ddl = ", ".join(
            f"`{column}` {kind}" + ("" if nullable else " NOT NULL")
            for column, kind, nullable in columns
        )
        spark.sql(f"CREATE TABLE {target} ({ddl}) USING DELTA")  # noqa: S608
        return

    detail = spark.sql(f"DESCRIBE DETAIL {target}").first()
    if detail["format"] != "delta":
        raise ValueError(f"La salida {name} debe ser una tabla Delta.")
    property_name = "factory.pendingBackfill"
    marker = detail["properties"].get(property_name, "")
    pending = set(marker.split(",")) if marker else set()
    current = {
        field.name: (field.dataType, field.nullable) for field in spark.catalog.listColumns(target)
    }
    incompatible = (current.keys() | pending) - expected.keys()
    for column in current.keys() & expected.keys():
        kind, nullable = current[column]
        resuming = column in pending and nullable and (kind, False) == expected[column]
        if current[column] != expected[column] and not resuming:
            incompatible.add(column)
    if incompatible:
        names = ", ".join(sorted(incompatible))
        raise ValueError(f"{name}: cambio de esquema no aditivo en {names}.")
    missing = expected.keys() - current.keys()
    remaining = pending | missing
    if not remaining:
        return
    if any(
        not isinstance(backfill.get(column), str) or not backfill[column].strip()
        for column in remaining
    ):
        raise ValueError(f"{name}: falta una expresión de relleno para una columna pendiente.")

    history = f"DESCRIBE HISTORY {target} LIMIT 1"
    previous = spark.sql(history).first()["version"]
    print(f"{name}: versión Delta anterior al intento de migración: {previous}.", flush=True)
    if remaining != pending:
        # Persiste la intención antes del DDL, incluso si el esquema final admite nulos.
        marker = ",".join(sorted(remaining))
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('{property_name}' = '{marker}')")
    if missing:
        additions = ", ".join(
            f"`{column}` {kind}" for column, kind, _ in columns if column in missing
        )
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS ({additions})")

    for column in expected:
        if column not in remaining:
            continue
        kind, nullable = expected[column]
        quoted = f"`{column}`"
        if current.get(column) == (kind, False):
            print(f"{name}.{column}: 0 filas rellenadas en este intento.", flush=True)
            continue
        nulls = f"{quoted} IS NULL"
        expression = f"CAST(({backfill[column]}) AS {kind})"
        predicate = f"{nulls} AND {expression} IS NOT NULL"
        rows = 0
        if spark.table(target).where(predicate).take(1):
            spark.sql(
                f"UPDATE {target} SET {quoted} = {expression} WHERE {predicate}"  # noqa: S608
            )
            metrics = spark.sql(history).first()["operationMetrics"] or {}
            rows = metrics.get("numUpdatedRows", "por confirmar")
        print(f"{name}.{column}: {rows} filas rellenadas en este intento.", flush=True)
        if not nullable:
            if spark.table(target).where(nulls).take(1):
                raise ValueError(f"{name}.{column}: quedan nulos después del relleno.")
            spark.sql(f"ALTER TABLE {target} ALTER COLUMN {quoted} SET NOT NULL")
    spark.sql(f"ALTER TABLE {target} UNSET TBLPROPERTIES ('{property_name}')")
    print(f"{name}: migración aditiva completada.", flush=True)'''


def _format_dict(name, items):
    pairs = [f"{json.dumps(key)}: {json.dumps(value)}" for key, value in items]
    single = f"{name} = {{{', '.join(pairs)}}}"
    if len(single) <= 100:
        return single
    body = "".join(f"    {pair},\n" for pair in pairs)
    return f"{name} = {{\n{body}}}"


def _format_tuple(name, values):
    encoded = [json.dumps(item) for item in values]
    if len(encoded) == 1:
        single = f"{name} = ({encoded[0]},)"
    else:
        single = f"{name} = ({', '.join(encoded)})"
    if len(single) <= 100:
        return single
    body = "".join(f"    {item},\n" for item in encoded)
    return f"{name} = (\n{body})"


def _format_csv_columns(volume_sources):
    entries = []
    for source in volume_sources:
        key = json.dumps(source["id"])
        columns = [json.dumps(column["name"]) for column in source["columns"]]
        if len(columns) == 1 and len(f"    {key}: ({columns[0]},),") <= 100:
            entries.append(f"    {key}: ({columns[0]},),\n")
        else:
            inner = "".join(f"        {col},\n" for col in columns)
            entries.append(f"    {key}: (\n{inner}    ),\n")
    return "CSV_COLUMNS = {\n" + "".join(entries) + "}"


def has_volume_source(package):
    """Indica si el contrato 0.2 declara un origen de archivos en volumen."""
    return any(item.get("kind") == "volume" for item in package.get("sources", []))


def render_names_block(package):
    """Genera el bloque determinista `# >>> factory:names ... # <<< factory:names`."""
    if package.get("schema_version") != "0.2":
        raise ToolError("invalid_schema", "El documento incumple el esquema publicado.")
    sources = [
        (item["id"], item["table"] if item["kind"] == "table" else item["volume"])
        for item in package["sources"]
    ]
    outputs = [item["table"] for item in package["outputs"]]
    constants = [
        _format_dict("SOURCES", sources),
        _format_tuple("OUTPUTS", outputs),
    ]
    volumes = [item for item in package["sources"] if item["kind"] == "volume"]
    if volumes:
        constants.extend(
            [
                _format_csv_columns(volumes),
                _format_dict(
                    "CSV_DELIMITER",
                    [(item["id"], item["csv_options"]["delimiter"]) for item in volumes],
                ),
                _format_dict(
                    "CSV_NULL_VALUE",
                    [(item["id"], item["csv_options"]["null_value"]) for item in volumes],
                ),
                _format_dict(
                    "CSV_TIMESTAMP_FORMAT",
                    [(item["id"], item["csv_options"]["timestamp_format"]) for item in volumes],
                ),
            ]
        )
    parts = [
        START_MARKER,
        "# Generado desde package.toml. No editar: se compara byte a byte.",
        "\n".join(constants),
    ]
    body = "\n".join(parts) + "\n\n\n" + _COMMON_FUNCTIONS
    if volumes:
        body += "\n\n\n" + _LOAD_FILES_FUNCTION
    return body + "\n\n\n" + END_MARKER


def render_publication_block(package, task):
    """Genera el bloque de escritura de las salidas asignadas a la tarea."""
    if package["schema_version"] != "0.2":
        return ""
    function = {
        "idempotent_overwrite": _PUBLISH_FUNCTION,
        "incremental_merge": _MIGRATE_FUNCTION,
    }.get(package["rerun"]["mode"])
    if function is None:
        return ""
    outputs = {item["table"]: item["columns"] for item in package["outputs"]}
    entries = []
    for name in sorted(task["outputs"]):
        entries.append(f'    "{name}": (\n')
        for column in outputs[name]:
            entries.append(
                f'        ("{column["name"]}", "{column["data_type"]}", {column["nullable"]}),\n'
            )
        entries.append("    ),\n")
    if not entries:
        return ""
    schemas = "OUTPUT_SCHEMAS = {\n" + "".join(entries) + "}"
    return "\n".join(
        (
            PUBLICATION_START,
            "# Generado desde package.toml. No editar: se compara byte a byte.",
            schemas,
            "\n",
            function,
            "\n",
            PUBLICATION_END,
        )
    )


def render_entrypoint(package, task=None):
    """Genera el punto de entrada inicial de una tarea 0.1 o 0.2."""
    if package.get("schema_version") == "0.1":
        return ENTRYPOINT_01
    imports = "import argparse\nimport os" if has_volume_source(package) else "import argparse"
    if task is None:
        (task,) = package["tasks"]
    block = render_names_block(package)
    publication = render_publication_block(package, task)
    if publication:
        block += "\n\n\n" + publication
    return (
        '"""Entrada de la unidad ETL pendiente de implementación."""\n\n'
        f"{imports}\n\n"
        f"{block}\n\n\n"
        "def main():\n"
        '    """Ejecuta la tarea declarada en el contrato."""\n'
        "    parse_arguments()\n"
        '    raise NotImplementedError("La transformación está pendiente de implementación.")\n\n\n'
        'if __name__ == "__main__":\n'
        "    main()\n"
    )


def resource_relative_path(unit):
    """Ruta relativa canónica del recurso de bundle de una unidad."""
    return f"resources/{unit.replace('_', '-')}.job.yml"


def ordered_tasks(package):
    """Recorre las tareas en orden topológico, con desempate alfabético."""
    tasks = {task["task_key"]: task for task in package["tasks"]}
    graph = graphlib.TopologicalSorter({key: task["depends_on"] for key, task in tasks.items()})
    try:
        graph.prepare()
    except graphlib.CycleError as error:
        raise ToolError(
            "invalid_schema",
            "Identificadores repetidos o referencias inválidas en orígenes o tareas.",
        ) from error
    ready = list(graph.get_ready())
    heapq.heapify(ready)
    while ready:
        key = heapq.heappop(ready)
        yield tasks[key]
        graph.done(key)
        for successor in graph.get_ready():
            heapq.heappush(ready, successor)


def render_job_resource(package):
    """Genera de forma determinista `resources/<unidad>.job.yml` para 0.1 o 0.2."""
    domain = package["domain"]
    unit = package["unit"]
    prefix = unit_path(domain, unit)
    job = f"etl_{domain.replace('-', '_')}_{unit.replace('-', '_')}"
    if package.get("schema_version") == "0.1":
        layer = package["outputs"][0]["layer"]
        return (
            "resources:\n  jobs:\n"
            f'    {job}:\n      name: "{job}"\n      tasks:\n'
            f"        - task_key: transform_{layer}\n          spark_python_task:\n"
            f"            python_file: ../{prefix}/src/main.py\n"
            '            parameters: ["--catalog", "${var.catalog}"]\n'
            "          environment_key: default\n"
            "      environments:\n"
            "        - environment_key: default\n"
            "          spec:\n"
            '            environment_version: "4"\n'
        )
    lines = []
    params = (
        '["--catalog", "{{job.parameters.catalog}}", '
        '"--dossier-schema", "{{job.parameters.dossier_schema}}"]'
    )
    for task in ordered_tasks(package):
        key = task["task_key"]
        lines.append(f"        - task_key: {key}\n")
        if task["depends_on"]:
            lines.append("          depends_on:\n")
            lines.extend(
                f"            - task_key: {dependency}\n"
                for dependency in sorted(task["depends_on"])
            )
        lines.extend(
            (
                "          max_retries: 0\n",
                "          disable_auto_optimization: true\n",
                "          spark_python_task:\n",
                f"            python_file: ../{prefix}/{task['entrypoint']}\n",
                f"            parameters: {params}\n",
                "          environment_key: default\n",
            )
        )
    task_yaml = "".join(lines)
    return (
        "resources:\n"
        "  jobs:\n"
        f"    {job}:\n"
        f'      name: "{job}"\n'
        f"      max_concurrent_runs: {JOB_MAX_CONCURRENT_RUNS}\n"
        "      queue:\n"
        "        enabled: true\n"
        f"      timeout_seconds: {JOB_TIMEOUT_SECONDS}\n"
        "      parameters:\n"
        "        - name: catalog\n"
        '          default: "${var.catalog}"\n'
        "        - name: dossier_schema\n"
        '          default: "none"\n'
        "      tasks:\n"
        f"{task_yaml}"
        "      environments:\n"
        "        - environment_key: default\n"
        "          spec:\n"
        '            environment_version: "4"\n'
    )


def _extract_block(content, start, end, error):
    starts = [match.start() for match in re.finditer(rf"(?m)^{start}$", content)]
    ends = [match.end() for match in re.finditer(rf"(?m)^{end}$", content)]
    if (
        len(starts) != 1
        or len(ends) != 1
        or content.count(start) != 1
        or content.count(end) != 1
        or starts[0] >= ends[0]
    ):
        raise ToolError("output_contract_violation", error)
    return content[starts[0] : ends[0]]


def extract_names_block(content):
    """Extrae el único bloque de nombres o lanza `output_contract_violation`."""
    return _extract_block(
        content, START_MARKER, END_MARKER, "El bloque de nombres generado fue alterado."
    )


def extract_publication_block(content):
    """Extrae el bloque de publicación cuando el punto de entrada lo contiene."""
    if PUBLICATION_START not in content and PUBLICATION_END not in content:
        return ""
    return _extract_block(content, PUBLICATION_START, PUBLICATION_END, INVALID_PUBLICATION)


def prepare_publication_blocks(root, domain, unit, package, tolerate_damage=False):
    """Refresca la publicación desde el contrato aprobado sin tocar la transformación.

    Con `tolerate_damage`, un archivo cuyos marcadores no se pueden leer queda como está y se
    devuelve su ruta con el bloque esperado, para que Reparación lo restituya.
    """
    damaged = {}
    if package["schema_version"] != "0.2":
        return damaged
    prefix = unit_path(domain, unit)
    for task in package["tasks"]:
        relative = f"{prefix}/{task['entrypoint']}"
        path = safe_path(root, relative)
        content = path.read_text(encoding="utf-8")
        expected = render_publication_block(package, task)
        try:
            actual = extract_publication_block(content)
            if actual:
                updated = content.replace(actual, expected, 1)
            elif expected:
                names = extract_names_block(content)
                updated = content.replace(names, f"{names}\n\n\n{expected}", 1)
            else:
                continue
        except ToolError:
            if not tolerate_damage:
                raise
            damaged[relative] = expected
            continue
        if updated != content:
            path.write_text(updated, encoding="utf-8")
    return damaged


def verify_publication_blocks(root, prefix, package):
    """Comprueba la publicación byte a byte y devuelve los bloques autorizados por archivo."""
    if package["schema_version"] != "0.2":
        return {}
    blocks = {}
    for task in package["tasks"]:
        path = safe_path(root, f"{prefix}/{task['entrypoint']}")
        expected = render_publication_block(package, task)
        if (
            not path.is_file()
            or extract_publication_block(path.read_bytes().decode("utf-8")) != expected
        ):
            raise ToolError("output_contract_violation", INVALID_PUBLICATION)
        if expected:
            blocks[path] = expected
    return blocks


def verify_names_blocks(root, domain, unit, package=None):
    """Comprueba byte a byte el bloque fijo en cada punto de entrada de una unidad 0.2."""
    prefix = unit_path(domain, unit)
    if package is None:
        package = load_document(safe_path(root, f"{prefix}/package.toml"))
    if package.get("schema_version") != "0.2":
        return
    expected = render_names_block(package)
    for task in package["tasks"]:
        path = safe_path(root, f"{prefix}/{task['entrypoint']}")
        if not path.is_file():
            raise ToolError(
                "output_contract_violation", "El bloque de nombres generado fue alterado."
            )
        actual = extract_names_block(path.read_text(encoding="utf-8"))
        if actual.encode("utf-8") != expected.encode("utf-8"):
            raise ToolError(
                "output_contract_violation", "El bloque de nombres generado fue alterado."
            )


def verify_job_resource(root, domain, unit, package=None):
    """Comprueba byte a byte el recurso del bundle de una unidad 0.2."""
    prefix = unit_path(domain, unit)
    if package is None:
        package = load_document(safe_path(root, f"{prefix}/package.toml"))
    if package.get("schema_version") != "0.2":
        return
    expected = render_job_resource(package).encode("utf-8")
    path = safe_path(root, resource_relative_path(unit))
    if not path.is_file() or path.read_bytes() != expected:
        raise ToolError(
            "output_contract_violation", "El recurso del bundle no coincide con el contrato."
        )


def scoped_sources(root, prefix, package=None, outputs=None):
    """Recorre `src/` sin los puntos de entrada que solo escriben salidas ajenas a la regla.

    Un módulo compartido o una tarea sin salidas no se puede atribuir a una tabla concreta:
    se revisa siempre, porque podría escribir en cualquiera.
    """
    written = {}
    if outputs is not None:
        for task in package.get("tasks", []):
            path = safe_path(root, f"{prefix}/{task['entrypoint']}")
            written.setdefault(path, set()).update(task["outputs"])
    for path in sorted(safe_path(root, f"{prefix}/src").rglob("*.py")):
        safe_path(root, path.relative_to(root).as_posix())
        if not written.get(path) or not written[path].isdisjoint(outputs):
            yield path


class GuidelineViolationError(ToolError):
    """Acompaña el diagnóstico cerrado con su localización de código."""

    def __init__(self, cause, path, line):
        """Guarda la ruta relativa y la línea sin copiar el código ETL."""
        super().__init__("output_contract_violation", cause)
        self.location = {"file": path.as_posix(), "line": line}


def block_line_range(content, block):
    """Localiza las líneas que ocupa un bloque generado."""
    start = content.count("\n", 0, content.index(block)) + 1
    return range(start, start + block.count("\n") + 1)


def source_trees(root, prefix, package, outputs=None):
    """Excluye solo las líneas de los bloques generados que coinciden con el contrato."""
    blocks = verify_publication_blocks(root, prefix, package)
    names_paths = {
        safe_path(root, f"{prefix}/{task['entrypoint']}") for task in package.get("tasks", [])
    }
    for path in scoped_sources(root, prefix, package, outputs):
        content = path.read_text(encoding="utf-8")
        try:
            tree = ast.parse(content)
        except SyntaxError:
            continue  # Ruff registra la sintaxis en la puerta normal.
        exempt = []
        if path in blocks:
            exempt.append(block_line_range(content, blocks[path]))
        if path in names_paths:
            exempt.append(block_line_range(content, extract_names_block(content)))
        yield path.relative_to(root), tree, exempt


def outside_generated(node, exempt):
    """Indica si el nodo se extiende fuera de los bloques generados."""
    return not any(node.lineno in lines and node.end_lineno in lines for lines in exempt)


def receiver_names(node):
    """Nombres de la cadena a la que se aplica un método, como `df.write` o `sf`."""
    names = set()
    while isinstance(node, ast.Call | ast.Attribute):
        if isinstance(node, ast.Attribute):
            names.add(node.attr)
            node = node.value
        else:
            node = node.func
    if isinstance(node, ast.Name):
        names.add(node.id)
    return names


def _scope_nodes(scope):
    """Nodos de un módulo o una función, sin entrar en las funciones que define."""
    pending = list(ast.iter_child_nodes(scope))
    while pending:
        node = pending.pop()
        yield node
        if not isinstance(node, FUNCTION):
            pending.extend(ast.iter_child_nodes(node))


def _bindings(scope):
    """Valores que recibe cada variable de un ámbito, con None para los que no se pueden leer."""
    values, known = {}, set()
    for node in _scope_nodes(scope):
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign | ast.NamedExpr) and node.value:
            targets, value = [node.target], node.value
        elif isinstance(node, ast.For | ast.comprehension):
            targets, value = [node.target], node.iter
        elif isinstance(node, ast.arg):
            values.setdefault(node.arg, []).append(None)
            continue
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store) and node not in known:
            values.setdefault(node.id, []).append(None)
            continue
        else:
            continue
        for target in targets:
            if isinstance(target, ast.Name):
                known.add(target)
                values.setdefault(target.id, []).append(value)
    return values


def source_calls(tree, exempt):
    """Llamadas del código ETL en orden, con sus variables visibles y su ámbito."""
    module, calls = _bindings(tree), []
    for scope in [tree, *(node for node in ast.walk(tree) if isinstance(node, FUNCTION))]:
        assigned = module if scope is tree else module | _bindings(scope)
        calls.extend(
            (node, assigned, scope)
            for node in _scope_nodes(scope)
            if isinstance(node, ast.Call) and outside_generated(node, exempt)
        )
    return sorted(calls, key=lambda item: (item[0].lineno, item[0].col_offset))


def call_argument(call, position, names):
    """Argumento de una llamada por posición o por nombre, o None si falta."""
    if len(call.args) > position:
        return call.args[position]
    return next((item.value for item in call.keywords if item.arg in names), None)


def _combine(parts):
    """Concatena las alternativas de cada parte; con demasiadas, las da por desconocidas."""
    if math.prod(map(len, parts)) > 64:
        parts = [part if len(part) == 1 else {UNKNOWN} for part in parts]
    return {"".join(texts) for texts in itertools.product(*parts)}


def possible_texts(node, assigned, seen=frozenset()):
    """Textos que puede tomar una expresión; lo que no se puede leer queda como `UNKNOWN`."""

    def texts(part):
        return possible_texts(part, assigned, seen)

    if isinstance(node, ast.Constant):
        return {str(node.value)}
    if isinstance(node, ast.JoinedStr):
        return _combine(
            [
                texts(part.value if isinstance(part, ast.FormattedValue) else part)
                for part in node.values
            ]
        )
    if isinstance(node, ast.Name) and node.id not in seen:
        seen = seen | {node.id}
        values = assigned.get(node.id, [None])
        return {text for value in values for text in texts(value)}
    if isinstance(node, ast.Tuple | ast.List | ast.Set) and node.elts:
        return {text for item in node.elts for text in texts(item)}
    if isinstance(node, ast.IfExp):
        return texts(node.body) | texts(node.orelse)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _combine([texts(node.left), texts(node.right)])
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mod):
        return {re.sub(r"%(?:\(\w+\))?[a-z]", UNKNOWN, text) for text in texts(node.left)}
    if isinstance(node, ast.Call):
        method = getattr(node.func, "attr", getattr(node.func, "id", ""))
        if method == "output_table":
            # El nombre físico termina en el lógico cuando no hay expediente.
            return _combine([{f"{UNKNOWN}."}, texts(call_argument(node, 1, {"name"}))])
        if method in {"dedent", "cleandoc"}:
            return texts(call_argument(node, 0, {"text", "doc"}))
        if isinstance(node.func, ast.Attribute):
            if method == "format":
                return {re.sub(r"\{[^{}]*\}", UNKNOWN, text) for text in texts(node.func.value)}
            if method in {"strip", "lstrip", "rstrip", "upper", "lower"} and not node.args:
                return texts(node.func.value)
            if method == "join" and node.args and isinstance(node.args[0], ast.Tuple | ast.List):
                parts = []
                for item in node.args[0].elts:
                    parts.extend((texts(node.func.value), texts(item)))
                return _combine(parts[1:])
    return {UNKNOWN}


def redefines_names(node, names):
    """Reconoce una asignación, definición, importación o mutación de los nombres generados."""
    if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
        return node.name in names
    if isinstance(node, ast.Import | ast.ImportFrom):
        return any((alias.asname or alias.name) in names for alias in node.names)
    if isinstance(node, ast.arg):
        return node.arg in names
    if isinstance(node, ast.Name):
        return node.id in names and not isinstance(node.ctx, ast.Load)
    if isinstance(node, ast.Subscript):
        changed = not isinstance(node.ctx, ast.Load)
        return changed and bool(receiver_names(node.value) & names)
    return (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in DICT_MUTATORS
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id in names
    )


def reachable_functions(tree, names=("main",)):
    """Funciones alcanzables desde los nombres indicados en el mismo archivo."""
    definitions = {}
    for node in ast.walk(tree):
        if isinstance(node, FUNCTION):
            definitions.setdefault(node.name, []).append(node)
        elif isinstance(node, ast.ClassDef):
            methods = [child for child in ast.walk(node) if isinstance(child, FUNCTION)]
            definitions.setdefault(node.name, []).extend(methods)
    reached = set()
    pending = [function for name in names for function in definitions.get(name, [])]
    while pending:
        function = pending.pop()
        if function in reached:
            continue
        reached.add(function)
        for node in _scope_nodes(function):
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                pending.extend(definitions.get(node.id, []))
    return reached


def _merge_call(call, assigned):
    if not isinstance(call.func, ast.Attribute):
        return False
    if call.func.attr == "merge":
        return True
    return call.func.attr == "sql" and any(
        re.search(r"\bMERGE\s+(?:WITH\s+SCHEMA\s+EVOLUTION\s+)?INTO\b", text, re.IGNORECASE)
        for text in possible_texts(call_argument(call, 0, {"sqlQuery"}), assigned)
    )


def validate_migration_calls(root, prefix, package, outputs):
    """Exige migrar cada salida cambiada desde main antes de los MERGE de la tarea."""
    if not outputs:
        return
    required = {
        f"{prefix}/{task['entrypoint']}": outputs.intersection(task["outputs"])
        for task in package["tasks"]
        if outputs.intersection(task["outputs"])
    }
    for path, tree, exempt in source_trees(root, prefix, package, outputs):
        pending = required.pop(path.as_posix(), None)
        if not pending:
            continue
        protected = {"migrate_output", "OUTPUT_SCHEMAS"}
        for node in ast.walk(tree):
            if (
                hasattr(node, "lineno")
                and outside_generated(node, exempt)
                and redefines_names(node, protected)
            ):
                raise GuidelineViolationError(REDEFINED_MIGRATION, path, node.lineno)
        mains = [
            node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main"
        ]
        if len(mains) != 1:
            raise GuidelineViolationError(MISSING_MIGRATION, path, 1)
        main = mains[0]
        merges = [
            (call, scope)
            for call, assigned, scope in source_calls(tree, exempt)
            if _merge_call(call, assigned)
        ]
        for statement in main.body:
            names = {node.id for node in ast.walk(statement) if isinstance(node, ast.Name)}
            reached = reachable_functions(tree, names)
            if isinstance(statement, ast.Return | ast.Raise) or any(
                scope in reached
                or (
                    scope is main
                    and call.lineno in range(statement.lineno, statement.end_lineno + 1)
                )
                for call, scope in merges
            ):
                break
            call = statement.value if isinstance(statement, ast.Expr) else None
            if (
                isinstance(call, ast.Call)
                and isinstance(call.func, ast.Name)
                and call.func.id == "migrate_output"
                and len(call.args) == 4
                and not call.keywords
                and not any(isinstance(arg, ast.Starred) for arg in call.args)
                and isinstance(call.args[2], ast.Constant)
                and isinstance(call.args[2].value, str)
            ):
                pending.discard(call.args[2].value)
            if not pending:
                break
        if pending:
            raise GuidelineViolationError(MISSING_MIGRATION, path, main.lineno)
    if required:
        raise ToolError("output_contract_violation", MISSING_MIGRATION)


def main():
    """Comprueba o imprime los artefactos generados para una unidad ETL."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Raíz ETL.")
    parser.add_argument("--domain", required=True, help="Código del dominio.")
    parser.add_argument("--unit", required=True, help="Código de la unidad.")
    parser.add_argument(
        "--check-resource",
        action="store_true",
        help="Comprueba también byte a byte resources/<unidad>.job.yml.",
    )
    args = parser.parse_args()
    root = args.root.resolve()
    prefix = unit_path(args.domain, args.unit)
    package = load_document(safe_path(root, f"{prefix}/package.toml"))
    verify_names_blocks(root, args.domain, args.unit, package)
    verify_publication_blocks(root, prefix, package)
    if args.check_resource:
        verify_job_resource(root, args.domain, args.unit, package)
    print("Artefactos generados verificados.")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
