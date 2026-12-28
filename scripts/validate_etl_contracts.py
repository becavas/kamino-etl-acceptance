"""Valida los contratos TOML, tareas Markdown, CSV de aceptación y salidas ratificadas."""

import argparse
import csv
import graphlib
import io
import math
import re
import sys
import tomllib
from collections import Counter
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    load_document,
    run_command,
    safe_path,
    sanitize,
    unit_path,
    validate_schema,
    write_json,
)
from table_names import table_name_error
from unit_names import (
    render_job_resource,
    render_names_block,
    verify_job_resource,
    verify_names_blocks,
)

SECTIONS = {
    "Contexto": "context",
    "Rutas permitidas": "allowed_paths",
    "Rutas prohibidas": "forbidden_paths",
    "Pruebas requeridas": "required_tests",
    "Implementación": "implementation",
    "Criterios de verificación": "verification_criteria",
}
SCENARIO_VALUE_ERROR = (
    "Un escenario contiene columnas desconocidas, nulos obligatorios o valores inválidos."
)
CSV_SYNTAX_ERROR = "Un archivo CSV de aceptación tiene cabecera, columnas o sintaxis inválidas."
NON_ADDITIVE_SCHEMA = "Una salida incremental solo admite añadir columnas al esquema entregado."
MISSING_CHANGE_BASELINE = "No se pudo recuperar el contrato entregado antes de la propuesta."


def before_proposal(root, integrated, change):
    """Resuelve el padre anterior a la PR 1, tanto en squash como en merge commit."""
    folder = f"openspec/changes/{change}"
    result = run_command(
        ["git", "log", "--first-parent", "--format=%H %P", integrated, "--", folder], root
    )
    commits = result.stdout.splitlines()
    if not result.returncode and commits and len(parents := commits[-1].split()) >= 2:
        return parents[1]
    return None


def output_schemas(package):
    """Indexa las columnas por salida y nombre, sin depender del orden del DDL."""
    return {
        item["table"]: {column["name"]: column for column in item["columns"]}
        for item in package["outputs"]
    }


def incremental_schema_changes(previous, package):
    """Identifica las salidas incrementales con columnas nuevas y rechaza otros cambios."""
    if package.get("rerun", {}).get("mode") != "incremental_merge":
        return set()
    earlier, current = output_schemas(previous), output_schemas(package)
    if earlier.keys() != current.keys() or any(
        any(current[name].get(column) != field for column, field in fields.items())
        for name, fields in earlier.items()
    ):
        raise ToolError("output_contract_violation", NON_ADDITIVE_SCHEMA)
    return {name for name in current if current[name] != earlier[name]}


def delivered_package(root, reference, prefix):
    """Lee el contrato entregado desde la referencia Git de confianza."""
    if reference is not None:
        result = run_command(["git", "show", f"{reference}:{prefix}/package.toml"], root)
        if not result.returncode:
            return tomllib.loads(result.stdout)
    raise ToolError("output_contract_violation", MISSING_CHANGE_BASELINE)


def parse_tasks(text):
    """Extrae cabecera change/unit y seis secciones; tareas: '- [ ] ID: descripción'."""
    sanitize(text)
    result = {}
    header, *sections = re.split(r"(?m)^## ", text)
    for name in ("change", "unit"):
        matches = re.findall(rf"(?m)^{name}:\s*`?([a-z0-9_-]+)`?\s*$", header)
        if len(matches) != 1:
            raise ToolError("invalid_schema", "La cabecera de tareas no es inequívoca.")
        result[name] = matches[0]
    for section in sections:
        title, _, body = section.partition("\n")
        key = SECTIONS.get(title.strip())
        if not key or key in result:
            raise ToolError("invalid_schema", "Las secciones de tareas son inválidas o repetidas.")
        if key == "context":
            result[key] = body.strip()
            continue
        items = re.findall(r"(?m)^\s*-\s+(?:\[[ xX]\]\s+)?(.+?)\s*$", body)
        if key in {"required_tests", "implementation"}:
            result[key] = []
            for item in items:
                match = re.fullmatch(r"([A-Za-z0-9._-]+):\s*(.+)", item)
                if not match:
                    raise ToolError("invalid_schema", "Cada tarea debe tener ID y descripción.")
                result[key].append({"id": match[1], "description": match[2]})
        else:
            result[key] = [item.strip("`") for item in items]
    return result


def _check_decimal_scale(data_type):
    match = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", data_type)
    if match and int(match[2]) > int(match[1]):
        raise ToolError("invalid_schema", "La escala de un DECIMAL supera su precisión.")


def validate_package(package, schemas=None):
    """Comprueba el esquema, las claves, los tipos y el grafo de tareas."""
    sanitize(package)
    validate_schema(package, "package.schema.json", schemas)
    if package["schema_version"] == "0.1":
        for item in package["sources"] + package["outputs"]:
            if not re.fullmatch(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*", item["table"]):
                raise ToolError(
                    "invalid_schema", "Una tabla no tiene nombre lógico de dos niveles."
                )
        names = []
        for output in package["outputs"]:
            names.append(output["table"])
            columns = [column["name"] for column in output["columns"]]
            if len(columns) != len(set(columns)) or not set(output["primary_key"]) <= set(columns):
                raise ToolError(
                    "invalid_schema", "Columnas repetidas o clave primaria desconocida."
                )
            if not output["table"].startswith(output["layer"] + "."):
                raise ToolError(
                    "output_contract_violation",
                    "La tabla no pertenece a la capa declarada.",
                )
        if len(names) != len(set(names)):
            raise ToolError("output_contract_violation", "Hay salidas repetidas.")
        return

    source_ids = [item["id"] for item in package["sources"]]
    if len(source_ids) != len(set(source_ids)):
        raise ToolError(
            "invalid_schema",
            "Identificadores repetidos o referencias inválidas en orígenes o tareas.",
        )
    source_targets = set()
    has_volume = any(source["kind"] == "volume" for source in package["sources"])
    for source in package["sources"]:
        source_targets.add(source["table"] if source["kind"] == "table" else source["volume"])
        if source["kind"] == "table" and (error := table_name_error(source["table"])):
            raise ToolError("invalid_schema", error)
        columns = [column["name"] for column in source["columns"]]
        if len(columns) != len(set(columns)) or not set(source["key"]) <= set(columns):
            raise ToolError("invalid_schema", "Columnas repetidas o clave primaria desconocida.")
        for column in source["columns"]:
            _check_decimal_scale(column["data_type"])

    output_names = []
    for output in package["outputs"]:
        output_names.append(output["table"])
        if error := table_name_error(output["table"], output=True, staging=has_volume):
            raise ToolError("invalid_schema", error)
        by_name = {column["name"]: column for column in output["columns"]}
        if len(by_name) != len(output["columns"]) or not set(output["primary_key"]) <= set(by_name):
            raise ToolError("invalid_schema", "Columnas repetidas o clave primaria desconocida.")
        if any(by_name[key]["nullable"] for key in output["primary_key"]):
            raise ToolError(
                "output_contract_violation",
                "La clave primaria no puede admitir valores nulos.",
            )
        for column in output["columns"]:
            _check_decimal_scale(column["data_type"])
        if not output["table"].startswith(output["layer"] + "."):
            raise ToolError(
                "output_contract_violation",
                "La tabla no pertenece a la capa declarada.",
            )
    if len(output_names) != len(set(output_names)):
        raise ToolError("output_contract_violation", "Hay salidas repetidas.")
    if source_targets & set(output_names):
        raise ToolError(
            "output_contract_violation",
            "Un origen no puede coincidir con una salida de la misma unidad.",
        )

    tasks = package["tasks"]
    task_keys = [task["task_key"] for task in tasks]
    entrypoints = [task["entrypoint"] for task in tasks]
    if len(task_keys) != len(set(task_keys)) or len(entrypoints) != len(set(entrypoints)):
        raise ToolError(
            "invalid_schema",
            "Identificadores repetidos o referencias inválidas en orígenes o tareas.",
        )
    known_tasks = set(task_keys)
    graph = {}
    for task in tasks:
        if not set(task["depends_on"]) <= known_tasks:
            raise ToolError(
                "invalid_schema",
                "Identificadores repetidos o referencias inválidas en orígenes o tareas.",
            )
        graph[task["task_key"]] = set(task["depends_on"])
    try:
        tuple(graphlib.TopologicalSorter(graph).static_order())
    except graphlib.CycleError as error:
        raise ToolError(
            "invalid_schema",
            "Identificadores repetidos o referencias inválidas en orígenes o tareas.",
        ) from error
    written = [table for task in tasks for table in task["outputs"]]
    if len(written) != len(output_names) or set(written) != set(output_names):
        raise ToolError(
            "output_contract_violation",
            "Cada salida debe ser escrita por una única tarea.",
        )


def _reject_floats(value):
    if type(value) is float:
        raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
    if isinstance(value, dict):
        for item in value.values():
            _reject_floats(item)
    elif isinstance(value, list):
        for item in value:
            _reject_floats(item)


def _coerce_scalar(value, data_type):
    if data_type == "STRING":
        if type(value) is not str:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        return value
    if data_type == "BOOLEAN":
        if type(value) is not bool:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        return value
    int_ranges = {
        "SMALLINT": (-32768, 32767),
        "INT": (-2147483648, 2147483647),
        "BIGINT": (-9223372036854775808, 9223372036854775807),
    }
    if data_type in int_ranges:
        low, high = int_ranges[data_type]
        if type(value) is not int or not (low <= value <= high):
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        return value
    if data_type == "DOUBLE":
        if type(value) is not str or not value or value != value.strip():
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        try:
            parsed = float(value)
        except ValueError as error:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR) from error
        if not math.isfinite(parsed):
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        return parsed
    if data_type == "DATE":
        if type(value) is not str or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        try:
            return date.fromisoformat(value)
        except ValueError as error:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR) from error
    if data_type == "TIMESTAMP":
        if type(value) is not str or not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})", value
        ):
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        try:
            return datetime.fromisoformat(value).astimezone(UTC)
        except ValueError as error:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR) from error
    match = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", data_type)
    if match:
        precision, scale = int(match[1]), int(match[2])
        if type(value) is not str or not re.fullmatch(r"[+-]?\d+(?:\.\d+)?", value):
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        int_part, _, frac_part = value.lstrip("+-").partition(".")
        if len(frac_part) > scale or len(int_part.lstrip("0")) > precision - scale:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
        try:
            return Decimal(value)
        except InvalidOperation as error:
            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR) from error
    raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)


def validate_scenarios(package, scenarios, schemas=None):
    """Valida `data-scenarios.toml` y su correspondencia con `package.toml`."""
    sanitize(scenarios)
    if package["schema_version"] == "0.2":
        _reject_floats(scenarios)
    validate_schema(scenarios, "data-scenarios.schema.json", schemas)
    if scenarios["schema_version"] != package["schema_version"]:
        raise ToolError(
            "invalid_schema",
            "Los contratos TOML de la unidad no comparten la misma versión.",
        )
    identifiers = [item["id"] for item in scenarios["scenarios"]]
    if len(set(identifiers)) != len(identifiers):
        raise ToolError("invalid_schema", "Los identificadores de escenario están repetidos.")
    if package["schema_version"] == "0.1":
        output = next(
            (item for item in package["outputs"] if item["table"] == scenarios["target_table"]),
            None,
        )
        if output is None or output["comparator"] != scenarios["comparator"]:
            raise ToolError(
                "output_contract_violation",
                "El objetivo o comparador del escenario difiere.",
            )
        return

    has_volume = any(item["kind"] == "volume" for item in package["sources"])
    batches = [item.get("acceptance_batch", 1) for item in scenarios["scenarios"]]
    if 1 not in batches or (2 in batches and not has_volume):
        raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)

    sources_by_id = {item["id"]: item for item in package["sources"]}
    outputs_by_table = {item["table"]: item for item in package["outputs"]}
    seen_pks = {table: set() for table in outputs_by_table}
    key_columns = {column for source in package["sources"] for column in source["key"]}
    seen_keys = {column: set() for column in key_columns}

    for scenario in scenarios["scenarios"]:
        if set(scenario["inputs"]) != set(sources_by_id) or set(scenario["expected"]) != set(
            outputs_by_table
        ):
            raise ToolError(
                "invalid_schema",
                "Los escenarios no cubren exactamente los orígenes y salidas del contrato.",
            )
        for source_id, source in sources_by_id.items():
            col_map = {column["name"]: column for column in source["columns"]}
            for row in scenario["inputs"][source_id]:
                if not set(row) <= set(col_map):
                    raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
                if source["kind"] == "volume":
                    null_value = source["csv_options"]["null_value"]
                    for value in row.values():
                        if (
                            type(value) is not str
                            or value == ""
                            or value == null_value
                            or "\n" in value
                            or "\r" in value
                        ):
                            raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
                else:
                    for col_name, value in row.items():
                        _coerce_scalar(value, col_map[col_name]["data_type"])

        for table, output in outputs_by_table.items():
            col_map = {column["name"]: column for column in output["columns"]}
            required = {column["name"] for column in output["columns"] if not column["nullable"]}
            for row in scenario["expected"][table]:
                if not set(row) <= set(col_map) or not required <= set(row):
                    raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
                coerced = {
                    col_name: _coerce_scalar(value, col_map[col_name]["data_type"])
                    for col_name, value in row.items()
                }
                pk = tuple(coerced[key] for key in output["primary_key"])
                if pk in seen_pks[table]:
                    raise ToolError("invalid_schema", SCENARIO_VALUE_ERROR)
                seen_pks[table].add(pk)

        for column in key_columns:
            current = {
                str(row[column]).strip().upper()
                for rows in (*scenario["inputs"].values(), *scenario["expected"].values())
                for row in rows
                if column in row and row[column] is not None
            }
            if current & seen_keys[column]:
                raise ToolError(
                    "invalid_schema",
                    "Dos escenarios comparten valores en una columna de clave.",
                )
            seen_keys[column].update(current)


def validate_scenario_map(package, scenarios, mapping, schemas=None, *, delivered_mapping=None):
    """Comprueba cobertura y conservación de los vínculos entregados cuando corresponde."""
    sanitize(mapping)
    validate_schema(mapping, "scenario-map.schema.json", schemas)
    if (
        mapping["schema_version"] != package["schema_version"]
        or scenarios["schema_version"] != package["schema_version"]
    ):
        raise ToolError(
            "invalid_schema",
            "Los contratos TOML de la unidad no comparten la misma versión.",
        )
    ids = [item["id"] for item in scenarios["scenarios"]]
    if package["schema_version"] == "0.1":
        mapped = {item["scenario_id"] for item in mapping["mappings"]}
        if (
            set(ids) != mapped
            or len(ids) != len(set(ids))
            or mapping["unit"] != package["unit"]
            or scenarios["unit"] != package["unit"]
            or any(
                item["output_table"] != scenarios["target_table"] for item in mapping["mappings"]
            )
        ):
            raise ToolError(
                "incomplete_scenario_coverage",
                "El mapa no cubre exactamente los escenarios.",
            )
        return

    nodeids = [item["pytest_nodeid"] for item in mapping["mappings"]]
    if len(nodeids) != len(set(nodeids)):
        raise ToolError(
            "incomplete_scenario_coverage",
            "Dos entradas del mapa comparten la misma prueba.",
        )
    if delivered_mapping is not None:
        _validate_delivered_links(delivered_mapping["mappings"], mapping["mappings"])

    expected_pairs = {(sid, out["table"]) for sid in ids for out in package["outputs"]}
    actual_pairs = {(item["scenario_id"], item["output_table"]) for item in mapping["mappings"]}
    if (
        mapping["unit"] != package["unit"]
        or scenarios["unit"] != package["unit"]
        or len(ids) != len(set(ids))
        or actual_pairs != expected_pairs
    ):
        raise ToolError(
            "incomplete_scenario_coverage",
            "El mapa no cubre exactamente los escenarios.",
        )


def _validate_delivered_links(delivered, current):
    links = {
        (item["scenario_id"], item["output_table"], item["pytest_nodeid"]): item["expected_red"]
        for item in current
    }
    for item in delivered:
        scenario, output, nodeid = item["scenario_id"], item["output_table"], item["pytest_nodeid"]
        key = (scenario, output, nodeid)
        if key not in links:
            raise ToolError(
                "incomplete_scenario_coverage",
                f"Falta el vínculo entregado del escenario {scenario} ({output}) con {nodeid}.",
            )
        if links[key]:
            raise ToolError(
                "incomplete_scenario_coverage",
                "Un vínculo entregado debe marcarse como regresión (expected_red = false).",
            )


def _validate_against_ratified(package, ratified, schemas=None):
    actual = [{"table": item["table"], "layer": item["layer"]} for item in package["outputs"]]
    expected = ratified.get("outputs")
    if not isinstance(expected, list) or sorted(actual, key=lambda x: x["table"]) != sorted(
        expected, key=lambda x: x["table"]
    ):
        raise ToolError("output_contract_violation", "Las salidas difieren de las ratificadas.")
    model = ratified.get("etl_model", "granular")
    if package["etl_model"] != model:
        raise ToolError(
            "output_contract_violation",
            "El modelo ETL no coincide con el ratificado.",
        )
    document = ratified.get("document")
    if not isinstance(document, dict):
        raise ToolError(
            "output_contract_violation",
            "La versión o definición del contrato difiere del requerimiento ratificado.",
        )
    validate_schema(document, "requirement-document.schema.json", schemas)
    has_output_tables = "output_tables" in document
    if has_output_tables != (package["schema_version"] == "0.2"):
        raise ToolError(
            "output_contract_violation",
            "La versión o definición del contrato difiere del requerimiento ratificado.",
        )
    if package["schema_version"] == "0.2":
        expected_sources = sorted(document["sources"], key=lambda item: item["id"])
        actual_sources = sorted(package["sources"], key=lambda item: item["id"])
        expected_outputs = sorted(document["output_tables"], key=lambda item: item["table"])
        actual_outputs = sorted(
            [
                {
                    "table": item["table"],
                    "layer": item["layer"],
                    "business_key": item["primary_key"],
                    "columns": item["columns"],
                }
                for item in package["outputs"]
            ],
            key=lambda item: item["table"],
        )
        if actual_sources != expected_sources or actual_outputs != expected_outputs:
            raise ToolError(
                "output_contract_violation",
                "La versión o definición del contrato difiere del requerimiento ratificado.",
            )


def _project_delivered_scenario(package, scenario):
    """Compara las filas por multiplicidad, proyectadas a las columnas entregadas."""

    def project(rows, columns):
        if rows is None:
            return None
        return Counter(
            tuple((name, repr(row[name])) for name in columns if name in row) for row in rows
        )

    return {
        (section, item[identifier]): project(
            scenario.get(section, {}).get(item[identifier]),
            [column["name"] for column in item["columns"]],
        )
        for section, items, identifier in (
            ("inputs", package["sources"], "id"),
            ("expected", package["outputs"], "table"),
        )
        for item in items
    }


def validate_change_preservation(root, base_ref, domain, unit, change, schemas=None, *, audit=None):
    """Conserva la estructura desplegada y los escenarios de una unidad 0.2."""
    if not change.startswith("update-"):
        return
    prefix = unit_path(domain, unit)
    structure_error = "Una modificación no puede alterar tareas, recursos ni bloques generados."
    package_path = safe_path(root, f"{prefix}/package.toml")
    scenarios_path = safe_path(root, f"{prefix}/data-scenarios.toml")
    if not package_path.is_file():
        raise ToolError("output_contract_violation", structure_error)
    package = load_document(package_path)
    scenarios = load_document(scenarios_path) if scenarios_path.is_file() else {}
    previous = [
        run_command(["git", "show", f"{base_ref}:{prefix}/{name}.toml"], root)
        for name in ("package", "data-scenarios")
    ]
    if any(result.returncode for result in previous):
        raise ToolError("output_contract_violation", structure_error)
    try:
        base_package, base_scenarios = (tomllib.loads(result.stdout) for result in previous)
    except tomllib.TOMLDecodeError as error:
        raise ToolError("output_contract_violation", structure_error) from error
    if base_package.get("schema_version") != "0.2" or package.get("schema_version") != "0.2":
        raise ToolError("output_contract_violation", structure_error)
    delivered = {item["id"]: item for item in base_scenarios["scenarios"]}
    revised = {item["id"]: item for item in scenarios.get("scenarios", [])}
    changed = sorted(
        scenario_id
        for scenario_id, item in delivered.items()
        if repr(item) != repr(revised.get(scenario_id))
    )
    if audit is not None:
        audit["changed_scenarios"] = changed

    def tasks(contract):
        return {
            task.get("task_key"): (
                task.get("entrypoint"),
                set(task.get("depends_on", [])),
                set(task.get("outputs", [])),
            )
            for task in contract.get("tasks", [])
        }

    def sources(contract):
        return {
            (source.get("id"), source.get("kind"), source.get("table"), source.get("volume"))
            for source in contract.get("sources", [])
        }

    def outputs(contract):
        return {output.get("table") for output in contract.get("outputs", [])}

    if sources(base_package) != sources(package) or outputs(base_package) != outputs(package):
        raise ToolError("output_contract_violation", "El bloque de nombres generado fue alterado.")
    if tasks(base_package) != tasks(package):
        raise ToolError("output_contract_violation", structure_error)
    validate_package(package, schemas)
    incremental_schema_changes(base_package, package)
    if render_names_block(base_package) != render_names_block(package):
        raise ToolError("output_contract_violation", "El bloque de nombres generado fue alterado.")
    if render_job_resource(base_package) != render_job_resource(package):
        raise ToolError(
            "output_contract_violation", "El recurso del bundle no coincide con el contrato."
        )
    verify_names_blocks(root, domain, unit, package)
    verify_job_resource(root, domain, unit, package)
    if any(
        scenario_id not in revised
        or _project_delivered_scenario(base_package, delivered[scenario_id])
        != _project_delivered_scenario(base_package, revised[scenario_id])
        for scenario_id in changed
    ):
        raise ToolError(
            "output_contract_violation",
            "Una modificación debe conservar los escenarios entregados.",
        )
    validate_scenarios(package, scenarios, schemas)


def validate_csv_text(raw_bytes, source):
    """Valida cabecera exacta, número de columnas y sintaxis CSV sin convertir tipos."""
    if not isinstance(raw_bytes, bytes) or b"\x00" in raw_bytes:
        raise ToolError("invalid_schema", CSV_SYNTAX_ERROR)
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as error:
        raise ToolError("invalid_schema", CSV_SYNTAX_ERROR) from error
    physical_lines = text.splitlines()
    if not physical_lines:
        raise ToolError("invalid_schema", CSV_SYNTAX_ERROR)
    delimiter = source["csv_options"]["delimiter"]
    expected_columns = [column["name"] for column in source["columns"]]
    try:
        rows = list(
            csv.reader(
                io.StringIO(text, newline=""),
                delimiter=delimiter,
                quotechar='"',
                doublequote=True,
                strict=True,
            )
        )
    except csv.Error as error:
        raise ToolError("invalid_schema", CSV_SYNTAX_ERROR) from error
    if len(rows) != len(physical_lines) or rows[0] != expected_columns:
        raise ToolError("invalid_schema", CSV_SYNTAX_ERROR)
    if any(len(row) != len(expected_columns) for row in rows[1:]):
        raise ToolError("invalid_schema", CSV_SYNTAX_ERROR)
    return rows


def render_acceptance_csv_batches(package, scenarios):
    """Construye en memoria los lotes CSV de aceptación de una unidad con origen `volume`."""
    volumes = [item for item in package.get("sources", []) if item.get("kind") == "volume"]
    if not volumes:
        return {}
    source = volumes[0]
    columns = [column["name"] for column in source["columns"]]
    delimiter = source["csv_options"]["delimiter"]
    null_value = source["csv_options"]["null_value"]
    batches = {}
    batch_numbers = sorted({item.get("acceptance_batch", 1) for item in scenarios["scenarios"]})
    for number in batch_numbers:
        buffer = io.StringIO(newline="")
        writer = csv.writer(
            buffer,
            delimiter=delimiter,
            quotechar='"',
            doublequote=True,
            lineterminator="\n",
        )
        writer.writerow(columns)
        for scenario in scenarios["scenarios"]:
            if scenario.get("acceptance_batch", 1) != number:
                continue
            for row in scenario["inputs"][source["id"]]:
                writer.writerow([row.get(column, null_value) for column in columns])
        batches[f"batch_0{number}.csv"] = buffer.getvalue().encode("utf-8")
    return batches


def validate_acceptance_csv(root, domain, unit, schemas=None):
    """Valida sintácticamente los lotes CSV de aceptación; los CSV de `tests/` son libres."""
    prefix = unit_path(domain, unit)
    package = load_document(safe_path(root, f"{prefix}/package.toml"))
    scenarios = load_document(safe_path(root, f"{prefix}/data-scenarios.toml"))
    validate_package(package, schemas)
    validate_scenarios(package, scenarios, schemas)
    volumes = [item for item in package.get("sources", []) if item.get("kind") == "volume"]
    if package["schema_version"] == "0.2" and volumes:
        source = volumes[0]
        batches = render_acceptance_csv_batches(package, scenarios)
        for number, raw in enumerate(batches.values(), start=1):
            parsed = validate_csv_text(raw, source)
            expected_count = sum(
                len(item["inputs"][source["id"]])
                for item in scenarios["scenarios"]
                if item.get("acceptance_batch", 1) == number
            )
            if len(parsed) - 1 != expected_count:
                raise ToolError("invalid_schema", CSV_SYNTAX_ERROR)
    return {
        "status": "completed",
        "error_code": None,
        "diagnosis": "Contratos ETL coherentes.",
    }


def validate_contracts(root, domain, unit, change, ratified=None, schemas=None):
    """Contrasta los tres artefactos de PR 1 con el requerimiento ratificado."""
    prefix = unit_path(domain, unit)
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", change):
        raise ToolError("invalid_schema", "Nombre de cambio inválido.")
    package = load_document(safe_path(root, f"{prefix}/package.toml"))
    scenarios = load_document(safe_path(root, f"{prefix}/data-scenarios.toml"))
    tasks_path = safe_path(root, f"openspec/changes/{change}/tasks.md")
    # Tras el archivo, se conserva el expediente aprobado en el directorio fechado.
    if not tasks_path.exists():
        archive = safe_path(root, "openspec/changes/archive")
        matches = sorted(archive.glob(f"????-??-??-{change}/tasks.md"))
        if len(matches) != 1:
            raise ToolError("invalid_schema", "No se encuentra un expediente de tareas único.")
        tasks_path = safe_path(root, matches[0].relative_to(root).as_posix())
    tasks = parse_tasks(tasks_path.read_text(encoding="utf-8"))
    validate_package(package, schemas)
    sanitize(ratified)
    validate_scenarios(package, scenarios, schemas)
    map_path = safe_path(root, f"{prefix}/scenario-map.toml")
    if map_path.is_file():
        mapping = load_document(map_path)
        if mapping.get("schema_version") != package["schema_version"]:
            raise ToolError(
                "invalid_schema",
                "Los contratos TOML de la unidad no comparten la misma versión.",
            )
    validate_schema(tasks, "tasks.schema.json", schemas)
    if ratified is not None:
        _validate_against_ratified(package, ratified, schemas)
    if (
        package["domain"],
        package["unit"],
        scenarios["unit"],
        tasks["unit"],
        tasks["change"],
    ) != (domain, unit, unit, unit, change):
        raise ToolError("invalid_schema", "Los artefactos no corresponden a la unidad y cambio.")
    return {
        "status": "completed",
        "error_code": None,
        "diagnosis": "Contratos ETL coherentes.",
    }


def main():
    """Expone la validación autónoma con referencia ratificada explícita."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Raíz ETL.")
    parser.add_argument("--domain", required=True, help="Código del dominio.")
    parser.add_argument("--unit", required=True, help="Código de la unidad.")
    parser.add_argument("--change", required=True, help="Cambio aprobado.")
    parser.add_argument(
        "--ratified",
        help="JSON ratificado externo, obligatorio en la fábrica; ausente en CI.",
    )
    parser.add_argument("--output", help="Fragmento JSON del resultado.")
    args = parser.parse_args()
    result = validate_contracts(
        args.root.resolve(),
        args.domain,
        args.unit,
        args.change,
        load_document(args.ratified) if args.ratified else None,
    )
    if args.output:
        write_json(args.output, result)
    print("Contratos ETL validados.")


if __name__ == "__main__":
    sys.exit(cli_entry(main, "contract_check"))
