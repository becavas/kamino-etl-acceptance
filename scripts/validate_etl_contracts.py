"""Valida los contratos TOML, tareas Markdown y salidas ratificadas de una ETL."""

import argparse
import re
import sys
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    load_document,
    safe_path,
    sanitize,
    unit_path,
    validate_schema,
    write_json,
)

SECTIONS = {
    "Contexto": "context",
    "Rutas permitidas": "allowed_paths",
    "Rutas prohibidas": "forbidden_paths",
    "Pruebas requeridas": "required_tests",
    "Implementación": "implementation",
    "Criterios de verificación": "verification_criteria",
}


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


def validate_package(package, schemas=None):
    """Comprueba el esquema y los nombres lógicos de las tablas y columnas."""
    sanitize(package)
    validate_schema(package, "package.schema.json", schemas)
    for item in package["sources"] + package["outputs"]:
        if not re.fullmatch(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*", item["table"]):
            raise ToolError("invalid_schema", "Una tabla no tiene nombre lógico de dos niveles.")
    names = []
    for output in package["outputs"]:
        names.append(output["table"])
        columns = [column["name"] for column in output["columns"]]
        if len(columns) != len(set(columns)) or not set(output["primary_key"]) <= set(columns):
            raise ToolError("invalid_schema", "Columnas repetidas o clave primaria desconocida.")
        if not output["table"].startswith(output["layer"] + "."):
            raise ToolError(
                "output_contract_violation",
                "La tabla no pertenece a la capa declarada.",
            )
    if len(names) != len(set(names)):
        raise ToolError("output_contract_violation", "Hay salidas repetidas.")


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
    sanitize(scenarios)
    sanitize(ratified)
    validate_schema(scenarios, "data-scenarios.schema.json", schemas)
    validate_schema(tasks, "tasks.schema.json", schemas)
    actual = [{"table": item["table"], "layer": item["layer"]} for item in package["outputs"]]
    if ratified is not None:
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
    if (
        package["domain"],
        package["unit"],
        scenarios["unit"],
        tasks["unit"],
        tasks["change"],
    ) != (domain, unit, unit, unit, change):
        raise ToolError("invalid_schema", "Los artefactos no corresponden a la unidad y cambio.")
    output = next(
        (item for item in package["outputs"] if item["table"] == scenarios["target_table"]),
        None,
    )
    if output is None or output["comparator"] != scenarios["comparator"]:
        raise ToolError(
            "output_contract_violation",
            "El objetivo o comparador del escenario difiere.",
        )
    identifiers = [item["id"] for item in scenarios["scenarios"]]
    if len(set(identifiers)) != len(identifiers):
        raise ToolError("invalid_schema", "Los identificadores de escenario están repetidos.")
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
    sys.exit(cli_entry(main))
