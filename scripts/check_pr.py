"""Comprueba una PR exclusivamente con la base, la rama y su commit."""

import argparse
import re
import sys
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    load_document,
    run_command,
    unit_path,
    validate_schema,
    write_json,
)
from run_openspec_step import run_openspec
from run_quality_gates import run_quality
from validate_etl_contracts import validate_contracts
from validate_lane import validate_lane


def main():
    """Despacha una comprobación corta sin contexto de la fábrica."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--branch", required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument(
        "--check", choices=["lane", "contracts", "openspec", "quality"], required=True
    )
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    parts = args.branch.split("/")
    if len(parts) != 4 or parts[0] not in {"proposal", "product"}:
        raise ToolError("lane_violation", "Rama de PR inválida.")
    phase, domain, unit, change = parts
    comparison = run_command(["git", "merge-base", args.base, "HEAD"], args.root)
    if comparison.returncode:
        raise ToolError("lane_violation", "No se puede resolver la base común de la PR.")
    args.base = comparison.stdout.strip()
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", change):
        raise ToolError("lane_violation", "Cambio de PR inválido.")
    if args.check == "lane":
        result = validate_lane(
            args.root,
            args.base,
            "ci_pr1" if phase == "proposal" else "ci_pr2",
            domain,
            unit,
            change,
        )
    elif args.check == "contracts":
        result = validate_contracts(args.root, domain, unit, change)
        if phase == "product":
            directory = args.root / unit_path(domain, unit)
            mapping = load_document(directory / "scenario-map.toml")
            scenarios = load_document(directory / "data-scenarios.toml")
            validate_schema(mapping, "scenario-map.schema.json")
            if (
                mapping["unit"] != unit
                or {item["scenario_id"] for item in mapping["mappings"]}
                != {item["id"] for item in scenarios["scenarios"]}
                or any(
                    item["output_table"] != scenarios["target_table"]
                    for item in mapping["mappings"]
                )
            ):
                raise ToolError(
                    "incomplete_scenario_coverage", "El mapa no cubre los escenarios aprobados."
                )
    elif args.check == "openspec":
        result = run_openspec(args.root, "validate", change)
    else:
        result = run_quality(args.root, domain, unit)
    write_json(args.output, result)
    return int(result.get("status", "completed") != "completed")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
