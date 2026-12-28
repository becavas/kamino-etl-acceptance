"""Comprueba una PR exclusivamente con la base, la rama y su commit."""

import argparse
import re
import sys
import tomllib
from pathlib import Path

from emit_evidence import (
    CONTROLLED_ERRORS,
    ToolError,
    cli_entry,
    load_document,
    report_failure,
    run_command,
    unit_path,
    write_json,
)
from run_openspec_step import run_openspec
from run_quality_gates import run_quality
from unit_names import (
    validate_migration_calls,
    verify_job_resource,
    verify_names_blocks,
    verify_publication_blocks,
)
from validate_etl_contracts import (
    before_proposal,
    delivered_package,
    incremental_schema_changes,
    validate_acceptance_csv,
    validate_change_preservation,
    validate_contracts,
    validate_scenario_map,
)
from validate_lane import validate_lane

# Operación que se registra cuando falla cada comprobación.
OPERATIONS = {
    "lane": "lane_check",
    "contracts": "contract_check",
    "csv": "contract_check",
    "openspec": "openspec_run",
    "quality": "quality_gates",
}


def common_base(root, base):
    """Exige un único ancestro común, como el paso que protege la configuración del CI."""
    comparison = run_command(["git", "merge-base", "--all", base, "HEAD"], root)
    ancestors = comparison.stdout.split()
    if comparison.returncode or len(ancestors) != 1:
        raise ToolError(
            "ci_merge_base_unavailable", "No se pudo comparar la PR desde una base común única."
        )
    return ancestors[0]


def check(root, branch, base, name):
    """Resuelve la fase desde la rama y ejecuta una única comprobación."""
    parts = branch.split("/")
    if len(parts) != 4 or parts[0] not in {"proposal", "product"}:
        raise ToolError("lane_violation", "Rama de PR inválida.")
    phase, domain, unit, change = parts
    merge_base = common_base(root, base)
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", change):
        raise ToolError("lane_violation", "Cambio de PR inválido.")
    if name == "lane":
        role = "ci_pr1" if phase == "proposal" else "ci_pr2"
        return validate_lane(root, merge_base, role, domain, unit, change)
    if name == "openspec":
        return run_openspec(root, "validate", change)
    if name == "quality":
        return run_quality(root, domain, unit)
    if name == "csv":
        return validate_acceptance_csv(root, domain, unit)
    result = validate_contracts(root, domain, unit, change)
    if phase == "proposal":
        validate_change_preservation(root, merge_base, domain, unit, change)
    if phase == "product":
        prefix = unit_path(domain, unit)
        directory = root / prefix
        package = load_document(directory / "package.toml")
        scenarios = load_document(directory / "data-scenarios.toml")
        mapping = load_document(directory / "scenario-map.toml")
        delivered_mapping = None
        if package["schema_version"] == "0.2" and change.startswith("update-"):
            # PR 1 conserva el mapa entregado por el control de carril.
            prior_map = run_command(
                ["git", "show", f"{merge_base}:{prefix}/scenario-map.toml"], root
            )
            if prior_map.returncode:
                raise ToolError(
                    "incomplete_scenario_coverage",
                    "No se pudo leer el mapa de escenarios entregado.",
                )
            delivered_mapping = tomllib.loads(prior_map.stdout)
        validate_scenario_map(package, scenarios, mapping, delivered_mapping=delivered_mapping)
        verify_names_blocks(root, domain, unit, package)
        # Una unidad entregada antes de este bloque lo recibe en su próximo cambio de producto.
        verify_publication_blocks(root, prefix, package)
        if (
            change.startswith("update-")
            and package.get("rerun", {}).get("mode") == "incremental_merge"
        ):
            reference = before_proposal(root, merge_base, change)
            previous = delivered_package(root, reference, prefix)
            outputs = incremental_schema_changes(previous, package)
            validate_migration_calls(root, prefix, package, outputs)
        verify_job_resource(root, domain, unit, package)
    return result


def main():
    """Despacha una comprobación corta sin contexto de la fábrica."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--branch", required=True)
    parser.add_argument("--base", required=True)
    parser.add_argument("--check", choices=list(OPERATIONS), required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    try:
        result = check(args.root, args.branch, args.base, args.check)
    except CONTROLLED_ERRORS as error:
        # El fragmento conserva la causa: la evidencia de la PR no se queda en un genérico.
        return report_failure(error, OPERATIONS[args.check], args.output)
    write_json(args.output, result)
    return int(result.get("status", "completed") != "completed")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
