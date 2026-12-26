"""Ejecuta OpenSpec 2.4.1 y registra sus operaciones deterministas reales."""

import argparse
import re
import sys
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    run_command,
    safe_path,
    utc_now,
    write_json,
)

OPEN_SPEC_VERSION = "2.4.1"


def run_openspec(root, step, change):
    """Valida o aplica y archiva deltas mediante el comando oficial archive."""
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", change):
        raise ToolError("invalid_schema", "Nombre de cambio inválido.")
    version = run_command(["openspec", "--version"], root)
    if version.returncode or version.stdout.strip() != OPEN_SPEC_VERSION:
        raise ToolError(
            "openspec_version_mismatch",
            "Se requiere OpenSpec 2.4.1 instalado y fijado.",
        )
    started = utc_now()
    validate = ["openspec", "validate", "--all", "--strict", "--no-interactive"]
    steps = []
    active = safe_path(root, f"openspec/changes/{change}")
    archive = safe_path(root, "openspec/changes/archive")
    archived = list(archive.glob(f"????-??-??-{change}"))
    if len(archived) > 1 or (active.exists() and archived):
        raise ToolError("openspec_failed", "Existe una colisión entre expedientes del cambio.")
    if step == "propose" and not active.is_dir():
        raise ToolError("openspec_failed", "No existe una propuesta activa para este cambio.")
    if not active.is_dir() and not archived:
        raise ToolError("openspec_failed", "No existe el expediente solicitado.")
    if step in {"apply", "archive"}:
        # archive aplica los deltas y mueve el expediente de forma conjunta.
        if not archived:
            process = run_command(["openspec", "archive", change, "--yes"], root)
            if process.returncode:
                raise ToolError("openspec_failed", "OpenSpec no pudo aplicar y archivar el cambio.")
            archived = list(archive.glob(f"????-??-??-{change}"))
            if active.exists() or len(archived) != 1:
                raise ToolError(
                    "openspec_failed", "OpenSpec no dejó un expediente archivado único."
                )
        for name in ("openspec_apply", "openspec_archive"):
            steps.append(
                {
                    "stage": name,
                    "status": "completed",
                    "started_at": started,
                    "finished_at": utc_now(),
                    "error_code": None,
                    "diagnosis": "Deltas aplicados y expediente archivado por OpenSpec.",
                }
            )
    if archived:
        checked = run_command(
            ["openspec", "validate", "--archived", "--strict", "--no-interactive"], root
        )
        if checked.returncode:
            raise ToolError(
                "openspec_failed", "OpenSpec no pudo verificar el expediente archivado."
            )
    process = run_command(validate, root)
    if process.returncode:
        raise ToolError("proposal_validation_failed", "La validación estricta de OpenSpec falló.")
    if step == "propose":
        steps.append(
            {
                "stage": "openspec_propose",
                "status": "completed",
                "started_at": started,
                "finished_at": utc_now(),
                "error_code": None,
                "diagnosis": "Propuesta validada.",
            }
        )
    status = "archived" if archived else "proposed"
    return {
        "openspec_steps": steps,
        "openspec_change": {
            "name": change,
            "status": status,
            "path": "openspec/specs/" if status == "archived" else f"openspec/changes/{change}",
        },
        "test_results": [
            {
                "suite": "openspec",
                "command": " ".join(validate),
                "result": "green",
                "passed_count": 1,
                "failed_count": 0,
                "failed_cases": [],
                "executed_at": utc_now(),
            }
        ],
    }


def main():
    """Expone validación y ciclo de archivo sin inventar un comando apply."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Raíz ETL.")
    parser.add_argument(
        "--step",
        required=True,
        choices=["validate", "propose", "apply", "archive"],
        help="apply y archive ejecutan juntos aplicación de deltas y archivo.",
    )
    parser.add_argument("--change", required=True, help="Cambio aprobado.")
    parser.add_argument("--output", required=True, help="Fragmento JSON de evidencia.")
    args = parser.parse_args()
    write_json(args.output, run_openspec(args.root, args.step, args.change))
    print("Operación de OpenSpec validada.")


if __name__ == "__main__":
    sys.exit(cli_entry(main, "openspec_run"))
