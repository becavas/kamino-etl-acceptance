"""Ejecuta OpenSpec 2.4.1 y registra sus operaciones deterministas reales."""

import argparse
import hashlib
import json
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

# Huella de cada instantánea escrita en este proceso; el arnés la coteja antes de subirla.
SNAPSHOTS = {}

OPEN_SPEC_VERSION = "2.4.1"


def _snapshot(root, step, change, output, role, validated):
    from capture_bundle import MAX_BODY_BYTES, read_body, write_bundle
    from masking import mask_text

    substep = "openspec_propose" if step == "propose" else "openspec_archive"
    metadata = {"substep": substep, "change": change, "validated": validated}
    try:
        archives = safe_path(root, "openspec/changes/archive")
        archived = sorted(archives.glob(f"????-??-??-{change}")) if step != "propose" else []
        if len(archived) > 1:
            raise ValueError
        change_dir = (
            safe_path(root, archived[0].relative_to(root))
            if archived
            else safe_path(root, f"openspec/changes/{change}")
        )
        if not change_dir.is_dir():
            return
        specs = safe_path(root, change_dir.relative_to(root) / "specs")
        deltas = sorted(specs.glob("*/spec.md"))
        if archived:
            paths = sorted(
                path for path in change_dir.rglob("*") if not path.is_dir() or path.is_symlink()
            )
            paths.extend(
                root / "openspec/specs" / delta.parent.name / "spec.md" for delta in deltas
            )
        else:
            paths = [change_dir / "proposal.md", change_dir / "tasks.md", *deltas]
        records = [json.dumps(metadata) + "\n"]
        files = []
        total = len(records[0])
        incomplete = not validated or not deltas or (step != "propose" and not archived)
        for path in paths:
            relative = path.relative_to(root).as_posix()
            try:
                raw = read_body(safe_path(root, relative))
            except FileNotFoundError:
                incomplete = True
                continue
            body, _ = mask_text(raw.decode("utf-8"))
            masked_path, _ = mask_text(relative)
            entry = {"path": masked_path, "sha256": hashlib.sha256(body.encode()).hexdigest()}
            line = json.dumps({**entry, "body": body}) + "\n"
            total += len(line)
            if total > MAX_BODY_BYTES:
                raise OverflowError
            files.append(entry)
            records.append(line)
        metadata["files"] = files
        body = "".join(records).encode("utf-8")
        piece = (
            (body, "partial", "snapshot_incomplete", metadata)
            if incomplete
            else (body, "available", None, metadata)
        )
    except OverflowError:
        piece = (None, "blocked", "too_large", metadata)
    except (OSError, ValueError, ToolError):
        piece = (None, "blocked", "redaction_blocked", metadata)
    SNAPSHOTS[Path(output)] = write_bundle(output, role, {"openspec": piece})


def run_openspec(root, step, change, *, capture_output=None, capture_role=None):
    """Valida o archiva y conserva, cuando se solicita, una instantánea saneada."""
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", change):
        raise ToolError("invalid_schema", "Nombre de cambio inválido.")
    validated = False
    try:
        result = _run_openspec(root, step, change)
        validated = True
        return result
    finally:
        if capture_output is not None and capture_role and step != "validate":
            try:
                _snapshot(
                    Path(root).resolve(), step, change, capture_output, capture_role, validated
                )
            except (OSError, KeyError, ValueError):
                print("No se pudo preparar la captura de OpenSpec.", file=sys.stderr)


def _run_openspec(root, step, change):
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
