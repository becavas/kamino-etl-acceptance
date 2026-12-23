"""Despliega el commit aprobado mediante bundles y OIDC, sin credenciales persistentes."""

import argparse
import json
import os
import re
import sys
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    databricks_diagnosis,
    run_command,
    unit_path,
    write_json,
)


def oidc_environment():
    """Exige federación explícita y evita perfiles locales de autenticación."""
    if os.environ.get("DATABRICKS_AUTH_TYPE") != "github-oidc" or not all(
        os.environ.get(name) for name in ("DATABRICKS_HOST", "DATABRICKS_CLIENT_ID")
    ):
        raise ToolError("oidc_required", "Se requiere la identidad OIDC del Environment.")
    return dict(os.environ, DATABRICKS_CONFIG_FILE=os.devnull)


def _run_bundle(action, arguments, root, env):
    try:
        result = run_command(["databricks", "bundle", action, *arguments], root, env)
    except OSError as error:
        raise ToolError(
            "deployment_failed",
            databricks_diagnosis(action, "Error: No se pudo iniciar la CLI.", ""),
        ) from error
    if result.returncode:
        raise ToolError(
            "deployment_failed", databricks_diagnosis(action, result.stderr, result.stdout)
        )
    return result


def deploy_bundle(root, environment, expected_commit_sha, domain, unit, operation="deploy"):
    """Comprueba HEAD y árbol limpio antes de validar, desplegar y ejecutar el Job."""
    unit_path(domain, unit)
    if not re.fullmatch(r"[0-9a-f]{40}", expected_commit_sha):
        raise ToolError("commit_mismatch", "El commit esperado no es un SHA completo.")
    head = run_command(["git", "rev-parse", "HEAD"], root)
    state = run_command(["git", "status", "--porcelain", "--untracked-files=all"], root)
    if (
        head.returncode
        or head.stdout.strip() != expected_commit_sha
        or state.returncode
        or state.stdout
    ):
        raise ToolError(
            "commit_mismatch", "HEAD o el árbol de trabajo difieren del commit aprobado."
        )
    env = oidc_environment()
    run_id = None
    for action in ("validate", "deploy"):
        _run_bundle(action, ["-t", environment], root, env)
    if operation != "rollback":
        job = f"etl_{domain.replace('-', '_')}_{unit.replace('-', '_')}"
        result = _run_bundle("run", ["-t", environment, job, "--output", "json"], root, env)
        try:
            run_id = json.loads(result.stdout).get("run_id")
        except (ValueError, AttributeError):
            run_id = None
    return {
        "deployment": {
            "environment": environment,
            "operation": operation,
            "status": "succeeded",
            "databricks_job_run_id": run_id,
            "library_version": None,
            "release_tag": None,
        }
    }


def main():
    """Expone despliegue, promoción y rollback sin ejecutar tablas en rollback."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Raíz del bundle.")
    parser.add_argument("--env", required=True, choices=["dev", "certi", "prod", "prod-rollback"])
    parser.add_argument("--expected-commit-sha", required=True, help="Commit aprobado completo.")
    parser.add_argument("--domain", required=True, help="Dominio lógico.")
    parser.add_argument("--unit", required=True, help="Unidad lógica.")
    parser.add_argument("--operation", choices=["deploy", "promote", "rollback"], default="deploy")
    parser.add_argument("--output", required=True, help="Fragmento JSON de evidencia.")
    args = parser.parse_args()
    try:
        result = deploy_bundle(
            args.root, args.env, args.expected_commit_sha, args.domain, args.unit, args.operation
        )
    except ToolError as error:
        write_json(
            args.output,
            {
                "status": "failed",
                "error_code": error.code,
                "diagnosis": str(error),
            },
        )
        print(str(error))
        return 1
    write_json(args.output, result)
    print("Despliegue del commit aprobado completado.")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
