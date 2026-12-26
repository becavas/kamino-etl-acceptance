"""Comprueba el diff de un papel contra su árbol preparado, incluido el estado Git."""

import argparse
import json
import re
import sys
from pathlib import Path

from emit_evidence import (
    ToolError,
    cli_entry,
    run_command,
    safe_path,
    unit_path,
    utc_now,
    write_json,
)

CACHE_DIRS = {"__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", ".uv_cache"}


def is_cache(path):
    """Reconoce únicamente cachés de las herramientas locales."""
    return bool(CACHE_DIRS.intersection(Path(path).parts)) or path.endswith(".pyc")


def changed_paths(root, base, head=None):
    """Incluye borrados, ambos lados de renombres, índice y archivos sin seguimiento."""
    # Sin detección de renombres, un traslado siempre aporta origen y destino.
    trees = []
    for reference in [base, head] if head else [base]:
        process = run_command(
            ["git", "rev-parse", "--verify", "--end-of-options", reference + "^{tree}"],
            root,
        )
        if process.returncode:
            raise ToolError("lane_violation", "No se pudo resolver un árbol preparado.")
        trees.append(process.stdout.strip())
    flags = run_command(["git", "ls-files", "-v", "-z"], root)
    if flags.returncode or any(
        entry[0].islower() or entry[0] == "S" for entry in flags.stdout.split("\0") if entry
    ):
        raise ToolError("lane_violation", "El índice contiene bits que ocultan cambios.")
    diff = ["git", "diff", "--no-ext-diff", "--no-renames", "--name-only", "-z"]
    commands = [
        [*diff, *trees, "--"],
        [*diff, "--cached", trees[0], "--"],
        [*diff, "--"],
    ]
    result = set()
    for command in commands:
        process = run_command(command, root)
        if process.returncode:
            raise ToolError("lane_violation", "No se pudo comparar el árbol preparado.")
        result.update(filter(None, process.stdout.split("\0")))
    # Las cachés sin seguimiento no forman parte del producto; un cambio versionado sí.
    untracked = run_command(["git", "ls-files", "--others", "-z"], root)
    if untracked.returncode:
        raise ToolError("lane_violation", "No se pudo inspeccionar archivos sin seguimiento.")
    result.update(filter(None, untracked.stdout.split("\0")))
    for path in untracked.stdout.split("\0"):
        if path and is_cache(path):
            safe_path(root, path)
            result.discard(path)
    return sorted(result)


def approved_archive(root, base, change, path):
    """Limita OpenSpec al traslado del expediente aprobado y sus capacidades."""
    active = f"openspec/changes/{change}/"
    if path.startswith("openspec/specs/"):
        source = active + "specs/" + path.removeprefix("openspec/specs/")
        return run_command(["git", "cat-file", "-e", f"{base}:{source}"], root).returncode == 0
    if path.startswith(active):
        if safe_path(root, path).exists():
            return False
        suffix = path.removeprefix(active)
        matches = list(
            safe_path(root, "openspec/changes/archive").glob(f"????-??-??-{change}/{suffix}")
        )
        if len(matches) != 1:
            return False
        target = safe_path(root, matches[0].relative_to(root).as_posix())
        source = path
    else:
        source = active + path.split("/", 4)[4]
        target = safe_path(root, path)
    original = run_command(["git", "show", f"{base}:{source}"], root)
    if original.returncode or not target.is_file():
        return False
    before, after = original.stdout, target.read_text(encoding="utf-8")
    if source.endswith("/tasks.md"):
        before, after = (
            re.sub(r"(?m)^(\s*-\s+)\[[ xX]\]", r"\1[ ]", text) for text in (before, after)
        )
    return before == after


def validate_lane(root, base, role, domain, unit, change, head=None):
    """Exige el carril cerrado del papel, sin atribuirle preparaciones anteriores."""
    prefix = unit_path(domain, unit)
    if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", change):
        raise ToolError("lane_violation", "Nombre de cambio inválido.")
    if role not in {
        "intake",
        "proposal",
        "tests",
        "implementation",
        "repair",
        "ci_pr1",
        "ci_pr2",
    }:
        raise ToolError("lane_violation", "Papel desconocido.")
    paths = changed_paths(root, base, head)
    for path in paths:
        allowed = False
        if role in {"proposal", "ci_pr1"}:
            allowed = path.startswith(f"openspec/changes/{change}/") or path in {
                f"{prefix}/package.toml",
                f"{prefix}/data-scenarios.toml",
            }
        elif role == "tests":
            allowed = path.startswith(f"{prefix}/tests/") or path == f"{prefix}/scenario-map.toml"
        elif role in {"implementation", "repair"}:
            allowed = path.startswith(f"{prefix}/src/")
        elif role == "ci_pr2":
            allowed = (
                path.startswith(
                    (
                        f"{prefix}/src/",
                        f"{prefix}/tests/",
                        "openspec/specs/",
                        f"openspec/changes/{change}/",
                    )
                )
                or path
                in {
                    f"{prefix}/scenario-map.toml",
                    f"resources/{unit.replace('_', '-')}.job.yml",
                }
                or re.match(
                    rf"openspec/changes/archive/\d{{4}}-\d{{2}}-\d{{2}}-{re.escape(change)}/",
                    path,
                )
            )
        if allowed and role == "ci_pr2" and path.startswith("openspec/"):
            allowed = approved_archive(root, base, change, path)
        if not allowed:
            raise ToolError("lane_violation", "El diff contiene archivos fuera del carril.")
        safe_path(root, path)
    return {
        "test_results": [
            {
                "suite": "lane",
                "command": f"validate_lane.py --role {role}",
                "result": "green",
                "passed_count": len(paths),
                "failed_count": 0,
                "executed_at": utc_now(),
                "diagnosis": "Todos los archivos modificados pertenecen al carril.",
                "failed_cases": [],
            }
        ]
    }


def main():
    """Comprueba el carril con base explícita y devuelve código 1 ante desvíos."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Raíz ETL.")
    parser.add_argument(
        "--base", required=True, help="SHA del árbol preparado inmediatamente anterior."
    )
    parser.add_argument(
        "--head",
        help="SHA devuelto por el papel; si falta, compara el estado de trabajo.",
    )
    parser.add_argument(
        "--role",
        required=True,
        choices=["intake", "proposal", "tests", "implementation", "repair"],
    )
    parser.add_argument("--domain", required=True, help="Código del dominio.")
    parser.add_argument("--unit", required=True, help="Código de la unidad.")
    parser.add_argument("--change", required=True, help="Nombre del cambio aprobado.")
    parser.add_argument("--output", help="Fragmento JSON de evidencia.")
    args = parser.parse_args()
    result = validate_lane(
        args.root, args.base, args.role, args.domain, args.unit, args.change, args.head
    )
    if args.output:
        write_json(args.output, result)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    sys.exit(cli_entry(main, "lane_check"))
