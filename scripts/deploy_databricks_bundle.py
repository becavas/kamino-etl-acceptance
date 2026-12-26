"""Despliega el commit aprobado mediante bundles y OIDC, sin credenciales persistentes.

Un contrato 0.1 lanza el Job con `bundle run`. Uno 0.2 lo lanza con `bundle summary`,
`jobs run-now` y `jobs get-run` (contratos-piloto-2.md, §7.3): así conserva la corrida y el detalle
de sus tareas también cuando falla. En DEV escribe en el expediente de prueba; en CERTI, en las
tablas reales. Con `--check-contract` solo comprueba el contrato, sin credenciales.
"""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from emit_evidence import (
    DATABRICKS_CLI_MISSING,
    DATABRICKS_ERROR_MESSAGES,
    DATABRICKS_TIMEOUT,
    DATABRICKS_UNREADABLE,
    JOB_RUN_CANCELED,
    JOB_RUN_FAILED,
    JOB_RUN_STOPPED,
    JOB_RUN_UNFINISHED,
    ToolError,
    cli_entry,
    databricks_diagnosis,
    databricks_failure_code,
    databricks_log_detail,
    failure_fragment,
    load_document,
    run_command,
    safe_path,
    unit_path,
    write_json,
)
from unit_names import JOB_TIMEOUT_SECONDS
from validate_etl_contracts import validate_package

FAULT_ID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
# Fallos que este script sabe simular y entornos donde se admiten.
FAULT_ENVIRONMENTS = {
    "databricks_unavailable": "dev",
    "certi_environment_unavailable": "certi",
}
# `<requerimiento>_v<versión>_e<ejecución>` (contratos-piloto-2.md, §6.1). Excluye `none`, el valor
# con el que el Job escribe en las tablas reales.
DOSSIER_SCHEMA = re.compile(r"(?=.{1,63}\Z)[a-z][a-z0-9_]*_v[1-9]\d*_e[1-9]\d*", re.ASCII)
DOSSIER_CATALOG = re.compile(r"[a-z][a-z0-9_]{0,62}")
RUNNER_TIMEOUT_SECONDS = 30 * 60
# Tiempo reservado en el runner para preparar, comprobar el expediente, verificar y publicar.
RUNNER_RESERVE_SECONDS = 360
DEPLOY_TIMEOUT_SECONDS = RUNNER_TIMEOUT_SECONDS - RUNNER_RESERVE_SECONDS
# Databricks corta la corrida a los JOB_TIMEOUT_SECONDS. Se esperan dos minutos más para leer ese
# final, y no un plazo agotado aquí. El SDK de la CLI reintenta varios minutos si no se acota cada
# orden (https://github.com/databricks/databricks-sdk-go/blob/v0.212.0/config/config.go#L222,
# consultado el 2026-12-24).
JOB_POLL_SECONDS = JOB_TIMEOUT_SECONDS + 120
JOB_POLL_INTERVAL_SECONDS = 10
CLI_TIMEOUT_SECONDS = 120
# Estados finales de `runs/get` en `status.termination_details.code` y en el formato anterior
# `state.life_cycle_state` / `state.result_state` (API de Jobs, consultada el 2026-12-26:
# https://docs.databricks.com/api/jobs/v2/get-run). Lo que no está en TASK_STATUS es un fallo.
LEGACY_TERMINAL_STATES = {"TERMINATED", "SKIPPED", "INTERNAL_ERROR"}
TASK_STATUS = {
    "SUCCESS": "succeeded",
    "CANCELED": "cancelled",
    "USER_CANCELED": "cancelled",
    "SKIPPED": "skipped",
    "UPSTREAM_FAILED": "skipped",
    "UPSTREAM_CANCELED": "skipped",
    "EXCLUDED": "skipped",
}
# Estado del despliegue y causa según cómo acabó la corrida. `CANCELED` y `TIMEDOUT` son paradas de
# la plataforma, por ejemplo por superar el plazo del Job; `USER_CANCELED`, la de una persona.
RUN_OUTCOMES = {
    "CANCELED": ("failed", JOB_RUN_STOPPED),
    "TIMEDOUT": ("failed", JOB_RUN_STOPPED),
    "USER_CANCELED": ("cancelled", JOB_RUN_CANCELED),
}


def oidc_environment():
    """Exige federación explícita y evita perfiles locales de autenticación."""
    if os.environ.get("DATABRICKS_AUTH_TYPE") != "github-oidc" or not all(
        os.environ.get(name) for name in ("DATABRICKS_HOST", "DATABRICKS_CLIENT_ID")
    ):
        raise ToolError("oidc_required", "Se requiere la identidad OIDC del Environment.")
    return dict(os.environ, DATABRICKS_CONFIG_FILE=os.devnull)


class InjectedFaultError(ToolError):
    """Fallo simulado y autorizado; la evidencia lo marca con su identificador."""

    def __init__(self, code, message, operation, fault):
        """Conserva la inyección junto al código y la causa que tendría el fallo real."""
        super().__init__(code, message, operation)
        self.fault = fault


def requested_fault(environment, variables):
    """Lee la inyección del despacho; fuera de la aceptación habilitada la rechaza."""
    fault = {
        "id": variables.get("FAULT_INJECTION_ID", ""),
        "fault_code": variables.get("FAULT_CODE", ""),
    }
    if not any(fault.values()):
        return None
    if variables.get("ACCEPTANCE_FAULT_INJECTION") != "enabled":
        raise ToolError(
            "invalid_input", "La inyección de fallos no está habilitada en este repositorio."
        )
    admitted = environment == FAULT_ENVIRONMENTS.get(fault["fault_code"])
    if not admitted or not FAULT_ID.fullmatch(fault["id"]):
        raise ToolError("invalid_input", "La inyección de fallos está incompleta o no es válida.")
    if variables.get("GITHUB_RUN_ATTEMPT", "1") != "1":
        # Repetir el run en GitHub reenvía las mismas entradas: el fallo ya se consumió.
        print("Fallo inyectado ya consumido en el primer intento del run; no se repite.")
        return None
    return fault


def requested_dossier(catalog, schema):
    """Valida el expediente del despacho; vacío significa contrato 0.1, sin expediente."""
    if not schema:
        return None
    if not DOSSIER_SCHEMA.fullmatch(schema) or not DOSSIER_CATALOG.fullmatch(catalog):
        raise ToolError("invalid_input", "El nombre del expediente no es válido.")
    return {"catalog": catalog, "dossier_schema": schema}


def require_approved_checkout(root, expected_commit_sha):
    """Exige que HEAD sea el commit aprobado y que el árbol esté limpio."""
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


def _simulated_outage(command, fault):
    """Devuelve la respuesta de la CLI, sin ejecutar la orden."""
    print(f"Fallo inyectado {fault['id']}: la orden no se envía a Databricks.")
    stderr = (
        "Error: API request failed with 503 Service Unavailable"
        if fault["fault_code"] == "databricks_unavailable"
        else "Error: API request failed with 403 Forbidden"
    )
    return subprocess.CompletedProcess(command, 1, "", stderr)


def _run_bundle(action, arguments, root, env, fault=None, deadline=None):
    command = ["databricks", "bundle", action, *arguments]
    return _run_databricks(
        command, action, root, env, fault, timeout=_cli_timeout(deadline, action)
    )


def _operation(action):
    return "databricks_job_run" if action == "run" else "databricks_bundle_deploy"


def _cli_timeout(deadline, action):
    """Acota cada orden al tiempo restante antes de la reserva para verificar y emitir."""
    if deadline is None:
        return None
    remaining = deadline - time.monotonic()
    if remaining <= 1e-6:
        if action == "run":
            raise ToolError("deployment_failed", JOB_RUN_UNFINISHED, "databricks_job_run")
        raise ToolError(
            "databricks_unavailable",
            f"{DATABRICKS_ERROR_MESSAGES[action]} {DATABRICKS_TIMEOUT}",
            _operation(action),
        )
    return min(CLI_TIMEOUT_SECONDS, remaining)


def _decode_output(stream):
    if isinstance(stream, bytes):
        return stream.decode("utf-8", errors="replace")
    return stream or ""


def _run_databricks(command, action, root, env, fault=None, timeout=None):
    operation = _operation(action)
    try:
        if fault:
            result = _simulated_outage(command, fault)
        elif timeout is None:
            result = run_command(command, root, env)
        else:
            result = run_command(command, root, env, timeout)
    except subprocess.TimeoutExpired as error:
        print(
            databricks_log_detail(
                action, _decode_output(error.stderr), _decode_output(error.stdout)
            )
        )
        raise ToolError(
            "databricks_unavailable",
            f"{DATABRICKS_ERROR_MESSAGES[action]} {DATABRICKS_TIMEOUT}",
            operation,
        ) from error
    except OSError as error:
        raise ToolError(
            "deployment_failed",
            f"{DATABRICKS_ERROR_MESSAGES[action]} {DATABRICKS_CLI_MISSING}",
            operation,
        ) from error
    if result.returncode:
        # El detalle solo queda en el log del run; la evidencia recibe una causa cerrada.
        print(databricks_log_detail(action, result.stderr, result.stdout))
        code = databricks_failure_code(result.stderr)
        cause = databricks_diagnosis(action, result.stderr, result.stdout)
        if fault:
            raise InjectedFaultError(code, cause, operation, fault)
        raise ToolError(code, cause, operation)
    return result


def _unreadable(action):
    message = f"{DATABRICKS_ERROR_MESSAGES[action]} {DATABRICKS_UNREADABLE}"
    return ToolError("deployment_failed", message, _operation(action))


def _json_object(result, action):
    try:
        value = json.loads(result.stdout)
    except ValueError as error:
        raise _unreadable(action) from error
    if not isinstance(value, dict):
        raise _unreadable(action)
    return value


def _positive(value):
    """Databricks usa 0 en lo que no llegó a ocurrir: se trata como desconocido."""
    return value if type(value) is int and value > 0 else None


def _instant(milliseconds):
    elapsed = _positive(milliseconds)
    if elapsed is None:
        return None
    instant = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=elapsed)
    return instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _legacy_termination(item):
    """Lee el final en `state` cuando la respuesta no trae `status` (API de Jobs `runs/get`)."""
    state = item.get("state")
    if not isinstance(state, dict):
        return None
    life_cycle = state.get("life_cycle_state")
    if life_cycle is not None and life_cycle not in LEGACY_TERMINAL_STATES:
        return None
    if state.get("result_state"):
        return str(state["result_state"])
    if life_cycle in {"SKIPPED", "INTERNAL_ERROR"}:
        return life_cycle
    return "UNKNOWN" if life_cycle == "TERMINATED" else None


def _termination(item):
    """Devuelve el código final de una corrida o tarea, o None si no ha terminado.

    Prioriza `status` y recurre a `state.result_state` si falta el formato moderno
    (https://docs.databricks.com/api/jobs/v2/get-run, consultada el 2026-12-24).
    """
    status = item.get("status")
    if isinstance(status, dict) and status.get("state"):
        if status["state"] != "TERMINATED":
            return None
        details = status.get("termination_details")
        if isinstance(details, dict) and details.get("code"):
            return str(details["code"])
        return _legacy_termination(item) or "UNKNOWN"
    return _legacy_termination(item)


def _task_runs(detail, run_id, batch, task_keys):
    """Resume las tareas del contrato sin mensajes de Databricks, que pueden citar datos."""
    rows = []
    tasks = detail.get("tasks")
    for task in tasks if isinstance(tasks, list) else []:
        if not isinstance(task, dict) or task.get("task_key") not in task_keys:
            continue
        code = _termination(task)
        rows.append(
            {
                "job_run_id": run_id,
                "batch": batch,
                "task_key": task["task_key"],
                "task_run_id": _positive(task.get("run_id")),
                "status": "unknown" if code is None else TASK_STATUS.get(code, "failed"),
                "started_at": _instant(task.get("start_time")),
                "finished_at": _instant(task.get("end_time")),
                "execution_duration_ms": _positive(task.get("execution_duration")),
            }
        )
    return rows


def _job_id(domain, unit, target, root, env, deadline=None):
    """Lee el identificador del Job recién desplegado; el resumen lo da como texto."""
    command = ["databricks", "bundle", "summary", "-t", target, "--output", "json"]
    result = _run_databricks(command, "deploy", root, env, timeout=_cli_timeout(deadline, "deploy"))
    value = _json_object(result, "deploy")
    for key in ("resources", "jobs", f"etl_{domain}_{unit}".replace("-", "_"), "id"):
        value = value.get(key) if isinstance(value, dict) else None
    if not re.fullmatch(r"[1-9][0-9]*", str(value)):
        raise _unreadable("deploy")
    return int(value)


def _wait_for_run(run_id, root, env, deadline=None):
    """Sondea la corrida hasta que termine; devuelve el último detalle y el error que lo impidió.

    Una indisponibilidad pasajera no abandona una corrida que sigue viva: se vuelve a preguntar
    hasta agotar el plazo, acotando cada llamada y cada pausa al tiempo restante.
    """
    command = ["databricks", "jobs", "get-run", str(run_id), "--output", "json"]
    poll_deadline = time.monotonic() + JOB_POLL_SECONDS
    if deadline is not None:
        poll_deadline = min(poll_deadline, deadline)
    detail = {}
    failure = None
    while True:
        remaining = poll_deadline - time.monotonic()
        if remaining <= 1e-6:
            unfinished = ToolError("deployment_failed", JOB_RUN_UNFINISHED, "databricks_job_run")
            return detail, failure or unfinished
        try:
            result = _run_databricks(
                command, "run", root, env, timeout=min(CLI_TIMEOUT_SECONDS, remaining)
            )
            detail = _json_object(result, "run")
            failure = None
        except ToolError as error:
            if error.code != "databricks_unavailable":
                return detail, error
            failure = error
        if failure is None and _termination(detail) is not None:
            return detail, None
        remaining = poll_deadline - time.monotonic()
        if remaining <= 1e-6:
            unfinished = ToolError("deployment_failed", JOB_RUN_UNFINISHED, "databricks_job_run")
            return detail, failure or unfinished
        time.sleep(min(JOB_POLL_INTERVAL_SECONDS, remaining))


def _run_job(request, deployment, batch, task_keys, root, env, fault=None, deadline=None):
    """Lanza una corrida, la espera y anota su resultado en `deployment`, también si falla."""
    deployment["status"] = "failed"
    # Con `--json`, la CLI 1.32.0 no admite el identificador del Job como argumento.
    command = ["databricks", "jobs", "run-now", "--no-wait", "--json", json.dumps(request)]
    result = _run_databricks(
        [*command, "--output", "json"],
        "run",
        root,
        env,
        fault,
        timeout=_cli_timeout(deadline, "run"),
    )
    run_id = _positive(_json_object(result, "run").get("run_id"))
    if run_id is None:
        raise _unreadable("run")
    deployment |= {"databricks_job_run_id": run_id, "status": "unknown"}
    detail, failure = _wait_for_run(run_id, root, env, deadline)
    deployment["task_runs"] += _task_runs(detail, run_id, batch, task_keys)
    if failure:
        raise failure
    code = _termination(detail)
    print(f"Corrida {run_id} del Job terminada.")
    if code != "SUCCESS":
        deployment["status"], cause = RUN_OUTCOMES.get(code, ("failed", JOB_RUN_FAILED))
        raise ToolError("deployment_failed", cause, "databricks_job_run")
    deployment["status"] = "succeeded"


def _idempotency_token(dispatch, ordinal):
    """Un reenvío de la misma petición no lanza dos corridas; otro run o intento, sí."""
    return hashlib.sha256(":".join((*dispatch, str(ordinal))).encode()).hexdigest()


def previous_deployment(path):
    """Lee el despliegue que dejó `deploy_run` en el mismo run; sin él no hay corrida que añadir."""
    try:
        deployment = load_document(path)["deployment"]
        usable = deployment["status"] == "succeeded" and bool(deployment["task_runs"])
    except (OSError, ValueError, KeyError, TypeError):
        usable = False
    if not usable:
        raise ToolError("invalid_input", "Falta el despliegue anterior del mismo run.")
    return deployment


def _require_verifiable(package, domain, unit):
    """Valida el contrato y vincula los contratos 0.2 con la unidad solicitada."""
    belongs_to_unit = (package.get("domain"), package.get("unit")) == (domain, unit)
    if package["schema_version"] == "0.2" and not belongs_to_unit:
        raise ToolError(
            "invalid_schema",
            "El contrato no corresponde a la unidad solicitada.",
            "contract_check",
        )
    try:
        validate_package(package)
    except ToolError as error:
        raise ToolError(error.code, str(error), "contract_check") from error


def _deploy_and_run(root, package, environment, operation, fault, dossier, batch, previous):
    """Despliega un 0.2 y ejecuta su Job, sondeando cada corrida.

    En DEV escribe en el expediente, dos veces si es incremental; con un despliegue previo, el del
    mismo run, solo añade la corrida de la segunda carga. En CERTI no hay expediente, lotes ni
    despliegue previo: una corrida sin parámetros, que escribe en las tablas reales.
    """
    names = ("CORRELATION_KEY", "GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT")
    correlation, run, attempt = (os.environ.get(name, "") for name in names)
    if not all((correlation, run, attempt)):
        raise ToolError("invalid_input", "Falta la identidad del despacho.")
    env = oidc_environment()
    deadline = time.monotonic() + DEPLOY_TIMEOUT_SECONDS
    deployment = previous or {
        "environment": environment,
        "operation": operation,
        "status": "failed",
        "databricks_job_run_id": None,
        "library_version": None,
        "release_tag": None,
        "task_runs": [],
    }
    task_keys = {task["task_key"] for task in package["tasks"]}
    runs = 2 if dossier and package["rerun"]["mode"] == "incremental_merge" else 1
    ordinals = [runs + 1] if previous else range(1, runs + 1)
    try:
        for action in () if previous else ("validate", "deploy"):
            injected = fault if environment == "certi" and action == "validate" else None
            _run_bundle(action, ["-t", environment], root, env, injected, deadline=deadline)
        job_id = _job_id(
            package["domain"], package["unit"], environment, root, env, deadline=deadline
        )
        for ordinal in ordinals:
            request = {
                "job_id": job_id,
                "idempotency_token": _idempotency_token(
                    (correlation, environment, run, attempt), ordinal
                ),
            }
            if dossier:
                request["job_parameters"] = dossier
            _run_job(request, deployment, batch, task_keys, root, env, fault, deadline=deadline)
    except ToolError as error:
        error.deployment = deployment
        raise
    return {"deployment": deployment}


def approved_package(root, expected_commit_sha, domain, unit):
    """Lee el contrato del commit aprobado: exige HEAD, árbol limpio y una versión conocida."""
    prefix = unit_path(domain, unit)
    require_approved_checkout(root, expected_commit_sha)
    contract = safe_path(root, f"{prefix}/package.toml")
    try:
        package = load_document(contract)
    except (OSError, ValueError) as error:
        raise ToolError(
            "invalid_schema",
            "Falta el contrato de la unidad o no se puede leer.",
            "contract_check",
        ) from error
    if package.get("schema_version") not in ("0.1", "0.2"):
        raise ToolError(
            "invalid_schema", "El documento incumple el esquema publicado.", "contract_check"
        )
    return package


def check_contract(root, expected_commit_sha, domain, unit):
    """Valida contratos 0.1 y 0.2 antes de pedir aprobación en CERTI, sin credenciales."""
    package = approved_package(root, expected_commit_sha, domain, unit)
    _require_verifiable(package, domain, unit)
    return {}


def deploy_bundle(
    root,
    environment,
    expected_commit_sha,
    domain,
    unit,
    operation="deploy",
    fault=None,
    dossier=None,
    batch=1,
    previous=None,
):
    """Comprueba HEAD, árbol limpio y contrato antes de validar, desplegar y ejecutar el Job.

    Un fallo inyectado sustituye el lanzamiento del Job, con el bundle ya desplegado. El expediente
    es obligatorio en DEV con 0.2, para no escribir en las tablas reales; no se admite en 0.1 ni en
    CERTI. `batch` es la última carga del expediente y `previous`, el despliegue al que se añade
    una corrida.
    """
    package = approved_package(root, expected_commit_sha, domain, unit)
    current = package["schema_version"] == "0.2"
    if current and (environment, operation) not in {("dev", "deploy"), ("certi", "promote")}:
        raise ToolError(
            "invalid_schema",
            "La operación no admite contratos 0.2 en este ambiente.",
            "contract_check",
        )
    if (current and environment == "dev") != bool(dossier):
        raise ToolError(
            "invalid_input",
            "El expediente no corresponde a la versión del contrato.",
            "contract_check",
        )
    if current:
        _require_verifiable(package, domain, unit)
        if not dossier:
            batch = previous = None
        return _deploy_and_run(
            root, package, environment, operation, fault, dossier, batch, previous
        )
    env = oidc_environment()
    run_id = None
    for action in ("validate", "deploy"):
        injected = fault if environment == "certi" and action == "validate" else None
        _run_bundle(action, ["-t", environment], root, env, injected)
    if operation != "rollback":
        job = f"etl_{domain.replace('-', '_')}_{unit.replace('-', '_')}"
        arguments = ["-t", environment, job, "--output", "json"]
        result = _run_bundle("run", arguments, root, env, fault)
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
    parser.add_argument("--dossier-catalog", default="", help="Catálogo del expediente (0.2).")
    parser.add_argument("--dossier-schema", default="", help="Expediente de prueba; vacío en 0.1.")
    parser.add_argument(
        "--check-contract",
        action="store_true",
        help="Solo comprueba el contrato del commit; no usa credenciales ni despliega.",
    )
    parser.add_argument(
        "--batch",
        type=int,
        choices=[1, 2],
        default=1,
        help="Última carga del expediente cuando empieza la corrida (0.2).",
    )
    parser.add_argument(
        "--previous",
        help="Fragmento del despliegue del mismo run: no despliega, solo añade una corrida (0.2).",
    )
    parser.add_argument("--output", required=True, help="Fragmento JSON de evidencia.")
    args = parser.parse_args()
    commit = (args.root, args.expected_commit_sha, args.domain, args.unit)
    try:
        if args.check_contract:
            result = check_contract(*commit)
        else:
            result = deploy_bundle(
                args.root,
                args.env,
                args.expected_commit_sha,
                args.domain,
                args.unit,
                args.operation,
                requested_fault(args.env, os.environ),
                requested_dossier(args.dossier_catalog, args.dossier_schema),
                args.batch,
                previous_deployment(args.previous) if args.previous else None,
            )
    except ToolError as error:
        operation = "contract_check" if args.check_contract else "databricks_bundle_deploy"
        fragment = failure_fragment(error, operation)
        if isinstance(error, InjectedFaultError):
            fragment["fault_injection"] = error.fault
        if hasattr(error, "deployment"):
            fragment["deployment"] = error.deployment
        write_json(args.output, fragment)
        print(str(error))
        return 1
    write_json(args.output, result)
    if args.check_contract:
        print("El contrato del commit aprobado se puede comprobar.")
        return 0
    print("Despliegue del commit aprobado completado.")


if __name__ == "__main__":
    sys.exit(cli_entry(main, "databricks_bundle_deploy"))
