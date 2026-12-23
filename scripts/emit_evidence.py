"""Ensambla evidencia validada y reúne las utilidades comunes de los scripts."""

import argparse
import copy
import json
import os
import re
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

DATABRICKS_ERROR_MESSAGES = {
    "validate": "Falló la validación del bundle.",
    "deploy": "Falló el despliegue del bundle.",
    "run": "Falló la ejecución del Job aprobado.",
}
DATABRICKS_DETAIL_LABEL = "Detalle de Databricks (enmascarado): "
DATABRICKS_DETAIL_LIMIT = 800
DEPLOYMENT_STAGES = {"dev", "certi_deploy", "prod_deploy", "rollback"}
ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
ASSIGNMENT_VALUE = (
    r"""["']?\s*[:=]\s*"""
    r"""(?:(?:bearer|basic)\s+)?(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s,;]+)"""
)
SENSITIVE_ASSIGNMENT = (
    r"\b[\w-]*(?:password|secret|token|api[_-]?key|private[_-]?key|authorization)"
    + ASSIGNMENT_VALUE
)
# sanitize conserva la lista histórica: authorization o private_key pueden ser columnas de negocio.
SANITIZE_ASSIGNMENT = r"\b[\w-]*(?:password|secret|token|api[_-]?key)" + ASSIGNMENT_VALUE
QUOTED_VALUE = r""""(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'"""
DATABRICKS_ID_ASSIGNMENT = r"\b[\w-]*(?:client[_-]?id|warehouse[_-]?id)" + ASSIGNMENT_VALUE
LOCAL_PATH = r"""(^|[\s"'=(:\[\x60])(?:/(?!/)|~/)[^\s]+"""


class ToolError(ValueError):
    """Señala un rechazo determinista sin revelar el contenido de entrada."""

    def __init__(self, code, message):
        """Conserva únicamente un código y un diagnóstico públicos."""
        self.code = code
        super().__init__(message)


def utc_now():
    """Devuelve una marca temporal UTC."""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def parse_json(content):
    """Parsea JSON sin claves repetidas ni constantes no finitas."""

    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ToolError("invalid_schema", "Hay claves repetidas en el documento.")
            result[key] = value
        return result

    def reject_constant(_value):
        raise ToolError("invalid_schema", "El JSON contiene un número no finito.")

    return json.loads(content, object_pairs_hook=unique_pairs, parse_constant=reject_constant)


def load_document(path):
    """Lee TOML o JSON utilizando los parsers estrictos de cada formato."""
    path = Path(path)
    if path.suffix == ".toml":
        return tomllib.loads(path.read_text(encoding="utf-8"))
    return parse_json(path.read_text(encoding="utf-8"))


def schema_directory():
    """Localiza esquemas versionados sin depender del directorio de ejecución."""
    local = Path(__file__).resolve().parent.parent / "schemas"
    if local.is_dir():
        return local
    return Path(__file__).resolve().parents[2] / "docs" / "04-contratos"


def validate_schema(value, name, schemas=None):
    """Valida estrictamente un contrato sin imprimir sus valores."""
    schema = load_document((Path(schemas) if schemas else schema_directory()) / name)
    checker = FormatChecker()

    @checker.checks("date-time")
    def is_utc_timestamp(timestamp):
        if not isinstance(timestamp, str):
            return True
        if not re.fullmatch(
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)", timestamp
        ):
            return False
        try:
            return datetime.fromisoformat(timestamp).utcoffset().total_seconds() == 0
        except ValueError:
            return False

    validator = Draft202012Validator(schema, format_checker=checker)
    if next(validator.iter_errors(value), None) is not None:
        raise ToolError("invalid_schema", "El documento incumple el esquema publicado.")


def sanitize(value):
    """Rechaza secretos reconocibles y rutas locales, incluso dentro de texto."""
    if isinstance(value, dict):
        for key, item in value.items():
            if re.search(
                r"(?i)(password|secret|token|api[_-]?key|private[_-]?key|authorization)",
                key,
            ):
                raise ToolError("invalid_schema", "El documento contiene una clave sensible.")
            sanitize(item)
    elif isinstance(value, list):
        for item in value:
            sanitize(item)
    elif isinstance(value, str) and re.search(
        r"(?i)(\b(?:sk-|ghp_|github_pat_|AKIA)[a-z0-9_-]{8,}|"
        r"-----BEGIN .*PRIVATE KEY|\bBearer\s+\S+|"
        r"file://|\b[a-z]:[\\/]|\\\\[^\s]+|"
        rf"{SANITIZE_ASSIGNMENT}|{LOCAL_PATH})",
        value,
    ):
        raise ToolError("invalid_schema", "El documento contiene un secreto o una ruta local.")


def mask_databricks_detail(text, mask_quoted=False):
    """Sanea exclusivamente texto del CLI antes de publicarlo o ensamblarlo."""
    text = ANSI_ESCAPE.sub("", text)
    text = re.sub(
        r"-----BEGIN [^\n]*PRIVATE KEY-----.*?-----END [^\n]*PRIVATE KEY-----",
        "<oculto>",
        text,
        flags=re.DOTALL,
    )
    text = "".join(char for char in text if char.isprintable() or char in "\n\r\t")
    lines = [re.split(r"\b(?:Config|Env):", line, maxsplit=1)[0] for line in text.splitlines()]
    text = " ".join(" ".join(lines).split())
    text = re.sub(r"""\b(?:[a-z][a-z0-9+.-]*://|www\.)[^\s<>"']+""", "<oculto>", text, flags=re.I)
    text = re.sub(r"[\w.+%'-]+@[\w.-]+\.[a-z]{2,}", "<oculto>", text, flags=re.I)
    # También protege valores conocidos aunque sean más cortos que los patrones.
    for name in (
        "DATABRICKS_HOST",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CLIENT_SECRET",
        "DATABRICKS_TOKEN",
        "DATABRICKS_SQL_WAREHOUSE_ID",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
        "ACTIONS_RUNTIME_TOKEN",
        "GITHUB_TOKEN",
        "GH_TOKEN",
    ):
        if os.environ.get(name):
            text = text.replace(os.environ[name], "<oculto>")
    patterns = (
        SENSITIVE_ASSIGNMENT,
        DATABRICKS_ID_ASSIGNMENT,
        r"\bBearer\s+\S+",
        r"\b(?:sk-|ghp_|github_pat_|AKIA)[a-z0-9_-]{8,}",
        r"\b(?:[a-z0-9_-]+\.)*azuredatabricks\.net\b|\badb-[a-z0-9_.-]+",
        r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
        r"[a-z0-9_.-]{24,}",
        r"[0-9a-f]{16,}",
        r"\d{6,}",
        r"\b[a-z]:[\\/]\S+|\\\\\S+|~/\S+",
    )
    for pattern in patterns:
        text = re.sub(pattern, "<oculto>", text, flags=re.I)
    if mask_quoted:
        # En `run` la CLI repite el StateMessage del Job, que puede citar valores de negocio.
        text = re.sub(QUOTED_VALUE, "<oculto>", text)
    text = re.sub(LOCAL_PATH, r"\1<oculto>", text)
    text = "".join(char for char in text if char.isprintable())[:DATABRICKS_DETAIL_LIMIT]
    try:
        sanitize(text)
    except ToolError:
        return "Detalle omitido por el saneamiento."
    return text or "La CLI no devolvió detalle público."


def databricks_diagnosis(action, stderr, stdout):
    """Selecciona errores de la CLI o las últimas cinco líneas y devuelve texto público."""
    output = ANSI_ESCAPE.sub("", f"{stderr or ''}\n{stdout or ''}")
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    selected = [line for line in lines if line.startswith("Error:")] or lines[-5:]
    detail = mask_databricks_detail("\n".join(selected), mask_quoted=action == "run")
    return f"{DATABRICKS_ERROR_MESSAGES[action]} {DATABRICKS_DETAIL_LABEL}{detail}"


def _public_deployment_diagnosis(value):
    # Solo se conserva el diagnóstico específico del productor de despliegues;
    # volver a enmascararlo evita confiar ciegamente en el fragmento JSON.
    if (
        value.get("stage") not in DEPLOYMENT_STAGES
        or value.get("status") != "failed"
        or value.get("error_code") != "deployment_failed"
    ):
        return None
    diagnosis = value.get("diagnosis")
    if isinstance(diagnosis, str):
        for action, message in DATABRICKS_ERROR_MESSAGES.items():
            prefix = f"{message} {DATABRICKS_DETAIL_LABEL}"
            if diagnosis.startswith(prefix):
                detail = diagnosis.removeprefix(prefix)
                return prefix + mask_databricks_detail(detail, mask_quoted=action == "run")
    return None


def failure_message(case):
    """Conserva solo el tipo de excepción, nunca el texto del fallo JUnit."""
    node = case.find("failure")
    if node is None:
        node = case.find("error")
    text = node.get("message", "") if node is not None else ""
    if text.startswith("assert "):
        text = "AssertionError"
    return public_text({"message": text})["message"]


def read_junit(path):
    """Lee XML acotado, sin DTD ni entidades declaradas por el productor."""
    content = Path(path).read_bytes()
    if (
        len(content) > 16 * 1024 * 1024
        or b"<!DOCTYPE" in content.upper()
        or b"<!ENTITY" in content.upper()
    ):
        raise ToolError("test_environment_error", "El informe JUnit contiene contenido prohibido.")
    try:
        parser = ET.XMLParser()
        parser.feed(content)
        return list(parser.close().iter("testcase"))
    except ET.ParseError as error:
        raise ToolError("test_environment_error", "El informe JUnit no es XML válido.") from error


def safe_path(root, relative):
    """Resuelve una ruta relativa sin travesías ni componentes enlazados."""
    root = Path(root).resolve()
    relative = str(relative)
    parts = relative.split("/")
    if (
        not relative
        or any(char in relative for char in "\\\r\n\0")
        or any(p in {"", ".", ".."} for p in parts)
    ):
        raise ToolError("lane_violation", "Ruta relativa no autorizada.")
    path = root
    for part in parts:
        path = path / part
        if path.is_symlink():
            raise ToolError("lane_violation", "No se permiten enlaces simbólicos.")
    if not path.resolve().is_relative_to(root):
        raise ToolError("lane_violation", "La ruta sale del árbol autorizado.")
    return path


def unit_path(domain, unit):
    """Construye una ruta de unidad validando sus códigos lógicos."""
    if not all(re.fullmatch(r"[a-z0-9][a-z0-9_-]{1,62}", item) for item in (domain, unit)):
        raise ToolError("invalid_schema", "Dominio o unidad inválidos.")
    return f"pipelines/{domain}/{unit}"


def run_command(command, cwd, env=None):
    """Ejecuta argumentos explícitos sin shell y captura la salida privada."""
    return subprocess.run(command, cwd=cwd, env=env, capture_output=True, text=True, check=False)


def write_json(path, value):
    """Escribe un resultado JSON legible."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def cli_entry(main):
    """Convierte fallos controlados en código 1 y mensajes públicos en español."""
    try:
        return main() or 0
    except ToolError as error:
        print(json.dumps({"error_code": error.code, "diagnosis": str(error)}, ensure_ascii=False))
    except (OSError, ValueError, KeyError, TypeError):
        print('{"error_code":"invalid_input","diagnosis":"No se pudo procesar la entrada."}')
    return 1


def public_text(value):
    """Construye textos públicos sin copiar aserciones, filas ni mensajes libres."""
    if isinstance(value, list):
        return [public_text(item) for item in value]
    if not isinstance(value, dict):
        return value
    result = {key: public_text(item) for key, item in value.items()}
    if "diagnosis" in result:
        result["diagnosis"] = (
            "Falló una comprobación determinista."
            if result.get("status") in {"failed", "rejected"}
            or result.get("result") in {"red", "error"}
            else "Comprobaciones deterministas finalizadas."
        )
    if "message" in result:
        match = re.match(
            r"^(AssertionError|NotImplementedError|ModuleNotFoundError|RuntimeError|ValueError|TypeError|ImportError|SyntaxError|Exception)\b",
            str(result["message"]),
        )
        kind = match[1] if match else "Exception"
        result["message"] = f"{kind}: Fallo de prueba."
    return result


def assemble_evidence(value, fragments=(), schemas=None):
    """Une fragmentos de resultados y valida el artefacto final saneado."""
    value = copy.deepcopy(value)
    for fragment in fragments:
        for key in ("test_results", "data_verifications", "openspec_steps"):
            value.setdefault(key, []).extend(fragment.get(key, []))
        for key in (
            "status",
            "error_code",
            "diagnosis",
            "openspec_change",
            "deployment",
            "frozen_tests_sha256",
            "patch_artifact",
        ):
            if key in fragment and not (
                key in {"status", "error_code", "diagnosis"}
                and value.get("status") in {"failed", "rejected"}
                and fragment.get("status") not in {"failed", "rejected"}
            ):
                value[key] = fragment[key]
    diagnosis = _public_deployment_diagnosis(value)
    value = public_text(value)
    if diagnosis is not None:
        value["diagnosis"] = diagnosis
    sanitize(value)
    validate_schema(value, "factory-evidence.schema.json", schemas)
    if (value["status"] == "completed") != (value["error_code"] is None):
        raise ToolError("invalid_schema", "El estado y el código de error no son coherentes.")
    return value


def main():
    """Expone la emisión y validación del JSON final."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", help="JSON base de evidencia; alternativa a --stage.")
    parser.add_argument("--stage", help="Etapa para construir una evidencia nueva.")
    parser.add_argument("--correlation-key", help="Clave estable de correlación.")
    parser.add_argument("--commit-sha", help="Commit exacto evaluado.")
    parser.add_argument("--status", choices=["completed", "failed"], default="completed")
    parser.add_argument("--job-status", help="Estado del job de Actions.")
    parser.add_argument("--fragment-dir", type=Path, help="Directorio de fragmentos JSON.")
    parser.add_argument(
        "--fragment", action="append", default=[], help="Fragmento JSON de resultados."
    )
    parser.add_argument("--output", required=True, help="Archivo JSON final validado.")
    args = parser.parse_args()
    if args.job_status:
        args.status = "completed" if args.job_status == "success" else "failed"
    if args.fragment_dir:
        args.fragment += [
            str(path)
            for path in sorted(args.fragment_dir.glob("*.json"))
            if path.resolve() != Path(args.output).resolve()
        ]
    if args.input:
        value = load_document(args.input)
    else:
        if not all((args.stage, args.correlation_key, args.commit_sha)):
            parser.error("se requiere --input o bien --stage, --correlation-key y --commit-sha")
        value = {
            "schema_version": "0.1",
            "correlation_key": args.correlation_key,
            "stage": args.stage,
            "status": args.status,
            "error_code": None if args.status == "completed" else "deterministic_check_failed",
            "diagnosis": "Comprobaciones deterministas finalizadas.",
            "commit_sha": args.commit_sha,
            "generated_at": utc_now(),
            "test_results": [],
            "data_verifications": [],
        }
    value = assemble_evidence(value, map(load_document, args.fragment))
    write_json(args.output, value)
    print("Evidencia validada y escrita.")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
