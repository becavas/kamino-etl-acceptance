"""Ensambla evidencia validada y reúne las utilidades comunes de los scripts."""

import argparse
import copy
import hashlib
import json
import os
import re
import stat
import subprocess
import sys
import tomllib
import xml.etree.ElementTree as ET
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

DATABRICKS_ERROR_MESSAGES = {
    "validate": "Falló la validación del bundle.",
    "deploy": "Falló el despliegue del bundle.",
    "run": "Falló la ejecución del Job aprobado.",
}
DATABRICKS_CLI_MISSING = "No se pudo iniciar la CLI."
DATABRICKS_UNCLASSIFIED = "Causa sin clasificar; el detalle está en el log del run."
DATABRICKS_UNREADABLE = "La CLI devolvió una respuesta ilegible."
DATABRICKS_NETWORK = "Falló la conexión de red."
DATABRICKS_TIMEOUT = "Se agotó el tiempo de espera."
DATABRICKS_THROTTLED = "Databricks limitó la frecuencia de las peticiones."
DATABRICKS_SERVER_ERROR = "Databricks devolvió un error del servidor."
DATABRICKS_TRANSIENT = (
    DATABRICKS_NETWORK,
    DATABRICKS_TIMEOUT,
    DATABRICKS_THROTTLED,
    DATABRICKS_SERVER_ERROR,
)
# Código HTTP en los formatos fijos de la CLI 1.32.0 (cmd/root/api_error.go y
# libs/diag/sdk_error.go) y de su SDK (httpclient/errors.go). Si la API manda un mensaje, la CLI
# puede imprimir solo ese texto: sin código no hay indisponibilidad probada.
DATABRICKS_HTTP_STATUS = re.compile(
    r"\AError: (?:API request failed with|http) (\d{3})\b"
    r"|^Endpoint: .*\nHTTP Status: (\d{3})\b",
    re.MULTILINE,
)
# Error de transporte de Go: método, URL entre comillas y causa cerrada. Delante solo se admite el
# prefijo fijo que la CLI añade al lanzar el Job (bundle/run/jobs.go, L163-165).
DATABRICKS_TRANSPORT = re.compile(
    r"Error: (?:cannot start job: )?"
    r'(?:Get|Head|Post|Put|Patch|Delete) "https?://[^"\s]+": (.+)'
)
DATABRICKS_TRANSPORT_CAUSES = (
    (
        DATABRICKS_NETWORK,
        r"connection refused|(?:dial|read|write) tcp\b.*: (?:connection refused"
        r"|connection reset by peer|network is unreachable|no route to host|no such host)",
    ),
    (
        DATABRICKS_TIMEOUT,
        r"request timed out after \S+ of inactivity|(?:dial|read|write) tcp\b.*: i/o timeout"
        r"|context deadline exceeded(?: \(Client\.Timeout [^)]*\))?"
        r"|net/http: (?:TLS handshake timeout|timeout awaiting response headers)",
    ),
)
# Estado final del Job según la CLI (bundle/run/jobs.go): Databricks sí respondió.
DATABRICKS_JOB_RESULT = re.compile(
    r"^Error: run (?:failed|timed out|skipped|canceled):|\bTask \S+ failed!$", re.MULTILINE
)
# Clases por texto, en orden de prioridad: solo eligen la frase, nunca el código. Solo se publica
# la frase: el texto puede llevar hosts, identidades o rutas y no sale del log del run.
DATABRICKS_ERROR_CLASSES = (
    (
        DATABRICKS_NETWORK,
        r"no such host|dial tcp|connection (?:refused|reset)|network is unreachable|tls handshake",
    ),
    (
        "Se alcanzó una cuota o un límite.",
        r"quota|limit exceeded|resource_exhausted|too many requests|rate limit",
    ),
    (
        "No se pudo autenticar la identidad.",
        r"unauthenticated|unauthorized|authentication failed|cannot authenticate"
        r"|cannot configure default credentials|invalid_client|federation policy|oauth2",
    ),
    (
        "Falta un permiso.",
        r"permission[ _]denied|forbidden|access denied|not authorized"
        r"|insufficient (?:permissions|privileges)"
        r"|does not have\b.{0,80}\b(?:permission|privilege|access|use|select|manage)",
    ),
    ("Otro despliegue mantiene el bloqueo.", r"deploy(?:ment)? lock"),
    (
        "La configuración del bundle no es válida.",
        r"yaml:|unknown field|required field|failed to load|invalid (?:env|configuration)",
    ),
    ("No existe un recurso necesario.", r"does(?: not|n't) exist|not[ _]found|no such"),
    (DATABRICKS_TIMEOUT, r"\btimed out\b|\bdeadline exceeded\b"),
)
DATABRICKS_CAUSES = tuple(
    f"{message} {cause}"
    for message in DATABRICKS_ERROR_MESSAGES.values()
    for cause in (
        DATABRICKS_UNCLASSIFIED,
        DATABRICKS_CLI_MISSING,
        DATABRICKS_UNREADABLE,
        *(phrase for phrase, _ in DATABRICKS_ERROR_CLASSES),
    )
)
# Finales de una corrida lanzada con `jobs run-now` (contratos 0.2) que no son un éxito.
JOB_RUN_FAILED = "La corrida del Job terminó con error."
JOB_RUN_STOPPED = "La corrida del Job superó su plazo o Databricks la canceló."
JOB_RUN_CANCELED = "Una persona canceló la corrida del Job."
JOB_RUN_UNFINISHED = "La corrida del Job no terminó en el plazo de espera."
JOB_RUN_CAUSES = (JOB_RUN_FAILED, JOB_RUN_STOPPED, JOB_RUN_CANCELED, JOB_RUN_UNFINISHED)
DATABRICKS_READER_ERROR = "No se pudo consultar con el lector independiente."
DATABRICKS_LOADER_ERROR = "No se pudo cargar el expediente de prueba."
DATABRICKS_DETAIL_LABEL = "Detalle de Databricks (enmascarado): "
DATABRICKS_DETAIL_LIMIT = 800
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

FAILED_STATES = {"failed", "rejected"}
CONTROLLED_ERRORS = (OSError, ValueError, KeyError, TypeError)
# Operaciones que pueden figurar en `failed_operation`. La lista crece con cada puerta nueva.
FAILED_OPERATIONS = {
    "agent_run",
    "ci_config_check",
    "contract_check",
    "contract_verification",
    "data_verification",
    "databricks_bundle_deploy",
    "databricks_job_run",
    "decision_capture",
    "dataset_load",
    "discriminant_red",
    "environment_setup",
    "evidence_emission",
    "frozen_tests_check",
    "lane_check",
    "openspec_run",
    "product_packaging",
    "quality_gates",
    "requirement_check",
    "role_preparation",
    "role_verification",
    "snapshot_check",
    "threat_detection",
}
GENERIC_CODE = "deterministic_check_failed"
# Lista cerrada de códigos y causas públicas. La primera causa es la general del código y
# sustituye a cualquier texto que no esté aquí: un fragmento nunca publica texto libre.
FAILURE_CAUSES = {
    GENERIC_CODE: (
        "Falló una comprobación determinista.",
        "Falló un comando determinista.",
    ),
    "agent_failed": ("El agente no terminó su trabajo; revisar el run.",),
    "ci_config_changed": ("La PR modifica la configuración protegida del CI.",),
    "ci_merge_base_unavailable": ("No se pudo comparar la PR desde una base común única.",),
    "ci_manifest_mismatch": (
        "Los archivos gestionados del CI no coinciden con la versión distribuida.",
    ),
    "commit_mismatch": (
        "El commit no coincide con el aprobado.",
        "El checkout no coincide con el despacho.",
        "El commit esperado no es un SHA completo.",
        "El SHA de la unidad no es válido.",
        "No se pudo resolver la unidad en el commit.",
        "El commit no contiene la unidad.",
        "El commit probado no coincide con el de la PR.",
        "No se pudo leer la unidad en el commit.",
        "El commit no es el merge de una PR de la unidad en la rama por defecto.",
        "El producto no deriva del SHA esperado.",
        "HEAD o el árbol de trabajo difieren del commit aprobado.",
        "Los contratos aprobados no forman parte del commit esperado.",
        "El SHA desplegado no es válido.",
        "No se pudo resolver la unidad desplegada.",
        "No se pudo leer la unidad desplegada.",
        "El commit desplegado no contiene la unidad.",
    ),
    "data_mismatch": ("Los datos no coinciden con el resultado esperado.",),
    "data_precondition_failed": (
        "No se cumplen las condiciones para verificar los datos.",
        "El expediente de prueba está incompleto o no se puede leer.",
        "Falta el expediente de prueba de la ejecución.",
        "Falta el historial Delta de una tabla.",
        "La consulta SQL no terminó o quedó truncada.",
        "La consulta no devolvió un conteo válido.",
        "La evidencia no incluye todas las cargas del expediente de prueba.",
        "La segunda carga exige la primera ya terminada.",
        "No se puede leer la entrada declarada.",
        DATABRICKS_READER_ERROR,
        DATABRICKS_LOADER_ERROR,
    ),
    "databricks_unavailable": (
        "Databricks no respondió o devolvió un error transitorio.",
        *(
            f"{message} {phrase}"
            for message in (
                *DATABRICKS_ERROR_MESSAGES.values(),
                DATABRICKS_READER_ERROR,
                DATABRICKS_LOADER_ERROR,
            )
            for phrase in DATABRICKS_TRANSIENT
        ),
    ),
    "dataset_conflict": ("El expediente de prueba ya existe con otros datos.",),
    "deployment_failed": (
        "Falló el despliegue en Databricks.",
        *DATABRICKS_CAUSES,
        *JOB_RUN_CAUSES,
    ),
    "detection_failed": ("La detección de amenazas no terminó; causa por confirmar.",),
    "environment_setup_failed": ("La preparación del entorno no terminó; revisar el run.",),
    "false_green": (
        "Las pruebas nuevas no fallan sin la implementación.",
        "Las pruebas de regresión deben permanecer en verde.",
    ),
    "fingerprint_mismatch": (
        "Una huella no coincide con la ratificada.",
        "La entrada ratificada fue alterada.",
        "La huella ratificada no coincide.",
        "Los contratos difieren de los aprobados en la PR 1.",
        "Se alteró una entrada del agente.",
    ),
    "fixable_defect": (
        "Falló una puerta de calidad.",
        "Hay pruebas fallidas u omitidas.",
        "Ruff encontró defectos de estilo o de formato.",
    ),
    "git_command_failed": ("Falló un comando de Git o de GitHub.",),
    "incomplete_requirement": (
        "Existen preguntas abiertas.",
        "El cambio contiene un umbral numérico sin respaldo ratificado.",
        "Un umbral usa un formato numérico ambiguo. Escríbelo sin separar los miles.",
    ),
    "incomplete_scenario_coverage": (
        "El mapa no cubre exactamente los escenarios.",
        "El mapa debe enlazar cada escenario con un requisito aplicable.",
        "Dos entradas del mapa comparten la misma prueba.",
        "El mapa no cubre los escenarios aprobados.",
        "Un cambio requiere pruebas nuevas y de regresión.",
        "Un nodeid no existe en la colección de pytest.",
        "Un vínculo entregado debe marcarse como regresión (expected_red = false).",
        "No se pudo leer el mapa de escenarios entregado.",
    ),
    "independent_reader_required": (
        "La lectura exige una identidad independiente.",
        "Carga, despliegue y lectura deben usar identidades distintas.",
        "Despliegue y lectura deben usar identidades distintas.",
        "La identidad efectiva no es la del lector.",
    ),
    "invalid_input": (
        "No se pudo procesar la entrada.",
        "La inyección de candidato no está habilitada para esta unidad.",
        "La inyección no produjo un fallo de una prueba congelada.",
        "Ruff no pudo formatear el candidato mutado.",
        "El candidato formateado no conserva la mutación.",
        "No se encontró un orden descendente ni una escritura final para la inyección.",
        "El despacho no lo hizo la identidad autorizada.",
        "El expediente no corresponde a la versión del contrato.",
        "El identificador de una identidad no es válido.",
        "El lote solicitado no existe en el contrato.",
        "El nombre del expediente no es válido.",
        "El workflow no sale de la rama por defecto.",
        "Falta el despliegue anterior del mismo run.",
        "Falta la identidad del despacho.",
        "Identificador de despacho inválido.",
        "Identificador de run inválido.",
        "La identidad efectiva no es la del cargador.",
        "La inyección de fallos está incompleta o no es válida.",
        "La inyección de fallos no está habilitada en este repositorio.",
        "La rama o el SHA del esqueleto no coincide.",
        "Operación desconocida.",
    ),
    "invalid_schema": (
        "Un documento incumple su contrato.",
        "Catálogo de lineamientos inválido.",
        "Modelo ETL inválido.",
        "Cada tarea debe tener ID y descripción.",
        "Cantidad de salidas inválida para el requerimiento.",
        "Columnas repetidas o clave primaria desconocida.",
        "Dominio o unidad inválidos.",
        "Dos escenarios comparten valores en una columna de clave.",
        "El JSON contiene un número no finito.",
        "El contrato no corresponde a la unidad solicitada.",
        "El contrato no corresponde a la unidad.",
        "El documento contiene un secreto o una ruta local.",
        "El documento contiene una clave sensible.",
        "El documento incumple el esquema publicado.",
        "El envolvente ratificado no tiene los cuatro campos.",
        "El esqueleto 0.1 requiere el modelo granular.",
        "El estado y el código de error no son coherentes.",
        "El entorno debe indicar GITHUB_RUN_ID y GITHUB_RUN_ATTEMPT como enteros positivos.",
        "El expediente solo admite contratos 0.2.",
        "El include del bundle debe ser una lista.",
        "El lector debe identificarse mediante un alias lógico.",
        "Falta el contrato de la unidad o no se puede leer.",
        "Falta el título del requerimiento.",
        "Hay claves repetidas en el documento.",
        "Identificador SQL inválido.",
        "Identificadores repetidos o referencias inválidas en orígenes o tareas.",
        "La cabecera de tareas no es inequívoca.",
        "La escala de un DECIMAL supera su precisión.",
        "La operación no admite contratos 0.2 en este ambiente.",
        "Las secciones de tareas son inválidas o repetidas.",
        "Los artefactos no corresponden a la unidad y cambio.",
        "Los contratos TOML de la unidad no comparten la misma versión.",
        "Los escenarios no cubren exactamente los orígenes y salidas del contrato.",
        "Los identificadores de escenario están repetidos.",
        "No se encuentra un expediente de tareas único.",
        "Nombre de cambio inválido.",
        "Salida ratificada inválida.",
        "Se requiere un cambio inequívoco.",
        "Un archivo CSV de aceptación tiene cabecera, columnas o sintaxis inválidas.",
        "Un escenario contiene columnas desconocidas, nulos obligatorios o valores inválidos.",
        "Una tabla no tiene nombre lógico de dos niveles.",
    ),
    "lane_violation": (
        "La unidad contiene una entrada no regular.",
        "Hay cambios fuera del carril autorizado.",
        "Cambio de PR inválido.",
        "El diff contiene archivos fuera del carril.",
        "El requerimiento debe estar fuera del árbol ETL.",
        "El árbol contiene un archivo no regular.",
        "La unidad desplegada contiene una entrada no regular.",
        "El índice contiene bits que ocultan cambios.",
        "La instantánea contiene rutas prohibidas.",
        "La ruta sale del árbol autorizado.",
        "Las pruebas modificaron el árbol que se validó.",
        "El formateo modificó archivos fuera de la mutación.",
        "Miembro de archivo ilegible.",
        "No se permiten enlaces simbólicos.",
        "No se pudo comparar el árbol preparado.",
        "No se pudo inspeccionar archivos sin seguimiento.",
        "No se pudo resolver un árbol preparado.",
        "Nombre de cambio inválido.",
        "Papel desconocido.",
        "Rama de PR inválida.",
        "Ruta relativa no autorizada.",
    ),
    "oidc_required": ("Se requiere la identidad OIDC del Environment.",),
    "openspec_failed": (
        "Falló una operación de OpenSpec.",
        "Existe una colisión entre expedientes del cambio.",
        "No existe el expediente solicitado.",
        "No existe una propuesta activa para este cambio.",
        "OpenSpec no dejó un expediente archivado único.",
        "OpenSpec no pudo aplicar y archivar el cambio.",
        "OpenSpec no pudo verificar el expediente archivado.",
    ),
    "openspec_version_mismatch": ("Se requiere OpenSpec 2.4.1 instalado y fijado.",),
    "output_contract_violation": (
        "Las salidas no cumplen el contrato aprobado.",
        "Cada salida debe ser escrita por una única tarea.",
        "El bloque de nombres generado fue alterado.",
        "El bloque de publicación generado fue alterado.",
        "El alcance de lineamientos cambió.",
        "LG-01: publicación prohibida fuera del bloque generado.",
        "LG-01: falta llamar a publish_output con el nombre literal de una salida.",
        "LG-01: cada salida se publica una sola vez con publish_output(spark, args, nombre, df).",
        "El control no puede leer una sentencia SQL en el código para clasificarla.",
        "LG-01: el código redefine publish_output u OUTPUT_SCHEMAS.",
        "LG-02: sentencia SQL ajena a DDL fuera del bloque generado.",
        "LG-05: llama a migrate_output desde main() para cada salida cambiada antes del MERGE.",
        "LG-05: el código redefine migrate_output u OUTPUT_SCHEMAS.",
        "Una salida incremental solo admite añadir columnas al esquema entregado.",
        "No se pudo recuperar el contrato entregado antes de la propuesta.",
        "El código escribió fuera de las tablas declaradas.",
        "El código ETL contiene una referencia literal a un catálogo.",
        "El modelo ETL no coincide con el ratificado.",
        "El objetivo o comparador del escenario difiere.",
        "El recurso del bundle no coincide con el contrato.",
        "Hay salidas repetidas.",
        "La clave primaria no puede admitir valores nulos.",
        "La tabla no pertenece a la capa declarada.",
        "La versión o definición del contrato difiere del requerimiento ratificado.",
        "Las salidas difieren de las ratificadas.",
        "Un origen no puede coincidir con una salida de la misma unidad.",
        "Una modificación debe conservar los escenarios entregados.",
        "Una modificación no puede alterar tareas, recursos ni bloques generados.",
    ),
    "prepare_failed": ("Falló la preparación del papel; revisar el run.",),
    "proposal_validation_failed": ("La validación estricta de OpenSpec falló.",),
    "publication_blocked": ("Las puertas no autorizaron publicar.",),
    "scaffold_failed": (
        "No se pudo preparar el esqueleto.",
        "El árbol preparado debe estar limpio.",
        "No se pudo registrar el esqueleto en Git.",
    ),
    "tampered_tests": (
        "Las pruebas congeladas no coinciden.",
        "El carril contiene un archivo no regular.",
        "El manifiesto del paquete no coincide.",
        "El paquete contiene un miembro no autorizado.",
        "Falta el mapa de escenarios congelado.",
        "Falta un archivo congelado.",
        "La evidencia anterior no corresponde al despacho.",
        "La huella de transporte no coincide.",
        "Los archivos congelados fueron alterados.",
        "No hay archivos para congelar.",
        "No se encuentra el parche privado esperado.",
        "Un destino no es un archivo regular.",
    ),
    "test_environment_error": (
        "Las pruebas fallaron por el entorno o por un error ajeno a la implementación.",
        "El informe JUnit contiene contenido prohibido.",
        "El informe JUnit no es XML válido.",
        "Falló la colección de pytest.",
    ),
    "unsupported_comparator": ("El comparador MAP está diferido a INC-2.",),
    "evidence_too_large": ("La evidencia excede el límite de 1 MiB.",),
    "decision_secret_detected": ("La captura contiene un secreto reconocible.",),
    "decision_identity_mismatch": ("La captura suplanta el despacho o intento.",),
    "verification_blocked": (
        "La verificación del papel no llegó a ejecutarse.",
        "La verificación del papel se interrumpió por un error inesperado.",
    ),
}
# Una reparación agotada conserva el defecto que no se pudo corregir.
FAILURE_CAUSES["repair_exhausted"] = (
    "La única reparación permitida no corrigió el defecto.",
    *FAILURE_CAUSES["fixable_defect"],
    *FAILURE_CAUSES["output_contract_violation"],
)
PUBLIC_CAUSES = {cause for causes in FAILURE_CAUSES.values() for cause in causes}
_VERIFICATION_CAUSE = (
    r"(?:(?:missing_column|type_mismatch|nullability_mismatch|null_values):[a-z][a-z0-9_]{0,62}"
    r"|extra_column|duplicate_keys|row_differences|table_unavailable|version_changed)"
)
VERIFICATION_DIAGNOSIS = re.compile(rf"{_VERIFICATION_CAUSE}(?:;{_VERIFICATION_CAUSE})*")


class ToolError(ValueError):
    """Señala un rechazo determinista sin revelar el contenido de entrada."""

    def __init__(self, code, message, operation=None):
        """Conserva únicamente un código, un diagnóstico y una operación públicos."""
        self.code = code
        self.operation = operation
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
    """Oculta secretos del texto de la CLI antes de imprimirlo en el log del run."""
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


def _databricks_error_lines(stderr, stdout):
    """Selecciona los errores de la CLI o, si no marca ninguno, las últimas cinco líneas."""
    output = ANSI_ESCAPE.sub("", f"{stderr or ''}\n{stdout or ''}")
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    return [line for line in lines if line.startswith("Error:")] or lines[-5:]


def databricks_log_detail(action, stderr, stdout):
    """Resume el error de la CLI en una línea para el log del run; no va a la evidencia."""
    lines = _databricks_error_lines(stderr, stdout)
    detail = mask_databricks_detail("\n".join(lines), mask_quoted=action == "run")
    return f"{DATABRICKS_DETAIL_LABEL}{detail}"


def databricks_error_class(stderr, stdout):
    """Devuelve la frase de la primera clase de error reconocida en la salida de la CLI."""
    return next(
        (
            phrase
            for line in _databricks_error_lines(stderr, stdout)
            for phrase, pattern in DATABRICKS_ERROR_CLASSES
            if re.search(pattern, line, re.IGNORECASE)
        ),
        DATABRICKS_UNCLASSIFIED,
    )


def _outage_phrase(error):
    """Lee el código HTTP o el error de transporte de un único error de la CLI."""
    status = DATABRICKS_HTTP_STATUS.search(error)
    if status:
        code = int(status[1] or status[2])
        if code == 429:
            return DATABRICKS_THROTTLED
        return DATABRICKS_SERVER_ERROR if 500 <= code < 600 else None
    transport = DATABRICKS_TRANSPORT.match(error)
    if transport is None:
        return None
    return next(
        (
            phrase
            for phrase, pattern in DATABRICKS_TRANSPORT_CAUSES
            if re.fullmatch(pattern, transport[1].strip())
        ),
        None,
    )


def databricks_outage(stderr):
    """Devuelve la frase de una indisponibilidad probada por señales estructuradas, o None.

    El texto libre no cuenta: puede citar un tiempo agotado en un nombre o en un mensaje ajeno.
    Con varios errores, basta uno de otra clase para no darla por probada.
    """
    output = ANSI_ESCAPE.sub("", stderr or "").replace("\r\n", "\n")
    if DATABRICKS_JOB_RESULT.search(output):
        return None
    errors = re.split(r"^(?=Error:)", output, flags=re.MULTILINE)[1:]
    phrases = [_outage_phrase(error) for error in errors]
    return phrases[0] if phrases and all(phrases) else None


def databricks_diagnosis(action, stderr, stdout):
    """Reduce el error de la CLI a una causa de la lista cerrada, sin copiar su texto."""
    cause = databricks_outage(stderr) or databricks_error_class(stderr, stdout)
    return f"{DATABRICKS_ERROR_MESSAGES[action]} {cause}"


def databricks_failure_code(stderr):
    """Separa la indisponibilidad probada, que se reintenta sola, del resto de fallos."""
    return "databricks_unavailable" if databricks_outage(stderr) else "deployment_failed"


def failure_message(case):
    """Conserva solo el tipo de excepción, nunca el texto del fallo JUnit."""
    node = case.find("failure")
    if node is None:
        node = case.find("error")
    text = node.get("message", "") if node is not None else ""
    if text.startswith("assert "):
        text = "AssertionError"
    return public_text({"message": text})["message"]


def read_regular(path, limit):
    """Limita la lectura de archivos producidos por procesos evaluados."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise OSError("Se esperaba un archivo regular.")
        return source.read(limit + 1)


def read_junit(path):
    """Lee XML acotado, sin DTD ni entidades declaradas por el productor."""
    content = read_regular(path, 16 * 1024 * 1024)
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


def pytest_collection_finish(session):
    """Guarda la colección seleccionada en el mismo proceso que escribe JUnit."""
    target = os.environ.get("FACTORY_PYTEST_COLLECTION")
    if target:
        write_json(target, [item.nodeid for item in session.items[:10000]])


def collection_capture_env(env, collection):
    """Habilita el plugin de captura del productor en el proceso de prueba."""
    paths = [str(Path(__file__).resolve().parent), env.get("PYTHONPATH", "")]
    return env | {
        "FACTORY_PYTEST_COLLECTION": str(collection),
        "PYTHONPATH": os.pathsep.join(paths),
    }


def junit_identity(nodeid):
    """Convierte un nodeid coleccionado a la pareja de nombres de xunit2."""
    selector, bracket, parameter = nodeid.partition("[")
    file, *classes, name = selector.split("::")
    return ".".join([file.removesuffix(".py").replace("/", "."), *classes]), (
        name + bracket + parameter
    )


def read_pytest_collection(path):
    """Devuelve la colección disponible y omite manifiestos ausentes o inutilizables."""
    try:
        limit = 2 * 1024 * 1024
        content = read_regular(path, limit)
        if len(content) > limit:
            return None
        nodeids = parse_json(content.decode("utf-8"))
        if (
            isinstance(nodeids, list)
            and len(nodeids) < 10000
            and all(isinstance(item, str) and "::" in item for item in nodeids)
        ):
            return nodeids
    except (*CONTROLLED_ERRORS, RecursionError):
        pass
    return None


CACHE_DIRS = {"__pycache__", ".pytest_cache", ".ruff_cache", ".mypy_cache", ".uv_cache"}


def is_cache(path):
    """Reconoce únicamente cachés de las herramientas locales."""
    return bool(CACHE_DIRS.intersection(Path(path).parts)) or path.endswith(".pyc")


def fingerprint(files):
    """Calcula la huella del manifiesto ordenado de rutas y cuerpos versionables."""
    manifest = "".join(
        f"{hashlib.sha256(files[name]).hexdigest()}  {name}\n"
        for name in sorted(files, key=lambda path: path.encode("utf-8"))
    )
    return hashlib.sha256(manifest.encode("utf-8")).hexdigest()


def committed_unit_fingerprint(root, commit, prefix):
    """Usa los blobs versionados del commit, con la misma huella del arnés."""
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ToolError("commit_mismatch", "El SHA de la unidad no es válido.")
    listing = run_command(
        ["git", "--literal-pathspecs", "ls-tree", "-r", "-z", commit, "--", prefix], root
    )
    if listing.returncode:
        raise ToolError("commit_mismatch", "No se pudo resolver la unidad en el commit.")
    files = {}
    for entry in listing.stdout.rstrip("\x00").split("\x00") if listing.stdout else ():
        meta, path = entry.split("\t", 1)
        mode, kind, oid = meta.split()
        if is_cache(path):
            continue
        if kind != "blob" or mode not in {"100644", "100755"}:
            raise ToolError("lane_violation", "La unidad contiene una entrada no regular.")
        blob = subprocess.run(  # noqa: S603
            ["git", "cat-file", "blob", oid],  # noqa: S607
            cwd=root,
            capture_output=True,
            check=False,
            timeout=15,
        )
        if blob.returncode:
            raise ToolError("commit_mismatch", "No se pudo leer la unidad en el commit.")
        files[path] = blob.stdout
    if not files:
        raise ToolError("commit_mismatch", "El commit no contiene la unidad.")
    return fingerprint(files)


def test_suite_fingerprint(root, prefix):
    """Calcula la huella compartida con el paquete de pruebas congeladas."""
    directory = safe_path(root, f"{prefix}/tests")
    paths = [safe_path(root, f"{prefix}/scenario-map.toml")]
    for file in directory.rglob("*"):
        if "__pycache__" in file.relative_to(directory).parts or file.suffix == ".pyc":
            continue
        safe_path(root, file.relative_to(root).as_posix())
        if file.is_file():
            paths.append(file)
    return fingerprint({file.relative_to(root).as_posix(): file.read_bytes() for file in paths})


def _public_case_label(label):
    if not label or len(label) > 512 or any(ord(char) < 32 for char in label):
        return None
    try:
        sanitize(label)
        label.encode("utf-8")
    except (ToolError, UnicodeError):
        return None
    return label


def _pytest_case_outcome(case):
    for tag, outcome in (("error", "error"), ("failure", "failed"), ("skipped", "skipped")):
        if case.find(tag) is not None:
            return outcome
    return "passed"


def junit_test_cases(cases, collected, mapping, suite_sha256=None):
    """Concilia nombres JUnit, colección y reglas declaradas para esta fila pytest."""
    identities = defaultdict(set)
    for nodeid in collected or []:
        identities[junit_identity(nodeid)].add(nodeid)
    rules = defaultdict(set)
    for item in mapping.get("mappings", []):
        for rule in item.get("rule_ids", []):
            if _public_case_label(rule) and len(rule) <= 100:
                rules[item["pytest_nodeid"]].add(rule)
    observed, results = set(), []
    budget = 96 * 1024
    truncated = False
    for case in cases:
        identity = (case.get("classname", ""), case.get("name", "caso"))
        candidates = identities[identity]
        exact = len(candidates) == 1
        label = next(iter(candidates)) if exact else "::".join(identity)
        if exact:
            observed.add(label)
        outcome = _pytest_case_outcome(case)
        message = None
        if not exact:
            message = "Identificador abreviado de JUnit."
        elif outcome == "skipped":
            message = "Pytest registró el caso como omitido."
        elif outcome in {"failed", "error"}:
            message = failure_message(case)
        row = {
            "nodeid": _public_case_label(label) or "[identificador omitido]",
            "outcome": outcome,
            "rule_ids": sorted(rules[label])[:32] if exact else [],
            "message": message,
        }
        if row["nodeid"] == "[identificador omitido]":
            row["message"] = "Identificador omitido por saneamiento."
        size = len(json.dumps(row, ensure_ascii=False).encode("utf-8")) + 128
        if len(results) >= 300 or size > budget:
            truncated = True
        else:
            results.append(row)
            budget -= size
    missing = sorted(set(collected or []) - observed)
    not_run = []
    for nodeid in missing:
        label = _public_case_label(nodeid)
        if label is None or len(not_run) >= 300 or len(label.encode("utf-8")) + 32 > budget:
            truncated = True
            continue
        not_run.append(label)
        budget -= len(label.encode("utf-8")) + 32
    capture = {
        "reported_count": len(cases),
        "collection_complete": collected is not None,
        "not_run_count": len(missing),
        "not_run": not_run,
        "truncated": truncated,
    }
    if suite_sha256 is not None:
        capture["suite_sha256"] = suite_sha256
    return {"test_cases": results, "test_case_capture": capture}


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


def run_command(command, cwd, env=None, timeout=None):
    """Ejecuta argumentos explícitos sin shell y captura la salida privada."""
    return subprocess.run(
        command,
        cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout,
    )


def write_json(path, value):
    """Escribe un resultado JSON legible."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_bytes(_json_bytes(value))


def _json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")


def _fit_evidence(value):
    """Reserva el límite del lector y conserva los resúmenes de suites."""
    limit = 1024 * 1024
    if len(_json_bytes(value)) <= limit:
        return
    for field in ("not_run", "test_cases", "failed_cases"):
        for suite in reversed(value.get("test_results", [])):
            capture = suite.get("test_case_capture", {})
            owner = capture if field == "not_run" else suite
            if owner.get(field):
                owner[field] = []
                if capture:
                    capture["truncated"] = True
                if len(_json_bytes(value)) <= limit:
                    return
    raise ToolError("evidence_too_large", "La evidencia excede el límite de 1 MiB.")


def public_cause(code, diagnosis=None):
    """Conserva las causas catalogadas y los vínculos entregados con identificadores saneados."""
    if code == "incomplete_scenario_coverage" and isinstance(diagnosis, str):
        missing_link = re.fullmatch(
            r"Falta el vínculo entregado del escenario [a-z0-9][a-z0-9_-]{1,62} "
            r"\([a-z][a-z0-9_]*\.[a-z][a-z0-9_]*\) con (tests/.+\.py::.+)\.",
            diagnosis,
        )
        if missing_link and len(diagnosis) <= 2000 and _public_case_label(missing_link[1]):
            return diagnosis
    causes = FAILURE_CAUSES.get(code, FAILURE_CAUSES[GENERIC_CODE])
    return diagnosis if diagnosis in causes else causes[0]


def failure_fragment(error, operation):
    """Estructura un fallo controlado como fragmento: código, causa pública y operación."""
    known = isinstance(error, ToolError)
    return {
        "status": "failed",
        "error_code": error.code if known else "invalid_input",
        "diagnosis": str(error) if known else public_cause("invalid_input"),
        "failed_operation": (error.operation if known else None) or operation,
    }


def report_failure(error, operation=None, output=None):
    """Imprime el fallo y, si hay destino, deja el fragmento que recogerá la evidencia."""
    fragment = failure_fragment(error, operation)
    public = {key: item for key, item in fragment.items() if key != "status" and item}
    print(json.dumps(public, ensure_ascii=False))
    if output:
        try:
            write_json(output, fragment)
        except OSError:
            print("No se pudo escribir el fragmento del fallo.")
    return 1


def cli_entry(main, operation=None):
    """Convierte fallos controlados en código 1 y mensajes públicos en español.

    Solo los scripts cuyo `--output` es un fragmento de evidencia declaran su operación:
    al fallar, el fragmento conserva el código y la causa en lugar de no existir.
    """
    try:
        return main() or 0
    except CONTROLLED_ERRORS as error:
        output = None
        if operation:
            parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
            parser.add_argument("--output")
            output = parser.parse_known_args()[0].output
        return report_failure(error, operation, output)


def _public_diagnosis(value):
    diagnosis = value["diagnosis"]
    if "comparator" in value:
        # Verificación de datos: solo el formato cerrado, con columnas del contrato.
        valid = isinstance(diagnosis, str) and VERIFICATION_DIAGNOSIS.fullmatch(diagnosis)
        return diagnosis if valid else None
    if value.get("error_code") is not None:
        return public_cause(value["error_code"], diagnosis)
    if value.get("status") in FAILED_STATES or value.get("result") in {"red", "error"}:
        return diagnosis if diagnosis in PUBLIC_CAUSES else public_cause(GENERIC_CODE)
    return "Comprobaciones deterministas finalizadas."


def public_text(value):
    """Construye textos públicos: conserva causas del catálogo y nunca copia texto libre."""
    if isinstance(value, list):
        return [public_text(item) for item in value]
    if not isinstance(value, dict):
        return value
    result = {key: public_text(item) for key, item in value.items()}
    if "diagnosis" in result:
        result["diagnosis"] = _public_diagnosis(result)
    if result.get("message") not in (
        None,
        "Identificador abreviado de JUnit.",
        "Identificador omitido por saneamiento.",
        "Pytest registró el caso como omitido.",
    ):
        match = re.match(
            r"^(AssertionError|NotImplementedError|ModuleNotFoundError|RuntimeError|ValueError|TypeError|ImportError|SyntaxError|Exception)\b",
            str(result["message"]),
        )
        kind = match[1] if match else "Exception"
        result["message"] = f"{kind}: Fallo de prueba."
    return result


def _record_pr2_tested_unit(value, branch):
    suites = [suite for suite in value.get("test_results", []) if suite["suite"] == "pytest"]
    if not suites:
        return
    parts = branch.split("/")
    if len(parts) != 4 or parts[0] != "product":
        raise ToolError("lane_violation", "Rama de PR inválida.")
    root = Path.cwd()
    expected = value["commit_sha"]
    head = run_command(["git", "rev-parse", "HEAD"], root)
    if head.returncode or head.stdout.strip() != expected:
        raise ToolError("commit_mismatch", "El commit probado no coincide con el de la PR.")
    try:
        value["tested_unit_sha256"] = committed_unit_fingerprint(
            root, expected, unit_path(parts[1], parts[2])
        )
    except subprocess.TimeoutExpired as error:
        raise ToolError("commit_mismatch", "No se pudo leer la unidad en el commit.") from error
    value["tested_commit_sha"] = expected
    for suite in suites:
        suite["commit_sha"] = expected


def assemble_evidence(value, fragments=(), schemas=None, *, tested_pr_branch=None):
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
            "fault_injection",
            "frozen_tests_sha256",
            "patch_artifact",
            "acceptance_dataset",
        ):
            if key in fragment and not (
                key in {"status", "error_code", "diagnosis"}
                and value.get("status") in FAILED_STATES
                and fragment.get("status") not in FAILED_STATES
            ):
                value[key] = fragment[key]
        if fragment.get("status") in FAILED_STATES:
            # La operación acompaña siempre al código que se acaba de tomar.
            value["failed_operation"] = fragment.get("failed_operation")
    if value.get("error_code") is not None and value["error_code"] not in FAILURE_CAUSES:
        value["error_code"] = GENERIC_CODE
    if value.get("error_code") is None or value.get("failed_operation") not in FAILED_OPERATIONS:
        value.pop("failed_operation", None)
    if value.get("stage") == "ci_pr2" and value.get("commit_sha"):
        if tested_pr_branch is not None:
            _record_pr2_tested_unit(value, tested_pr_branch)
        for suite in value.get("test_results", []):
            if "test_cases" in suite:
                suite.setdefault("commit_sha", value["commit_sha"])
    value = public_text(value)
    _fit_evidence(value)
    sanitize(value)
    validate_schema(value, "factory-evidence.schema.json", schemas)
    if (value["status"] == "completed") != (value["error_code"] is None):
        raise ToolError("invalid_schema", "El estado y el código de error no son coherentes.")
    return value


def require_complete_dataset(evidence):
    """Impide dar por terminada una evidencia 0.2 sin todas las cargas del expediente."""
    dataset = evidence.get("acceptance_dataset")
    if evidence["status"] == "completed" and (
        dataset is None or len(dataset["loads"]) != dataset["batch_count"]
    ):
        raise ToolError(
            "data_precondition_failed",
            "La evidencia no incluye todas las cargas del expediente de prueba.",
            "dataset_load",
        )


def github_evidence_identity(*, required=True):
    """Devuelve la versión y la identidad del run, con una opción para bases locales."""
    run_id = os.environ.get("GITHUB_RUN_ID")
    run_attempt = os.environ.get("GITHUB_RUN_ATTEMPT")
    if (
        not required
        and run_id is None
        and run_attempt is None
        and os.getenv("GITHUB_ACTIONS") != "true"
    ):
        return {"schema_version": "0.1"}
    if not all(re.fullmatch(r"[1-9][0-9]{0,18}", value or "") for value in (run_id, run_attempt)):
        raise ToolError(
            "invalid_schema",
            "El entorno debe indicar GITHUB_RUN_ID y GITHUB_RUN_ATTEMPT como enteros positivos.",
        )
    return {"schema_version": "0.2", "run_id": int(run_id), "run_attempt": int(run_attempt)}


def main():
    """Expone la emisión y validación del JSON final."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", help="JSON base de evidencia; alternativa a --stage.")
    parser.add_argument("--stage", help="Etapa para construir una evidencia nueva.")
    parser.add_argument("--correlation-key", help="Clave estable de correlación.")
    parser.add_argument("--commit-sha", help="Commit exacto evaluado.")
    parser.add_argument("--deployed-unit", nargs=2, metavar=("DOMINIO", "UNIDAD"))
    parser.add_argument("--tested-pr-branch", help="Rama de producto probada por el CI de PR 2.")
    parser.add_argument("--status", choices=["completed", "failed"], default="completed")
    parser.add_argument("--job-status", help="Estado del job de Actions.")
    parser.add_argument("--fragment-dir", type=Path, help="Directorio de fragmentos JSON.")
    parser.add_argument(
        "--fragment", action="append", default=[], help="Fragmento JSON de resultados."
    )
    parser.add_argument(
        "--require-dataset",
        action="store_true",
        help="Exige todas las cargas del expediente para terminar (contratos 0.2).",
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
            "correlation_key": args.correlation_key,
            "stage": args.stage,
            "status": args.status,
            "error_code": None if args.status == "completed" else GENERIC_CODE,
            "diagnosis": "Comprobaciones deterministas finalizadas.",
            "commit_sha": args.commit_sha,
            "generated_at": utc_now(),
            "test_results": [],
            "data_verifications": [],
        }
    value.update(github_evidence_identity())
    try:
        evidence = assemble_evidence(
            value, map(load_document, args.fragment), tested_pr_branch=args.tested_pr_branch
        )
        if args.deployed_unit and evidence["stage"] == "dev" and evidence.get("deployment"):
            try:
                evidence["deployed_unit_sha256"] = committed_unit_fingerprint(
                    Path.cwd(), value["commit_sha"], unit_path(*args.deployed_unit)
                )
            except (*CONTROLLED_ERRORS, subprocess.TimeoutExpired):
                print("Huella de la unidad DEV no disponible.", file=sys.stderr)
        if args.require_dataset:
            require_complete_dataset(evidence)
    except CONTROLLED_ERRORS as error:
        # Un fragmento inservible no debe dejar la etapa sin causa visible.
        failure = failure_fragment(error, "evidence_emission")
        write_json(args.output, assemble_evidence(value | failure))
        raise
    write_json(args.output, evidence)
    print("Evidencia validada y escrita.")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
