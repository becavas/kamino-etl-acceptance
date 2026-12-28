"""Enmascara patrones reconocibles en textos de captura."""

import json
import re
from collections import Counter

MASKING_VERSION = "3"
# Versiones de origen que la fábrica acepta: siempre vuelve a enmascarar con la actual.
COMPATIBLE_MASKING_VERSIONS = frozenset({"2", "3"})

# Los prefijos que introducen una credencial quedan fuera del grupo que se sustituye.
_AUTH_VALUE = r"[A-Za-z0-9._~+/=-]"
_OPAQUE_AUTH = rf"(?={_AUTH_VALUE}*[A-Z0-9]){_AUTH_VALUE}{{8,}}(?!{_AUTH_VALUE})"
_AUTH_SCHEMES = r"bearer|basic|token"
_CREDENTIAL_FIELD = (
    r"password|passwd|client[_-]?secret|secret|api[_-]?key|x-api-key|accountkey|sig"
    r"|access[_-]?key|private[_-]?key|secret[_-]?key|access[_-]?token|refresh[_-]?token|token"
)
# Admite nombres compuestos como DB_PASSWORD, PGPASSWORD, authToken o AWS_SECRET_ACCESS_KEY.
_FIELD_PREFIX = r"[\w-]*"
# Un secreto puede ir tras un escape de JSON (\n, \t, \r) en un log sin interpretar.
_START = r"(?:(?<![a-zA-Z0-9])|(?<=\\[nrt]))"
_ASSIGNMENT_VALUE = (
    r'(?:\\"(?:[^"\\\r\n]|\\[^"\r\n])+\\"'
    r"""|"[^"\r\n]+"|'[^'\r\n]+'|[^\s<>"'\x60*()[\]{}|,;&]+)"""
)
_DNS_LABEL = r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?"
_UUID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
_SENSITIVE_TEXT = re.compile(
    r"(?P<private_key>-----BEGIN (?P<pem_label>(?:[A-Z0-9]+ )*PRIVATE KEY)-----"
    r"(?:(?:(?!-----BEGIN )[\s\S])*?-----END (?P=pem_label)-----|[\s\S]*\Z))"
    r"""|(?i:(?:\b|(?<=\\[nrt]))(?:proxy-)?authorization\\?["']?[ \t]*:[ \t]*)\\?"""
    r"""(?P<auth_quote>["'\x60])?"""
    rf"""(?P<auth_scheme>(?i:{_AUTH_SCHEMES})[ \t]+)?"""
    rf"""(?P<authorization>(?(auth_quote)(?!(?i:{_AUTH_SCHEMES})\b)"""
    r"""(?!\[ENMASCARADO:)(?:(?!(?P=auth_quote))[^\r\n])+"""
    r"""|(?(auth_scheme)[^\s<>"'\x60*()[\]{}|,;]+"""
    rf"""|(?:(?!(?i:{_AUTH_SCHEMES})\b)[A-Za-z][\w-]*[ \t]+[^\r\n\x60*|]+|{_OPAQUE_AUTH}))))"""
    rf"|(?i:\bbearer[ \t]+)(?P<bearer>{_OPAQUE_AUTH})"
    rf"""|(?i:(?:(?<![\w-])|(?<=\\[nrt])){_FIELD_PREFIX}(?:{_CREDENTIAL_FIELD})"""
    r"""\\?["']?[ \t]*[:=][ \t]*)"""
    rf"(?P<credential>{_ASSIGNMENT_VALUE})"
    r"""|\b(?P<postgres_url>(?i:postgres(?:ql)?(?:\+[a-z][a-z0-9_]*)?://)"""
    r"""(?:[^\s@]+@)?[^\s<>"'\x60*()[\]{}|]+(?<![.,;:!?]))"""
    rf"|{_START}(?P<github_token>(?:gh[porsu]_|github_pat_)[a-zA-Z0-9_-]{{8,}})"
    rf"|{_START}(?P<databricks_token>dapi[a-zA-Z0-9_-]{{8,}})"
    rf"|{_START}(?P<aws_access_key>(?:AKIA|ASIA)[A-Z0-9]{{16}})(?![a-zA-Z0-9])"
    rf"|{_START}(?P<sk_key>sk-(?=[a-zA-Z0-9_-]*[A-Z0-9])[a-zA-Z0-9_-]{{8,}})"
    rf"|{_START}(?P<slack_token>xox[a-z]-[a-zA-Z0-9_-]{{8,}})"
    rf"|{_START}(?P<jwt>eyJ[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+\.[a-zA-Z0-9_-]+)"
    rf"|(?i:(?<![\w.+%-])(?!git@)(?P<email>[a-z0-9_+%-][a-z0-9_+%'-]*(?:\.[a-z0-9_+%'-]+)*@"
    rf"(?:{_DNS_LABEL}\.)+[a-z]{{2,}})(?![\w-]))"
    rf"|(?i:(?<![a-z0-9.-])(?P<azure_host>(?:{_DNS_LABEL}\.)+"
    r"(?:azuredatabricks\.net|azurecontainerapps\.io|postgres\.database\.azure\.com"
    r"|vault\.azure\.net))(?![a-z0-9_-]|\.[a-z0-9-]))"
    rf"""|(?i:(?<![a-z0-9])(?:tenant|subscription|client)(?:[ _-]?id)?\b["'\x60* \t]*"""
    rf"""(?:[:=][ "'\x60*\t]*)?(?P<contextual_uuid>{_UUID})(?![a-z0-9-]))"""
)
_LINE_PREFIX = re.compile(r"(?:\r\n|\n|\r)[ \t]*(?:>[ \t]*)*")
_UNDERSCORE_EMPHASIS = re.compile(r"(?<!\w)_{1,2}$")


def mask_text(text: str) -> tuple[str, dict[str, int]]:
    """Sustituye coincidencias y cuenta las sustituciones por tipo.

    Reconoce patrones de tokens, cabeceras, asignaciones de credenciales, URLs
    de PostgreSQL, claves PEM, correos, hosts de Azure y UUID con etiqueta.
    Conserva la estructura de líneas.
    Los patrones cubren formatos reconocibles y no certifican el texto resultante.
    """
    counts: Counter[str] = Counter()

    def replace(match: re.Match[str]) -> str:
        kind = match.lastgroup
        prefix = text[match.start() : match.start(kind)]
        value = match[kind]
        marker = f"[ENMASCARADO:{kind}]"
        if kind == "credential" and value.startswith('\\"'):
            counts[kind] += 1
            return f'{prefix}\\"{marker}\\"'
        if kind == "credential" and value[0] in {'"', "'"}:
            if value[1:-1] != marker:
                counts[kind] += 1
            return f"{prefix}{value[0]}{marker}{value[-1]}"
        counts[kind] += 1
        line_prefixes = "".join(_LINE_PREFIX.findall(value))
        before = text[max(0, match.start() - 3) : match.start()]
        emphasis = _UNDERSCORE_EMPHASIS.search(before)
        suffix = emphasis[0] if emphasis and value.endswith(emphasis[0]) else ""
        return f"{prefix}{marker}{line_prefixes}{suffix}"

    return _SENSITIVE_TEXT.sub(replace, text), dict(counts)


_SECRET_KEY = re.compile(rf"{_FIELD_PREFIX}(?:{_CREDENTIAL_FIELD})", re.IGNORECASE)
_AUTH_KEY = re.compile(r"(?:proxy-)?authorization", re.IGNORECASE)
_ID_KEY = re.compile(r"(?:tenant|subscription|client)(?:[ _-]?id)?", re.IGNORECASE)


class MaskingError(ValueError):
    """La pieza se bloquea porque el formato no se puede interpretar."""


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def _reject_constant(_value):
    raise ValueError


def mask_jsonl(text: str) -> tuple[str, dict[str, int]]:
    """Enmascara JSONL completo o lanza MaskingError sin devolver una copia parcial."""
    counts: Counter[str] = Counter()
    output = []

    def mask_value(value, key=""):
        if isinstance(value, str):
            if value and _SECRET_KEY.fullmatch(key):
                if value != "[ENMASCARADO:credential]":
                    counts["credential"] += 1
                return "[ENMASCARADO:credential]"
            if value and _AUTH_KEY.fullmatch(key):
                if value != "[ENMASCARADO:authorization]":
                    counts["authorization"] += 1
                return "[ENMASCARADO:authorization]"
            if _ID_KEY.fullmatch(key) and re.fullmatch(_UUID, value, re.IGNORECASE):
                counts["contextual_uuid"] += 1
                return "[ENMASCARADO:contextual_uuid]"
            masked, summary = mask_text(value)
            counts.update(summary)
            return masked
        if isinstance(value, list):
            return [mask_value(item, key) for item in value]
        if isinstance(value, dict):
            return _unique_object(
                [(mask_value(name), mask_value(item, name)) for name, item in value.items()]
            )
        return value

    lines = text.split("\n")
    for number, line in enumerate(lines, 1):
        has_newline = number < len(lines)
        if not line and not has_newline:
            break
        try:
            value = json.loads(
                line, object_pairs_hook=_unique_object, parse_constant=_reject_constant
            )
            masked = json.dumps(mask_value(value), allow_nan=False)
        except (ValueError, RecursionError):
            raise MaskingError(f"JSONL no interpretable en la línea {number}.") from None
        ending = ("\r\n" if line.endswith("\r") else "\n") if has_newline else ""
        output.append(masked + ending)
    return "".join(output), dict(counts)


LINE_OMITTED = "[LÍNEA NO INTERPRETABLE OMITIDA]"


def mask_log(text: str) -> tuple[str, bool]:
    """Enmascara un log mixto: las líneas JSON como JSON y los tramos de texto en bloque.

    El texto se enmascara por tramos de líneas consecutivas para que un patrón de varias
    líneas, como una clave PEM, se cubra entero. Una línea que empieza como JSON y no se
    interpreta se sustituye por un marcador y la pieza se declara parcial.
    """
    output = []
    pending = []
    partial = False

    def flush():
        if pending:
            output.append(mask_text("\n".join(pending))[0])
            pending.clear()

    for line in text.split("\n"):
        ending = "\r" if line.endswith("\r") else ""
        core = line[: len(line) - len(ending)]
        start = core.find("{")
        if start < 0:
            pending.append(line)
            continue
        try:
            body = mask_jsonl(core[start:])[0]
        except MaskingError:
            if core[:start].strip():
                pending.append(line)
            else:
                flush()
                output.append(LINE_OMITTED + ending)
                partial = True
            continue
        flush()
        output.append(mask_text(core[:start])[0] + body + ending)
    flush()
    return "\n".join(output), partial
