"""Prepara artefactos de captura saneados para un intento de GitHub Actions."""

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
from pathlib import Path

from masking import LINE_OMITTED, MASKING_VERSION, MaskingError, mask_jsonl, mask_log, mask_text

CONTRACT_VERSION = "0.1"
MAX_BODY_BYTES = 2 * 1024 * 1024
CONVERSATION_LABEL = "registro del motor, no verificado"


def read_body(path):
    """Lee un archivo regular y acotado sin seguir el último enlace."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as source:
        if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
            raise ValueError
        body = source.read(MAX_BODY_BYTES + 1)
    if len(body) > MAX_BODY_BYTES:
        raise OverflowError
    return body


def write_bundle(output, stage, pieces):
    """Escribe solo las piezas publicables y un manifiesto con el origen del intento."""
    manifest = {
        "contract_version": CONTRACT_VERSION,
        "masking_version": MASKING_VERSION,
        "repository": os.environ["GITHUB_REPOSITORY"],
        "repository_id": int(os.environ["GITHUB_REPOSITORY_ID"]),
        "workflow": os.environ["GITHUB_WORKFLOW_REF"].split("/", 2)[2].split("@", 1)[0],
        "stage": stage,
        "run_id": int(os.environ["GITHUB_RUN_ID"]),
        "run_attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]),
        "pieces": [],
    }
    remove_tree(output)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    for kind, (body, status, reason, metadata) in pieces.items():
        piece = {"type": kind, "status": status, "reason": reason, **metadata}
        if body is not None and len(body) > MAX_BODY_BYTES:
            piece.update(status="blocked", reason="too_large")
        elif body is not None:
            filename = f"{kind}.txt"
            _write_new(output / filename, body)
            piece.update(
                file=filename, size_bytes=len(body), sha256=hashlib.sha256(body).hexdigest()
            )
        manifest["pieces"].append(piece)
    _write_new(output / "manifest.json", json.dumps(manifest).encode("utf-8"))
    return bundle_digest(output)


def _write_new(path, body):
    """Crea el archivo sin seguir enlaces ni reutilizar uno previo."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as target:
        target.write(body)


def remove_tree(path):
    """Quita un directorio de captura previo, o el enlace que lo suplante."""
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.exists():
        shutil.rmtree(path)


def bundle_digest(output):
    """Huella del contenido del directorio; None si hay algo que no sea un archivo regular."""
    digest = hashlib.sha256()
    try:
        entries = sorted(output.iterdir())
        for entry in entries:
            info = entry.lstat()
            if not stat.S_ISREG(info.st_mode):
                return None
            digest.update(entry.name.encode() + b"\0" + read_body(entry) + b"\0")
    except (OSError, ValueError, OverflowError):
        return None
    return digest.hexdigest()


def _piece(path, mask, *, metadata=None, validate=None):
    metadata = dict(metadata or {})
    try:
        raw = read_body(path)
        if not raw:
            return None, "missing", "source_missing", metadata
        if validate:
            validate(raw, metadata)
        body, partial = mask(raw.decode("utf-8"))
        if not body:
            return None, "missing", "source_missing", metadata
        return (
            body.encode("utf-8"),
            *(("partial", "stream_incomplete") if partial else ("available", None)),
            metadata,
        )
    except FileNotFoundError:
        return None, "missing", "source_missing", metadata
    except OverflowError:
        return None, "blocked", "too_large", metadata
    except (OSError, ValueError, RecursionError):
        return None, "blocked", "redaction_blocked", metadata


def _tolerant_jsonl(lines):
    """Enmascara JSONL; una línea ilegible (motor cortado) se sustituye por un marcador."""
    records = []
    omitted = False
    for line in lines:
        try:
            records.append(mask_jsonl(line.strip())[0])
        except MaskingError:
            records.append(json.dumps({"omitted": LINE_OMITTED}))
            omitted = True
    return records, omitted


def _stream(text):
    # AWF mezcla diagnósticos de consola con el stream JSON de Claude.
    lines = [line for line in text.split("\n") if line.lstrip().startswith("{")]
    records, omitted = _tolerant_jsonl(lines)
    complete = any(
        isinstance(record, dict) and record.get("type") == "result"
        for record in map(json.loads, records)
    )
    return "".join(f"{record}\n" for record in records), omitted or not complete


def _prompt_check(transit):
    def validate(raw, metadata):
        expected = read_body(transit / "prompt.sha256").decode("ascii").strip()
        if (
            not re.fullmatch(r"[a-f0-9]{64}", expected)
            or hashlib.sha256(raw).hexdigest() != expected
        ):
            raise MaskingError("La huella previa no corresponde al prompt.")
        metadata["source_sha256"] = expected

    return validate


def _text(text):
    return mask_text(text)[0], False


def _session(text):
    records, omitted = _tolerant_jsonl(line for line in text.split("\n") if line.strip())
    return "".join(f"{record}\n" for record in records), omitted


def _log(text):
    return mask_log(text)


def build_agent_bundle(prompt, engine, output, role):
    """Sanea el prompt, el stream y el registro de sesión separado, y el log del motor."""
    log = engine / "agent-stdio.log"
    conversation = {"label": CONVERSATION_LABEL}
    pieces = {
        "prompt": _piece(
            prompt / "prompt.txt",
            _text,
            validate=_prompt_check(prompt),
            metadata={"origin": "pre_engine"},
        ),
        "conversation": _piece(log, _stream, metadata=conversation | {"origin": "agent-stdio.log"}),
        "conversation_session": _piece(
            engine / "agent-session.jsonl",
            _session,
            metadata=conversation | {"origin": "agent-session.jsonl"},
        ),
        "engine_log": _piece(log, _log, metadata={"origin": "agent-stdio.log"}),
    }
    try:
        omissions = read_body(engine / "omissions").decode("utf-8").splitlines()
    except FileNotFoundError:
        omissions = []
    for kind, filename in (
        ("conversation", log.name),
        ("engine_log", log.name),
        ("conversation_session", "agent-session.jsonl"),
    ):
        if filename in omissions:
            pieces[kind] = None, "blocked", "source_unavailable", pieces[kind][3]
    write_bundle(output, role, pieces)


def main():
    """Sanea los tránsitos privados del intento actual."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prompt", type=Path, required=True)
    parser.add_argument("--engine", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--role", required=True)
    args = parser.parse_args()
    build_agent_bundle(args.prompt, args.engine, args.output, args.role)


if __name__ == "__main__":
    main()
