"""Comprueba que los archivos distribuidos coinciden con el manifiesto del CI de ETL."""

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

MANIFEST = "kamino-ci-manifest.json"


def verify_manifest(root):
    """Devuelve el SHA de origen y los archivos que faltan o difieren."""
    path = root / MANIFEST
    if path.is_symlink():
        raise ValueError(f"{MANIFEST} debe ser un archivo regular.")
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{MANIFEST} debe contener un objeto JSON.")
    commit, files = data.get("factory_commit"), data.get("files")
    if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}(?:[0-9a-f]{24})?", commit):
        raise ValueError("Falta el SHA de origen de la fábrica. Genere el manifiesto de la PR.")
    if not isinstance(files, dict) or not files:
        raise ValueError(f"{MANIFEST} debe enumerar los archivos gestionados.")

    differences = []
    for name, expected in files.items():
        if (
            name == MANIFEST
            or any(part in {"", ".", ".."} for part in name.split("/"))
            or any(char in name for char in "\\\r\n\0")
            or not isinstance(expected, str)
            or not re.fullmatch(r"[0-9a-f]{64}", expected)
        ):
            raise ValueError(f"Entrada inválida en {MANIFEST}: {name!r}.")
        target = root / name
        if not target.is_file() or target.resolve() != target:
            differences.append(f"{name}: falta el archivo regular gestionado.")
            continue
        with target.open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != expected:
            differences.append(f"{name}: el SHA-256 no coincide con el manifiesto.")
    return commit, differences


def main():
    """Comprueba la copia de CI de este repositorio sin dependencias adicionales."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    try:
        commit, differences = verify_manifest(Path(__file__).resolve().parents[1])
    except (OSError, ValueError) as error:
        parser.exit(1, f"Manifiesto de CI inválido: {error}\n")
    if differences:
        print("Archivos gestionados del CI fuera de la versión distribuida.", file=sys.stderr)
        for difference in differences:
            print(difference, file=sys.stderr)
        print(
            "Restaure los archivos o actualice el CI mediante una PR de mantenimiento.",
            file=sys.stderr,
        )
        return 1
    print(f"Archivos gestionados del CI verificados. Origen: {commit}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
