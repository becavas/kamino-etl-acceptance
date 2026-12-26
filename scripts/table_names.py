"""Reglas de los nombres físicos de tablas de un contrato 0.2."""

import re

SQL_IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,62}")


def table_name_error(table: str, *, output: bool = False, staging: bool = False) -> str | None:
    """Devuelve el primer nombre físico inválido de una tabla lógica ya validada."""
    layer, name = table.split(".")
    flat = f"{layer}__{name}"
    certi = [layer, name]
    dossier = [f"out__{flat}", f"exp__{flat}"] if output else [f"in__{flat}"]
    if staging:
        certi.append(f"{name}__staging")
        dossier.append(f"out__{flat}__staging")

    for environment, names in (("CERTI", certi), ("el expediente", dossier)):
        for physical in names:
            if not SQL_IDENTIFIER.fullmatch(physical):
                return (
                    f"La tabla «{table}» tiene un identificador físico inválido en "
                    f"{environment}: «{physical}» ({len(physical)} caracteres). "
                    "Debe empezar por una letra minúscula y usar hasta 63 caracteres "
                    "entre minúsculas ASCII, dígitos y guiones bajos."
                )
    return None
