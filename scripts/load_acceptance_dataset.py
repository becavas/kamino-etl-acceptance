"""Carga en el expediente de prueba la entrada y la respuesta esperada aprobadas en la PR 1.

Corre con una identidad propia, distinta de la de despliegue y de la del lector, y siempre desde la
rama por defecto: el commit despachado (`--root`) solo aporta contratos y escenarios. Antes de abrir
la sesión comprueba el despacho y los merges de las PR 1 y 2. Cada carga acaba con una marca en
`load__manifest`; una carga con marca no se repite (contratos-piloto-2.md, §6).

Documentación oficial de GitHub (consultada el 2026-12-25):
- https://docs.github.com/en/rest/commits/commits
- https://docs.github.com/en/actions/reference/workflows-and-actions/contexts

Documentación oficial de Databricks (consultada el 2026-12-24):
- https://docs.databricks.com/api/azure/workspace/statementexecution/executestatement
- https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/sql-ref-parameter-marker
- https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/functions/from_json
- https://learn.microsoft.com/en-us/azure/databricks/sql/language-manual/delta-copy-into
- https://learn.microsoft.com/en-us/azure/databricks/volumes/volume-files
- https://learn.microsoft.com/en-us/azure/databricks/volumes/privileges
- https://learn.microsoft.com/en-us/azure/databricks/dev-tools/cli/reference/fs-commands
"""

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from pathlib import Path

from deploy_databricks_bundle import requested_dossier, require_approved_checkout
from emit_evidence import (
    DATABRICKS_LOADER_ERROR,
    ToolError,
    cli_entry,
    databricks_log_detail,
    load_document,
    parse_json,
    run_command,
    safe_path,
    unit_path,
    utc_now,
    write_json,
)
from validate_etl_contracts import render_acceptance_csv_batches, validate_acceptance_csv
from verify_data_except_all import SqlClient, delta_version, identifier

# Código de confianza. La CLI corre aquí: en la copia del commit leería su `databricks.yml`.
CODE_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_FILES = ("package.toml", "data-scenarios.toml")
APPLICATION_ID = re.compile(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}")
# Linux admite 128 KiB por argumento, y la CLI recibe el cuerpo de la petición en uno solo.
BLOCK_BYTES = 96 * 1024


class LoaderClient(SqlClient):
    """Sesión del cargador: SQL y subida de archivos con su propia identidad federada."""

    error_message = DATABRICKS_LOADER_ERROR
    identity_code = "invalid_input"
    identity_message = "La identidad efectiva no es la del cargador."

    def upload(self, content, folder, name):
        """Sube un archivo al volumen del expediente; solo lo sobrescribe una carga sin marca."""
        with tempfile.TemporaryDirectory(prefix="etl-loader-") as directory:
            local = Path(directory) / name
            local.write_bytes(content)
            for arguments in (
                ["mkdir", folder],
                ["cp", str(local), f"{folder}/{name}", "--overwrite"],
            ):
                result = run_command(["databricks", "fs", *arguments], self.root, self.env)
                if result.returncode:
                    print(databricks_log_detail("load", result.stderr, result.stdout))
                    raise self.failure(result.stderr)


def _canonical(value):
    """JSON canónico: coincide con RFC 8785 con claves ASCII y sin números decimales."""
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256(content):
    return hashlib.sha256(content).hexdigest()


def batch_fingerprint(package, scenarios):
    """Huella de todo el lote aprobado, con sus dos oleadas."""
    approved = {
        "unit": package["unit"],
        "sources": package["sources"],
        "outputs": package["outputs"],
        "scenarios": scenarios["scenarios"],
    }
    return _sha256(_canonical(approved).encode())


def require_authorized_dispatch(default_branch, dispatcher):
    """Exige el workflow de la rama por defecto y el despacho de la identidad autorizada.

    Quien despacha envía los merges que tiene registrados; otra persona podría elegir otros. Al
    repetir un run, `GITHUB_ACTOR` sigue siendo quien lo lanzó y las entradas no cambian.
    """
    if not default_branch or os.environ.get("GITHUB_REF") != f"refs/heads/{default_branch}":
        raise ToolError("invalid_input", "El workflow no sale de la rama por defecto.")
    if not dispatcher or os.environ.get("GITHUB_ACTOR") != dispatcher:
        raise ToolError("invalid_input", "El despacho no lo hizo la identidad autorizada.")


def _require_merge(root, sha, default_branch, lane):
    """Exige que el commit sea el merge en la rama por defecto de una PR de ese carril."""
    history = ["git", "rev-list", "--first-parent", f"refs/remotes/origin/{default_branch}"]
    merges = run_command(history, root)
    repository = os.environ.get("GITHUB_REPOSITORY", "")
    pulls = run_command(["gh", "api", f"repos/{repository}/commits/{sha}/pulls"], CODE_ROOT)
    if merges.returncode or pulls.returncode:
        raise ToolError("git_command_failed", "Falló un comando de Git o de GitHub.")
    if sha not in merges.stdout.split() or not any(
        pull.get("merged_at")
        and pull.get("merge_commit_sha") == sha
        and pull["base"]["ref"] == default_branch
        and pull["head"]["ref"].startswith(lane)
        for pull in parse_json(pulls.stdout)
    ):
        raise ToolError(
            "commit_mismatch",
            "El commit no es el merge de una PR de la unidad en la rama por defecto.",
        )


def approved_contracts(
    root, expected_commit_sha, contracts_commit_sha, domain, unit, default_branch
):
    """Devuelve los contratos del commit solo si son los del merge de la PR 1."""
    prefix = unit_path(domain, unit)
    require_approved_checkout(root, expected_commit_sha)
    if not re.fullmatch(r"[0-9a-f]{40}", contracts_commit_sha):
        raise ToolError("commit_mismatch", "El commit esperado no es un SHA completo.")
    ancestor = ["git", "merge-base", "--is-ancestor", contracts_commit_sha, expected_commit_sha]
    if run_command(ancestor, root).returncode:
        raise ToolError(
            "commit_mismatch", "Los contratos aprobados no forman parte del commit esperado."
        )
    # Los carriles de ci-pr1.yml y ci-pr2.yml.
    _require_merge(root, contracts_commit_sha, default_branch, f"proposal/{domain}/{unit}/")
    _require_merge(root, expected_commit_sha, default_branch, f"product/{domain}/{unit}/")
    for name in CONTRACT_FILES:
        approved, current = (
            run_command(["git", "rev-parse", "--verify", f"{sha}:{prefix}/{name}"], root)
            for sha in (contracts_commit_sha, expected_commit_sha)
        )
        if approved.returncode or current.returncode or approved.stdout != current.stdout:
            raise ToolError(
                "fingerprint_mismatch", "Los contratos difieren de los aprobados en la PR 1."
            )
    package, scenarios = (
        load_document(safe_path(root, f"{prefix}/{name}")) for name in CONTRACT_FILES
    )
    if package.get("schema_version") != "0.2":
        raise ToolError("invalid_schema", "El expediente solo admite contratos 0.2.")
    validate_acceptance_csv(root, domain, unit)
    if (package["domain"], package["unit"], scenarios["unit"]) != (domain, unit, unit):
        raise ToolError("invalid_schema", "El contrato no corresponde a la unidad solicitada.")
    return package, scenarios


def _cell(value):
    """Lleva un valor del contrato a texto; SQL lo convierte después al tipo de la columna."""
    if value is None or isinstance(value, str):
        return value
    return str(value).lower() if isinstance(value, bool) else str(value)


def _row_blocks(rows, columns):
    """Reparte las filas en listas JSON que caben en un argumento de la CLI."""
    blocks, size = [], 0
    for row in rows:
        item = _canonical({name: _cell(row.get(name)) for name in columns})
        length = len(json.dumps(item))
        if not blocks or size + length > BLOCK_BYTES:
            blocks.append([])
            size = 0
        blocks[-1].append(item)
        size += length
    return [f"[{','.join(block)}]" for block in blocks]


def _load_table(client, schema, role, logical, columns, rows):
    """Rehace una tabla del expediente; los valores viajan como parámetro, nunca en el SQL."""
    prefix = "in" if role == "input" else "exp"
    name = "__".join([prefix, *(identifier(part) for part in logical.split("."))])
    types = {identifier(column["name"]): column["data_type"] for column in columns}
    # Los contratos no exigen que un escenario rellene las columnas obligatorias de un origen: en
    # las entradas todas admiten nulos.
    required = {item["name"] for item in columns if role == "expected" and not item["nullable"]}
    fields = ", ".join(
        f"`{column}` {data_type}{' NOT NULL' if column in required else ''}"
        for column, data_type in types.items()
    )
    client.execute(f"CREATE OR REPLACE TABLE {schema}.{name} ({fields}) USING DELTA")
    names = ", ".join(f"`{column}`" for column in types)
    casts = ", ".join(f"CAST(item.`{column}` AS {kind})" for column, kind in types.items())
    struct = ", ".join(f"`{column}`: STRING" for column in types)
    for block in _row_blocks(rows, types):
        client.execute(
            f"INSERT INTO {schema}.{name} ({names}) SELECT {casts} FROM "  # noqa: S608 Nombres validados.
            f"(SELECT explode(from_json(:rows, 'ARRAY<STRUCT<{struct}>>', "
            "map('mode', 'FAILFAST'))) AS item)",
            [{"name": "rows", "value": block, "type": "STRING"}],
        )
    return {
        "role": role,
        "kind": "table",
        "name": name,
        "logical": logical,
        "rows": len(rows),
        "sha256": _sha256(_canonical(rows).encode()),
        "delta_version": delta_version(client, f"{schema}.{name}"),
    }


def _load_file(client, dossier, source, package, scenarios, batch):
    """Sube el CSV de un lote, generado como lo valida el CI."""
    name = f"batch_0{batch}.csv"
    content = render_acceptance_csv_batches(package, scenarios)[name]
    folder = f"in__files/{identifier(source['id'])}"
    volume = f"dbfs:/Volumes/{dossier['catalog']}/{dossier['dossier_schema']}"
    client.upload(content, f"{volume}/{folder}", name)
    rows = [
        row
        for scenario in scenarios["scenarios"]
        if scenario.get("acceptance_batch", 1) == batch
        for row in scenario["inputs"][source["id"]]
    ]
    return {
        "role": "input",
        "kind": "file",
        "name": f"{folder}/{name}",
        "logical": source["volume"],
        "rows": len(rows),
        "sha256": _sha256(content),
        "delta_version": None,
    }


def _first_load(client, dossier, package, scenarios, deployer, reader):
    """Crea el esquema, los permisos, las entradas, el primer archivo y toda la respuesta."""
    schema = f"{dossier['catalog']}.{dossier['dossier_schema']}"
    # Despliegue nunca recibe `SELECT` del esquema: podría leer la respuesta esperada.
    client.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    client.execute(f"GRANT USE SCHEMA, CREATE TABLE ON SCHEMA {schema} TO `{deployer}`")
    client.execute(f"GRANT USE SCHEMA, SELECT ON SCHEMA {schema} TO `{reader}`")
    client.execute(
        f"CREATE TABLE IF NOT EXISTS {schema}.load__manifest (batch INT NOT NULL, "
        "batch_sha256 STRING NOT NULL, loaded_at STRING NOT NULL, objects STRING NOT NULL) "
        "USING DELTA"
    )
    objects = []
    for source in package["sources"]:
        if source["kind"] == "volume":
            client.execute(f"CREATE VOLUME IF NOT EXISTS {schema}.in__files")
            client.execute(f"GRANT READ VOLUME ON VOLUME {schema}.in__files TO `{deployer}`")
            objects.append(_load_file(client, dossier, source, package, scenarios, 1))
            continue
        rows = [row for item in scenarios["scenarios"] for row in item["inputs"][source["id"]]]
        loaded = _load_table(client, schema, "input", source["table"], source["columns"], rows)
        client.execute(f"GRANT SELECT ON TABLE {schema}.{loaded['name']} TO `{deployer}`")
        objects.append(loaded)
    for output in package["outputs"]:
        rows = [row for item in scenarios["scenarios"] for row in item["expected"][output["table"]]]
        objects.append(
            _load_table(client, schema, "expected", output["table"], output["columns"], rows)
        )
    return objects


def _read_marks(client, dossier):
    """Lee las cargas terminadas; un expediente que no existe no tiene ninguna."""
    catalog, schema = dossier["catalog"], dossier["dossier_schema"]
    found = client.execute(
        f"SELECT table_name FROM {catalog}.information_schema.tables "  # noqa: S608 Nombres validados.
        f"WHERE table_schema = '{schema}' AND table_name = 'load__manifest'"
    )
    if not found:
        return []
    rows = client.execute(
        "SELECT batch, batch_sha256, loaded_at, objects "  # noqa: S608 Nombres validados.
        f"FROM {catalog}.{schema}.load__manifest ORDER BY batch"
    )
    try:
        marks = [
            row | {"batch": int(row["batch"]), "objects": parse_json(row["objects"])}
            for row in rows
        ]
    except (KeyError, TypeError, ValueError):
        marks = None
    if marks is None or [mark["batch"] for mark in marks] != list(range(1, len(marks) + 1)):
        raise ToolError(
            "data_precondition_failed",
            "El expediente de prueba está incompleto o no se puede leer.",
        )
    return marks


def load_dataset(client, dossier, package, scenarios, batch, deployer, reader):
    """Hace la carga pedida si no tiene marca; devuelve la huella y todas las cargas marcadas."""
    fingerprint = batch_fingerprint(package, scenarios)
    marks = _read_marks(client, dossier)
    if any(mark["batch_sha256"] != fingerprint for mark in marks):
        raise ToolError("dataset_conflict", "El expediente de prueba ya existe con otros datos.")
    if len(marks) < batch:
        if len(marks) != batch - 1:
            raise ToolError(
                "data_precondition_failed", "La segunda carga exige la primera ya terminada."
            )
        if batch == 1:
            objects = _first_load(client, dossier, package, scenarios, deployer, reader)
        else:
            source = next(item for item in package["sources"] if item["kind"] == "volume")
            objects = [_load_file(client, dossier, source, package, scenarios, batch)]
        mark = {
            "batch": batch,
            "batch_sha256": fingerprint,
            "loaded_at": utc_now(),
            "objects": objects,
        }
        client.execute(
            f"INSERT INTO {dossier['catalog']}.{dossier['dossier_schema']}.load__manifest "  # noqa: S608 Nombres validados.
            "(batch, batch_sha256, loaded_at, objects) "
            "SELECT :batch, :batch_sha256, :loaded_at, :objects",
            [
                {"name": "batch", "value": str(batch), "type": "INT"},
                {"name": "batch_sha256", "value": fingerprint, "type": "STRING"},
                {"name": "loaded_at", "value": mark["loaded_at"], "type": "STRING"},
                {"name": "objects", "value": _canonical(objects), "type": "STRING"},
            ],
        )
        marks.append(mark)
    loads = [{key: mark[key] for key in ("batch", "loaded_at", "objects")} for mark in marks]
    return fingerprint, loads


def _require_separate_identities(loader, deployer, reader):
    """Despliegue y lector solo se nombran en los permisos; ninguno puede ser el cargador."""
    if not all(APPLICATION_ID.fullmatch(item) for item in (deployer, reader)):
        raise ToolError("invalid_input", "El identificador de una identidad no es válido.")
    if len({loader, deployer, reader}) != 3:
        raise ToolError(
            "independent_reader_required",
            "Carga, despliegue y lectura deben usar identidades distintas.",
        )


def _publish_outputs(values):
    """Publica las salidas del paso para los jobs siguientes; fuera de Actions no hace nada."""
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with Path(path).open("a", encoding="utf-8") as output:
            output.writelines(f"{key}={value}\n" for key, value in values.items())


def main():
    """Comprueba el lote aprobado, hace la carga y deja el resumen acumulado del expediente."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--root", type=Path, required=True, help="Copia del commit despachado; solo aporta datos."
    )
    parser.add_argument("--default-branch", required=True, help="Rama por defecto.")
    parser.add_argument("--dispatcher", required=True, help="Identidad que puede despachar.")
    parser.add_argument("--expected-commit-sha", required=True, help="Merge de la PR 2.")
    parser.add_argument("--contracts-commit-sha", required=True, help="Merge de la PR 1.")
    parser.add_argument("--domain", required=True, help="Dominio lógico.")
    parser.add_argument("--unit", required=True, help="Unidad lógica.")
    parser.add_argument("--dossier-catalog", required=True, help="Catálogo del expediente.")
    parser.add_argument("--dossier-schema", required=True, help="Esquema del expediente.")
    parser.add_argument("--batch", required=True, type=int, choices=[1, 2], help="Carga pedida.")
    parser.add_argument("--loader-alias", required=True, help="Alias lógico del cargador.")
    parser.add_argument(
        "--deployment-client-id", required=True, help="Identidad de despliegue que recibe permisos."
    )
    parser.add_argument(
        "--reader-client-id", required=True, help="Identidad del lector que recibe permisos."
    )
    parser.add_argument("--warehouse-id", required=True, help="Warehouse de sentencias SQL.")
    parser.add_argument("--output", required=True, help="Fragmento JSON de evidencia.")
    args = parser.parse_args()
    require_authorized_dispatch(args.default_branch, args.dispatcher)
    dossier = requested_dossier(args.dossier_catalog, args.dossier_schema)
    if dossier is None:
        raise ToolError("invalid_input", "El nombre del expediente no es válido.")
    package, scenarios = approved_contracts(
        args.root.resolve(),
        args.expected_commit_sha,
        args.contracts_commit_sha,
        args.domain,
        args.unit,
        args.default_branch,
    )
    batch_count = max(item.get("acceptance_batch", 1) for item in scenarios["scenarios"])
    if args.batch > batch_count:
        raise ToolError("invalid_input", "El lote solicitado no existe en el contrato.")
    principals = (args.deployment_client_id, args.reader_client_id)
    _require_separate_identities(os.environ.get("DATABRICKS_CLIENT_ID"), *principals)
    client = LoaderClient(CODE_ROOT, args.warehouse_id)
    try:
        fingerprint, loads = load_dataset(
            client, dossier, package, scenarios, args.batch, *principals
        )
    finally:
        client.close()
    dataset = {
        "catalog_name": dossier["catalog"],
        "schema_name": dossier["dossier_schema"],
        "source_commit_sha": args.expected_commit_sha,
        "batch_sha256": fingerprint,
        "batch_count": batch_count,
        "loader_alias": args.loader_alias,
        "loads": loads,
    }
    write_json(args.output, {"acceptance_dataset": dataset})
    _publish_outputs(
        {
            "catalog_name": dataset["catalog_name"],
            "batch_count": batch_count,
            "loaded_batch": loads[-1]["batch"],
        }
    )
    print(f"Expediente de prueba con {len(loads)} de {batch_count} cargas terminadas.")


if __name__ == "__main__":
    sys.exit(cli_entry(main, "dataset_load"))
