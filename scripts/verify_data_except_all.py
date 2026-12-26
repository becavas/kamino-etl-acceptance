"""Compara multiplicidades con un lector OIDC independiente y emite solo metadatos.

Un contrato 0.1 se compara con el esquema `expected`. Uno 0.2, en DEV, con el expediente de prueba
de la ejecución: primero el esquema del contrato y después las filas (contratos-piloto-2.md, §8.1).
En CERTI no hay respuesta esperada: se comprueban el esquema, la clave y los nulos (§8.2).
"""

import argparse
import json
import sys
import tempfile
from pathlib import Path

from deploy_databricks_bundle import oidc_environment, requested_dossier
from emit_evidence import (
    DATABRICKS_READER_ERROR,
    ToolError,
    cli_entry,
    databricks_outage,
    failure_fragment,
    load_document,
    parse_json,
    public_cause,
    run_command,
    utc_now,
    write_json,
)
from table_names import SQL_IDENTIFIER
from validate_etl_contracts import validate_package, validate_scenarios

DIAGNOSIS_LIMIT = 2000


class SqlClient:
    """Ejecuta SQL mediante la API oficial usando la autenticación federada del CLI.

    Los textos son los del lector; el cargador del expediente los cambia en su subclase.
    """

    error_message = DATABRICKS_READER_ERROR
    identity_code = "independent_reader_required"
    identity_message = "La identidad efectiva no es la del lector."

    def __init__(self, root, warehouse_id):
        """Recibe un warehouse externo; no consulta perfiles ni imprime respuestas."""
        self.root = root
        self.warehouse_id = warehouse_id
        self.config = tempfile.TemporaryDirectory(prefix="etl-reader-")
        self.env = {
            key: value
            for key, value in oidc_environment().items()
            if not key.startswith("DATABRICKS_")
            or key in {"DATABRICKS_AUTH_TYPE", "DATABRICKS_HOST", "DATABRICKS_CLIENT_ID"}
        }
        self.env.update(
            HOME=self.config.name,
            XDG_CONFIG_HOME=self.config.name,
            XDG_CACHE_HOME=self.config.name,
            DATABRICKS_CONFIG_FILE=str(Path(self.config.name) / ".databrickscfg"),
        )
        try:
            identity = self.execute("SELECT current_user() AS principal")
            if identity != [{"principal": self.env["DATABRICKS_CLIENT_ID"]}]:
                raise ToolError(self.identity_code, self.identity_message)
        except Exception:
            self.close()
            raise

    def close(self):
        """Elimina la configuración efímera al terminar."""
        self.config.cleanup()

    def failure(self, stderr):
        """Separa una caída probada de Databricks, que se reintenta sola, del resto de fallos."""
        phrase = databricks_outage(stderr)
        if phrase:
            return ToolError("databricks_unavailable", f"{self.error_message} {phrase}")
        return ToolError("data_precondition_failed", self.error_message)

    def execute(self, statement, parameters=()):
        """Espera hasta 50 segundos y cancela si no termina; no exporta filas."""
        payload = {
            "warehouse_id": self.warehouse_id,
            "statement": statement,
            "wait_timeout": "50s",
            "on_wait_timeout": "CANCEL",
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
        }
        if parameters:
            payload["parameters"] = list(parameters)
        result = run_command(
            [
                "databricks",
                "api",
                "post",
                "/api/2.0/sql/statements",
                "--json",
                json.dumps(payload),
                "--output",
                "json",
            ],
            self.root,
            self.env,
        )
        if result.returncode:
            raise self.failure(result.stderr)
        response = json.loads(result.stdout)
        if response.get("status", {}).get("state") != "SUCCEEDED" or response.get(
            "manifest", {}
        ).get("truncated"):
            raise ToolError(
                "data_precondition_failed", "La consulta SQL no terminó o quedó truncada."
            )
        # Una sentencia sin resultado (DDL, GRANT) puede no traer columnas.
        schema = response.get("manifest", {}).get("schema", {})
        columns = [item["name"] for item in schema.get("columns", [])]
        return [
            dict(zip(columns, row, strict=True))
            for row in response.get("result", {}).get("data_array", [])
        ]


def identifier(value):
    """Acepta solo identificadores SQL de confianza sin interpolación de instrucciones."""
    if not SQL_IDENTIFIER.fullmatch(value):
        raise ToolError("invalid_schema", "Identificador SQL inválido.")
    return value


def verify_data(client, package, catalog, environment, reader_alias):
    """Cuenta diferencias en ambos sentidos sobre versiones Delta físicas fijadas."""
    validate_package(package)
    identifier(catalog)
    if reader_alias.replace("-", "_") != f"oidc_reader_{environment}":
        raise ToolError("invalid_schema", "El lector debe identificarse mediante un alias lógico.")
    results = []
    for source in package["sources"]:
        table = ".".join([catalog, *(identifier(part) for part in source["table"].split("."))])
        query = f"SELECT COUNT(*) AS row_count FROM {table}"  # noqa: S608 Nombres validados.
        counts = client.execute(query)
        if len(counts) != 1 or int(counts[0]["row_count"]) <= 0:
            raise ToolError("data_precondition_failed", "No se puede leer la entrada declarada.")
    for output in package["outputs"]:
        if output["comparator"] != "except_all":
            raise ToolError("unsupported_comparator", "El comparador MAP está diferido a INC-2.")
        layer, name = (identifier(part) for part in output["table"].split("."))
        observed = f"{catalog}.{layer}.{name}"
        expected = f"{catalog}.expected.{layer}__{name}"
        columns = ", ".join(identifier(item["name"]) for item in output["columns"])
        histories = [
            client.execute(f"DESCRIBE HISTORY {table} LIMIT 1") for table in (observed, expected)
        ]
        if not all(histories):
            raise ToolError("data_precondition_failed", "Falta el historial Delta de una tabla.")
        versions = [int(history[0]["version"]) for history in histories]
        selects = [
            f"SELECT {columns} FROM {table} VERSION AS OF {version}"  # noqa: S608 Nombres validados.
            for table, version in zip((observed, expected), versions, strict=True)
        ]
        counts = []
        for left, right in (selects, list(reversed(selects))):
            rows = client.execute(
                f"SELECT COUNT(*) AS row_count FROM ({left} EXCEPT ALL {right}) AS differences"  # noqa: S608 SQL generado con nombres validados.
            )
            if len(rows) != 1 or int(rows[0]["row_count"]) < 0:
                raise ToolError(
                    "data_precondition_failed", "La consulta no devolvió un conteo válido."
                )
            counts.append(int(rows[0]["row_count"]))
        results.append(
            {
                "environment": environment,
                "table_name": observed,
                "comparator": "except_all",
                "extra_rows": counts[0],
                "missing_rows": counts[1],
                "delta_version": versions[0],
                "reader_alias": reader_alias,
                "result": "discrepancies" if any(counts) else "compliant",
                "executed_at": utc_now(),
            }
        )
        if any(counts):
            results[-1]["diagnosis"] = "row_differences"
    fragment = {"data_verifications": results}
    if any(item["result"] != "compliant" for item in results):
        fragment |= {
            "status": "failed",
            "error_code": "data_mismatch",
            "diagnosis": public_cause("data_mismatch"),
            "failed_operation": "data_verification",
        }
    return fragment


def read_dossier(client, dossier, outputs, batch_count):
    """Devuelve la versión Delta anotada por el cargador para cada salida esperada.

    Lee `load__manifest`: una fila por carga terminada, con `batch` y `objects` (la lista de
    objetos de la carga en JSON). Sin expediente, o sin las cargas pedidas, falla: nunca lo suple.
    """
    catalog, schema = (identifier(dossier[key]) for key in ("catalog", "dossier_schema"))
    found = client.execute(
        f"SELECT table_name FROM {catalog}.information_schema.tables "  # noqa: S608 Nombres validados.
        f"WHERE table_schema = '{schema}' AND table_name = 'load__manifest'"
    )
    if not found:
        raise ToolError(
            "data_precondition_failed", "Falta el expediente de prueba de la ejecución."
        )
    rows = client.execute(
        f"SELECT batch, objects FROM {catalog}.{schema}.load__manifest ORDER BY batch"  # noqa: S608 Nombres validados.
    )
    try:
        batches = [int(row["batch"]) for row in rows]
        loaded = [item for row in rows for item in parse_json(row["objects"])]
        versions = {
            item["logical"]: int(item["delta_version"])
            for item in loaded
            if item["role"] == "expected"
        }
    except (KeyError, TypeError, ValueError):
        batches, versions = [], {}
    if (
        batches != list(range(1, len(batches) + 1))
        or len(batches) < batch_count
        or not {output["table"] for output in outputs} <= set(versions)
    ):
        raise ToolError(
            "data_precondition_failed",
            "El expediente de prueba está incompleto o no se puede leer.",
        )
    return versions


def delta_version(client, table):
    """Lee la última versión Delta de una tabla."""
    history = client.execute(f"DESCRIBE HISTORY {table} LIMIT 1")
    if not history:
        raise ToolError("data_precondition_failed", "Falta el historial Delta de una tabla.")
    return int(history[0]["version"])


def _row_count(client, query):
    rows = client.execute(query)
    if len(rows) != 1 or int(rows[0]["row_count"]) < 0:
        raise ToolError("data_precondition_failed", "La consulta no devolvió un conteo válido.")
    return int(rows[0]["row_count"])


def _schema_causes(client, catalog, schema, table, columns):
    """Compara nombre, tipo y nulidad; devuelve las columnas que difieren y sus causas."""
    rows = client.execute(
        "SELECT column_name, full_data_type, is_nullable "  # noqa: S608 Nombres validados.
        f"FROM {catalog}.information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}'"
    )
    if not rows:
        raise ToolError("data_precondition_failed", "La consulta SQL no terminó o quedó truncada.")
    actual = {
        row["column_name"]: ("".join(row["full_data_type"].upper().split()), row["is_nullable"])
        for row in rows
    }
    causes = []
    different = set()
    for column in columns:
        name = identifier(column["name"])
        if name not in actual:
            found = ["missing_column"]
        else:
            data_type, nullable = actual[name]
            found = [
                cause
                for cause, differs in (
                    ("type_mismatch", data_type != column["data_type"]),
                    ("nullability_mismatch", nullable != ("YES" if column["nullable"] else "NO")),
                )
                if differs
            ]
        causes += [f"{cause}:{name}" for cause in found]
        if found:
            different.add(name)
    extra = set(actual) - {column["name"] for column in columns}
    if extra:
        # El nombre de una columna sobrante no es del contrato: no se publica.
        causes.append("extra_column")
    return len(different) + len(extra), causes


def _join_causes(causes):
    """Une las causas sin pasar del máximo del esquema ni cortar una por la mitad."""
    while len(";".join(causes)) > DIAGNOSIS_LIMIT:
        causes = causes[:-1]
    return ";".join(causes)


def _collect_outputs(rows, verify, operation):
    """Completa cada fila con `verify` y reúne el fragmento, también si Databricks cae a mitad.

    `rows` contiene pares de salida del contrato y fila de evidencia por completar.
    """
    results = []
    for output, row in rows:
        try:
            verify(output, row)
        except ToolError as error:
            # Una tabla ilegible es el resultado de esa salida; una caída de Databricks corta el
            # recorrido conservando las filas ya calculadas y el código transitorio.
            if error.code != "data_precondition_failed":
                return {"data_verifications": results, **failure_fragment(error, operation)}
            row |= {"result": "failed", "diagnosis": "table_unavailable"}
        row["executed_at"] = utc_now()
        results.append(row)
    fragment = {"data_verifications": results}
    outcomes = {item["result"] for item in results}
    if outcomes != {"compliant"}:
        code = "data_mismatch" if "discrepancies" in outcomes else "data_precondition_failed"
        fragment |= {
            "status": "failed",
            "error_code": code,
            "diagnosis": public_cause(code),
            "failed_operation": operation,
        }
    return fragment


def _verify_output(client, dossier, output, row):
    """Completa la fila de una salida: versión, esquema, filas y otra vez la versión."""
    catalog, schema = dossier["catalog"], dossier["dossier_schema"]
    columns = ", ".join(identifier(item["name"]) for item in output["columns"])
    observed = row["table_name"]
    table = observed.rsplit(".", 1)[1]
    expected = f"{catalog}.{schema}.exp__{table.removeprefix('out__')}"
    row["delta_version"] = delta_version(client, observed)
    row["schema_differences"], causes = _schema_causes(
        client, catalog, schema, table, output["columns"]
    )
    if causes:
        # Con otro esquema, `EXCEPT ALL` podría fallar o engañar: no se ejecuta.
        row |= {"result": "discrepancies", "diagnosis": _join_causes(causes)}
        return
    selects = [
        f"SELECT {columns} FROM {name} VERSION AS OF {version}"  # noqa: S608 Nombres validados.
        for name, version in (
            (observed, row["delta_version"]),
            (expected, row["expected_delta_version"]),
        )
    ]
    row["observed_rows"] = _row_count(
        client,
        f"SELECT COUNT(*) AS row_count FROM {observed} VERSION AS OF {row['delta_version']}",  # noqa: S608 Nombres validados.
    )
    extra, missing = (
        _row_count(
            client,
            f"SELECT COUNT(*) AS row_count FROM ({left} EXCEPT ALL {right}) AS differences",  # noqa: S608 SQL generado con nombres validados.
        )
        for left, right in (selects, reversed(selects))
    )
    if delta_version(client, observed) != row["delta_version"]:
        row |= {"result": "failed", "diagnosis": "version_changed"}
        return
    row |= {"extra_rows": extra, "missing_rows": missing, "result": "compliant"}
    if extra or missing:
        row |= {"result": "discrepancies", "diagnosis": "row_differences"}


def verify_dossier(client, package, dossier, batch_count, job_run_id, reader_alias):
    """Compara cada salida de la última corrida con su respuesta esperada del expediente (DEV)."""
    validate_package(package)
    if reader_alias.replace("-", "_") != "oidc_reader_dev":
        raise ToolError("invalid_schema", "El lector debe identificarse mediante un alias lógico.")
    versions = read_dossier(client, dossier, package["outputs"], batch_count)
    rows = []
    for output in package["outputs"]:
        flat = "__".join(identifier(part) for part in output["table"].split("."))
        row = {
            "environment": "dev",
            "table_name": f"{dossier['catalog']}.{dossier['dossier_schema']}.out__{flat}",
            "output_table": output["table"],
            "comparator": "except_all",
            "databricks_job_run_id": job_run_id,
            "extra_rows": None,
            "missing_rows": None,
            "delta_version": None,
            "expected_delta_version": versions[output["table"]],
            "observed_rows": None,
            "schema_differences": None,
            "reader_alias": reader_alias,
        }
        rows.append((output, row))
    return _collect_outputs(
        rows,
        lambda output, row: _verify_output(client, dossier, output, row),
        "data_verification",
    )


def _count_nulls(client, table, required):
    """Cuenta en una sola lectura las filas y los nulos de cada columna obligatoria."""
    nulls = "".join(
        f", COALESCE(SUM(CASE WHEN {name} IS NULL THEN 1 ELSE 0 END), 0) AS nulls_{index}"
        for index, name in enumerate(required)
    )
    rows = client.execute(f"SELECT COUNT(*) AS observed_rows{nulls} FROM {table}")  # noqa: S608 Nombres validados.
    try:
        ((observed, *counts),) = [[int(value) for value in row.values()] for row in rows]
    except (TypeError, ValueError) as error:
        raise ToolError(
            "data_precondition_failed", "La consulta no devolvió un conteo válido."
        ) from error
    return observed, dict(zip(required, counts, strict=True))


def _verify_contract_output(client, output, row):
    """Completa la fila de una salida de CERTI: esquema, filas, nulos y clave de una versión.

    Una columna ausente deja sin medir solo la cuenta que la necesita; las demás se conservan.
    """
    table = row["table_name"]
    catalog, schema, name = table.split(".")
    row["delta_version"] = delta_version(client, table)
    row["schema_differences"], causes = _schema_causes(
        client, catalog, schema, name, output["columns"]
    )
    missing = {cause.partition(":")[2] for cause in causes if cause.startswith("missing_column:")}
    fixed = f"{table} VERSION AS OF {row['delta_version']}"
    declared = [item["name"] for item in output["columns"] if not item["nullable"]]
    required = [identifier(column) for column in declared if column not in missing]
    row["observed_rows"], nulls = _count_nulls(client, fixed, required)
    causes += [f"null_values:{column}" for column, count in nulls.items() if count]
    if required == declared:
        row["null_violations"] = sum(nulls.values())
    if not missing & set(output["primary_key"]):
        key = ", ".join(identifier(column) for column in output["primary_key"])
        row["duplicate_keys"] = _row_count(
            client,
            f"SELECT COUNT(*) AS row_count FROM (SELECT {key} FROM {fixed} "  # noqa: S608 Nombres validados.
            f"GROUP BY {key} HAVING COUNT(*) > 1) AS repeated",
        )
        if row["duplicate_keys"]:
            causes.append("duplicate_keys")
    if delta_version(client, table) != row["delta_version"]:
        row |= {"result": "failed", "diagnosis": "version_changed"}
        return
    row["result"] = "discrepancies" if causes else "compliant"
    if causes:
        row["diagnosis"] = _join_causes(causes)


def verify_contract(client, package, catalog, job_run_id, reader_alias):
    """Comprueba en CERTI cada salida contra su contrato, sin datos esperados."""
    validate_package(package)
    identifier(catalog)
    if reader_alias.replace("-", "_") != "oidc_reader_certi":
        raise ToolError("invalid_schema", "El lector debe identificarse mediante un alias lógico.")
    rows = []
    for output in package["outputs"]:
        layer, name = (identifier(part) for part in output["table"].split("."))
        row = {
            "environment": "certi",
            "table_name": f"{catalog}.{layer}.{name}",
            "output_table": output["table"],
            "comparator": "contract",
            "databricks_job_run_id": job_run_id,
            "extra_rows": None,
            "missing_rows": None,
            "delta_version": None,
            "observed_rows": None,
            "schema_differences": None,
            "duplicate_keys": None,
            "null_violations": None,
            "reader_alias": reader_alias,
        }
        rows.append((output, row))
    return _collect_outputs(
        rows,
        lambda output, row: _verify_contract_output(client, output, row),
        "contract_verification",
    )


def _job_run(args):
    """Lee la corrida que anotó el despliegue: es la que se verifica."""
    return load_document(args.deployment)["deployment"]["databricks_job_run_id"]


def _dossier_result(client, args, package, dossier):
    """Comprueba el expediente antes de desplegar o compara las salidas tras la última corrida."""
    if args.check_dossier:
        validate_package(package)
        read_dossier(client, dossier, package["outputs"], 1)
        return {"data_verifications": []}
    scenarios = load_document(Path(args.package).with_name("data-scenarios.toml"))
    validate_scenarios(package, scenarios)
    batch_count = max(item.get("acceptance_batch", 1) for item in scenarios["scenarios"])
    return verify_dossier(client, package, dossier, batch_count, _job_run(args), args.reader_alias)


def _matching_dossier(args, package):
    """Exige el expediente en DEV con 0.2 y lo rechaza en 0.1 y en CERTI; PROD no admite 0.2."""
    dossier = requested_dossier(args.catalog, args.dossier_schema)
    current = package.get("schema_version") == "0.2"
    if current and args.env == "prod":
        raise ToolError("invalid_schema", "La operación no admite contratos 0.2 en este ambiente.")
    expected = current and args.env == "dev"
    if expected != bool(dossier) or (args.check_dossier and not dossier):
        raise ToolError("invalid_input", "El expediente no corresponde a la versión del contrato.")
    return dossier


def main():
    """Exige lector diferente de despliegue y rechaza resultados no conformes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="Raíz ETL.")
    parser.add_argument("--package", required=True, help="Contrato TOML de la unidad.")
    parser.add_argument("--catalog", required=True, help="Catálogo físico.")
    parser.add_argument("--env", required=True, choices=["dev", "certi", "prod"])
    parser.add_argument("--unit", required=True, help="Unidad lógica esperada.")
    parser.add_argument("--warehouse-id", required=True, help="Warehouse de consultas SQL.")
    parser.add_argument(
        "--reader-alias", required=True, help="Alias lógico del lector independiente."
    )
    parser.add_argument(
        "--deployment-client-id",
        required=True,
        help="Identidad de despliegue para comprobar separación.",
    )
    parser.add_argument("--dossier-schema", default="", help="Expediente de prueba; vacío en 0.1.")
    parser.add_argument(
        "--check-dossier",
        action="store_true",
        help="Solo comprueba, antes de desplegar, que el expediente existe.",
    )
    parser.add_argument(
        "--deployment",
        default="artifacts/deployment.json",
        help="Fragmento del despliegue, con la corrida que se verifica (0.2).",
    )
    parser.add_argument("--output", required=True, help="Fragmento saneado de evidencia JSON.")
    args = parser.parse_args()
    client = SqlClient(args.root, args.warehouse_id)
    try:
        if (
            not args.deployment_client_id
            or client.env["DATABRICKS_CLIENT_ID"] == args.deployment_client_id
        ):
            raise ToolError(
                "independent_reader_required",
                "Despliegue y lectura deben usar identidades distintas.",
            )
        package = load_document(args.package)
        if package["unit"] != args.unit:
            raise ToolError("invalid_schema", "El contrato no corresponde a la unidad solicitada.")
        dossier = _matching_dossier(args, package)
        if dossier:
            result = _dossier_result(client, args, package, dossier)
        elif package.get("schema_version") == "0.2":
            result = verify_contract(
                client, package, args.catalog, _job_run(args), args.reader_alias
            )
        else:
            result = verify_data(client, package, args.catalog, args.env, args.reader_alias)
    finally:
        client.close()
    write_json(args.output, result)
    if args.check_dossier:
        print("Expediente de prueba localizado.")
        return 0
    if result.get("status") == "failed":
        print(result["diagnosis"])
        return 1
    print("Verificación de datos finalizada; evidencia sin filas de negocio.")
    return int(any(item["result"] != "compliant" for item in result["data_verifications"]))


if __name__ == "__main__":
    sys.exit(cli_entry(main, "data_verification"))
