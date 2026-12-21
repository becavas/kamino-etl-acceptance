"""Compara multiplicidades con un lector OIDC independiente y emite solo metadatos."""

import argparse
import json
import re
import sys
import tempfile
from pathlib import Path

from deploy_databricks_bundle import oidc_environment
from emit_evidence import ToolError, cli_entry, load_document, run_command, utc_now, write_json
from validate_etl_contracts import validate_package


class SqlClient:
    """Ejecuta SQL mediante la API oficial usando la autenticación federada del CLI."""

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
                raise ToolError(
                    "independent_reader_required", "La identidad efectiva no es la del lector."
                )
        except Exception:
            self.close()
            raise

    def close(self):
        """Elimina la configuración efímera al terminar la verificación."""
        self.config.cleanup()

    def execute(self, statement):
        """Espera hasta 50 segundos y cancela si no termina; no exporta filas."""
        payload = {
            "warehouse_id": self.warehouse_id,
            "statement": statement,
            "wait_timeout": "50s",
            "on_wait_timeout": "CANCEL",
            "format": "JSON_ARRAY",
            "disposition": "INLINE",
        }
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
            raise ToolError(
                "data_precondition_failed", "No se pudo consultar con el lector independiente."
            )
        response = json.loads(result.stdout)
        if response.get("status", {}).get("state") != "SUCCEEDED" or response.get(
            "manifest", {}
        ).get("truncated"):
            raise ToolError(
                "data_precondition_failed", "La consulta SQL no terminó o quedó truncada."
            )
        columns = [item["name"] for item in response["manifest"]["schema"]["columns"]]
        return [
            dict(zip(columns, row, strict=True))
            for row in response.get("result", {}).get("data_array", [])
        ]


def identifier(value):
    """Acepta solo identificadores SQL de confianza sin interpolación de instrucciones."""
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", value):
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
    return {"data_verifications": results}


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
        result = verify_data(client, package, args.catalog, args.env, args.reader_alias)
    finally:
        client.close()
    write_json(args.output, result)
    print("Comparación EXCEPT ALL finalizada; evidencia sin filas de negocio.")
    return int(any(item["result"] != "compliant" for item in result["data_verifications"]))


if __name__ == "__main__":
    sys.exit(cli_entry(main))
