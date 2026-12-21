"""Ejecuta Ruff y pytest en verde con vigilancia de escrituras Spark del código ETL."""

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from emit_evidence import (
    cli_entry,
    failure_message,
    load_document,
    read_junit,
    run_command,
    unit_path,
    utc_now,
    write_json,
)
from validate_etl_contracts import validate_package

# Se ejecuta en otro proceso después de pytest, sin importar código de la ETL.
INSPECT_CATALOG = """
import json
import sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
tables = []
for database in spark.catalog.listDatabases():
    for table in spark.catalog.listTables(database.name):
        name = database.name + "." + table.name
        query = "DESCRIBE EXTENDED `" + database.name + "`.`" + table.name + "`"
        details = spark.sql(query).collect()
        location = next((row.data_type for row in details if row.col_name == "Location"), "")
        tables.append({"table": name, "location": location})
with open(sys.argv[1], "w") as target:
    json.dump(tables, target)
spark.stop()
"""


def local_environment(temporary):
    """Fija almacén y metastore vacíos y privados desde el proceso padre."""
    import shlex

    warehouse = temporary / "warehouse"
    settings = {
        "spark.sql.warehouse.dir": warehouse.as_uri(),
        "spark.sql.catalogImplementation": "hive",
        "spark.hadoop.javax.jdo.option.ConnectionURL": (
            f"jdbc:derby:;databaseName={temporary / 'metastore'};create=true"
        ),
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.sql.shuffle.partitions": "1",
        "spark.ui.enabled": "false",
    }
    jars = os.environ.get("ETL_DELTA_JARS", "")
    if jars:
        settings.update(
            {
                "spark.jars": ",".join(jars.split(os.pathsep)),
                "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
                "spark.sql.catalog.spark_catalog": (
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog"
                ),
            }
        )
    arguments = ["--master", "local[2]"]
    for key, value in settings.items():
        arguments += ["--conf", f"{key}={value}"]
    return dict(
        os.environ,
        PYSPARK_SUBMIT_ARGS=shlex.join([*arguments, "pyspark-shell"]),
        PYTHONDONTWRITEBYTECODE="1",
        RUFF_CACHE_DIR=str(temporary / "ruff-cache"),
    )


def inspect_store(temporary, package, env):
    """Inspecciona catálogo y disco después de terminar el proceso evaluado."""
    from urllib.parse import unquote, urlparse

    warehouse = temporary / "warehouse"
    allowed = {
        item["table"]: warehouse
        / (item["table"].split(".")[0] + ".db")
        / item["table"].split(".")[1]
        for item in package["sources"] + package["outputs"]
    }
    if (temporary / "metastore").exists():
        report = temporary / "catalog.json"
        process = run_command(
            [sys.executable, "-I", "-c", INSPECT_CATALOG, str(report)], temporary, env
        )
        if process.returncode or not report.is_file():
            return True
        for item in load_document(report):
            location = Path(unquote(urlparse(item["location"]).path)).resolve()
            if item["table"] not in allowed or location != allowed[item["table"]].resolve():
                return True
    for path in warehouse.rglob("*"):
        if path.is_symlink() or not any(
            path == target or path in target.parents or target in path.parents
            for target in allowed.values()
        ):
            return True
    # Las rutas directas relativas se crean en un cwd vacío, separado del código.
    return any(
        path.is_symlink() or (path.is_file() and path.name != "derby.log")
        for path in (temporary / "work").rglob("*")
    )


def run_quality(root, domain, unit, tests_only=False):
    """Ejecuta puertas; omisiones, cero pruebas o escrituras indebidas nunca dan verde."""
    root = Path(root).resolve()
    directory = root / unit_path(domain, unit)
    package = load_document(directory / "package.toml")
    validate_package(package)
    results = []
    for command in (
        [sys.executable, "-m", "ruff", "check", "tests" if tests_only else "."],
        [
            sys.executable,
            "-m",
            "ruff",
            "format",
            "--check",
            "tests" if tests_only else ".",
        ],
    ):
        process = run_command(command, directory, dict(os.environ, RUFF_NO_CACHE="true"))
        results.append(
            {
                "suite": "ruff",
                "command": "ruff " + " ".join(command[3:]),
                "result": "green" if process.returncode == 0 else "red",
                "passed_count": int(process.returncode == 0),
                "failed_count": int(process.returncode != 0),
                "executed_at": utc_now(),
                "failed_cases": [],
            }
        )
    violation = False
    if not tests_only:
        with tempfile.TemporaryDirectory(prefix="etl-quality-") as temporary:
            temporary = Path(temporary)
            work = temporary / "work"
            work.mkdir()
            report = temporary / "pytest-report.xml"
            env = local_environment(temporary)
            env["PYTHONPATH"] = os.pathsep.join([str(root), env.get("PYTHONPATH", "")])
            command = [
                sys.executable,
                "-m",
                "pytest",
                f"--rootdir={directory}",
                "-p",
                "no:cacheprovider",
                f"--basetemp={work / 'fixtures'}",
                str(directory / "tests"),
                f"--junitxml={report}",
                "-o",
                "junit_family=xunit2",
            ]
            process = run_command(command, work, env)
            violation = inspect_store(temporary, package, env)
            cases = read_junit(report) if report.exists() else []
            failed = []
            for case in cases:
                status = "error" if case.find("error") is not None else "failed"
                if case.find("error") is not None or case.find("failure") is not None:
                    failed.append(
                        {
                            "case": case.get("classname", "") + "::" + case.get("name", "caso"),
                            "status": status,
                            "message": failure_message(case),
                        }
                    )
            is_green = (
                process.returncode == 0
                and bool(cases)
                and not failed
                and not any(case.find("skipped") is not None for case in cases)
                and not violation
            )
            results.append(
                {
                    "suite": "pytest",
                    "command": "pytest --junitxml=pytest-report.xml -o junit_family=xunit2 tests",
                    "result": "green" if is_green else "red",
                    "passed_count": sum(not list(case) for case in cases),
                    "failed_count": len(failed),
                    "failed_cases": failed,
                    "executed_at": utc_now(),
                }
            )
    error = (
        "output_contract_violation"
        if violation
        else ("fixable_defect" if any(item["result"] != "green" for item in results) else None)
    )
    return {
        "test_results": results,
        "status": "failed" if error else "completed",
        "error_code": error,
        "diagnosis": "Puertas de calidad superadas."
        if not error
        else "Falló una puerta de calidad.",
    }


def main():
    """Genera un fragmento de evidencia incluso ante un fallo corregible."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="Árbol ETL preparado.")
    parser.add_argument("--domain", required=True, help="Dominio lógico.")
    parser.add_argument("--unit", required=True, help="Unidad lógica.")
    parser.add_argument(
        "--tests-only", action="store_true", help="Solo Ruff del carril de pruebas."
    )
    parser.add_argument("--output", required=True, help="Fragmento JSON de evidencia.")
    args = parser.parse_args()
    result = run_quality(args.root, args.domain, args.unit, args.tests_only)
    write_json(args.output, result)
    print(
        json.dumps(
            {key: result[key] for key in ("status", "error_code", "diagnosis")},
            ensure_ascii=False,
        )
    )
    return int(result["status"] != "completed")


if __name__ == "__main__":
    sys.exit(cli_entry(main))
