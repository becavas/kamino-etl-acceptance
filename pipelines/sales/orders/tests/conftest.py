"""Sesión Spark local con Delta Lake y almacén temporal para las pruebas de sales/orders."""

import os
import shutil
import sys
from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
ETL_ROOT = UNIT_DIR.parents[2]

if str(ETL_ROOT) not in sys.path:
    sys.path.insert(0, str(ETL_ROOT))


def _delta_jars():
    """Devuelve los JAR de Delta ya provistos; nunca los descarga."""
    jars = [item for item in os.environ.get("ETL_DELTA_JARS", "").split(os.pathsep) if item]
    missing = [item for item in jars if not Path(item).is_file()]
    if not jars or missing:
        raise RuntimeError("ETL_DELTA_JARS debe enumerar los JAR locales de Delta Lake 4.0.0.")
    return ",".join(jars)


def _store_is_preconfigured():
    """Indica si el proceso padre ya fijó un almacén y un metastore privados."""
    arguments = os.environ.get("PYSPARK_SUBMIT_ARGS", "")
    return "spark.sql.warehouse.dir" in arguments and "javax.jdo.option" in arguments


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Crea una sesión `local[*]` sin red con almacén y metastore temporales fuera de `etl/`."""
    from pyspark.sql import SparkSession

    scratch = tmp_path_factory.mktemp("orders-spark")
    builder = (
        SparkSession.builder.master("local[*]")
        .appName("sales_orders_tests")
        .config("spark.jars", _delta_jars())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.driver.extraJavaOptions", f"-Duser.timezone=UTC -Dderby.system.home={scratch}"
        )
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
    )
    if not _store_is_preconfigured():
        builder = (
            builder.config("spark.sql.warehouse.dir", (scratch / "warehouse").as_uri())
            .config("spark.sql.catalogImplementation", "hive")
            .config(
                "spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={scratch / 'metastore'};create=true",
            )
        )
    artifacts = Path.cwd() / "artifacts"
    artifacts_existed = artifacts.exists()
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()
        shutil.rmtree(scratch, ignore_errors=True)
        # Spark crea en el cwd un árbol de artefactos sin archivos; solo se elimina en ese caso.
        if (
            not artifacts_existed
            and artifacts.is_dir()
            and not any(path.is_file() or path.is_symlink() for path in artifacts.rglob("*"))
        ):
            shutil.rmtree(artifacts, ignore_errors=True)


@pytest.fixture
def volume_root(tmp_path):
    """Carpeta temporal que simula el volumen; cada origen tiene su subcarpeta."""
    root = tmp_path / "volume"
    root.mkdir()
    return root
