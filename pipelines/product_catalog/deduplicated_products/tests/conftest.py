"""Sesión Spark local con Delta Lake y almacén temporal aislado para la unidad."""

import os
import shutil
import sys
import tempfile
from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
ETL_ROOT = UNIT_DIR.parents[2]

# Permite importar `pipelines.<domain>.<unit>.src` al ejecutar pytest desde la unidad.
if str(ETL_ROOT) not in sys.path:
    sys.path.insert(0, str(ETL_ROOT))


def _delta_jars():
    """Devuelve los JAR de Delta ya provistos por el entorno, sin descargas."""
    jars = [item for item in os.environ.get("ETL_DELTA_JARS", "").split(os.pathsep) if item]
    if not jars:
        raise RuntimeError("ETL_DELTA_JARS no declara los JAR de Delta Lake 4.0.0.")
    return ",".join(jars)


def _store_preconfigured():
    """Indica si el proceso padre ya fijó un almacén y metastore temporales privados."""
    return "spark.sql.warehouse.dir=" in os.environ.get("PYSPARK_SUBMIT_ARGS", "")


@pytest.fixture(scope="session")
def spark():
    """Crea una sesión `local[*]` con Delta, zona UTC y almacén fuera del árbol ETL."""
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[*]")
        .appName("deduplicated-products-tests")
        .config("spark.jars", _delta_jars())
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
    )
    store = None
    if not _store_preconfigured():
        store = Path(tempfile.mkdtemp(prefix="deduplicated-products-spark-"))
        builder = (
            builder.config("spark.sql.warehouse.dir", (store / "warehouse").as_uri())
            .config("spark.sql.catalogImplementation", "hive")
            .config(
                "spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={store / 'metastore'};create=true",
            )
            .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={store}")
        )
    session = builder.getOrCreate()
    try:
        yield session
    finally:
        session.stop()
        if store is not None:
            shutil.rmtree(store, ignore_errors=True)
