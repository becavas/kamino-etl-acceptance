"""Sesión Spark local con Delta Lake y almacén temporal para sales/orders."""

import os
import sys

import pytest

from .support import (
    CATALOG,
    NON_UTC_ZONE,
    OUTPUT,
    REPO_ROOT,
    STAGING_TABLE,
    JobRunner,
    LocalSetNotNull,
)

# Los puntos de entrada se importan como `pipelines.<dominio>.<unidad>.src.<módulo>`.
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Inicia Spark `local[*]` sin red, con los JAR de Delta provistos y metastore temporal."""
    from pyspark.sql import SparkSession

    jars = [path for path in os.environ.get("ETL_DELTA_JARS", "").split(os.pathsep) if path]
    if not jars:
        pytest.fail("ETL_DELTA_JARS no indica los JAR de Delta Lake 4.0.0.")
    base = tmp_path_factory.mktemp("spark")
    session = (
        SparkSession.builder.master("local[*]")
        .appName("sales-orders-tests")
        .config("spark.jars", ",".join(jars))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.catalogImplementation", "hive")
        .config("spark.sql.warehouse.dir", (base / "warehouse").as_uri())
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={base / 'metastore'};create=true",
        )
        .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={base / 'derby'}")
        .config("spark.sql.session.timeZone", NON_UTC_ZONE)
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


def _drop_tables(spark):
    for table in (OUTPUT["table"], STAGING_TABLE):
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{table}")


@pytest.fixture
def job(spark, tmp_path, monkeypatch):
    """Entrega un Job con volumen propio y tablas de la unidad vacías."""
    schema = OUTPUT["table"].split(".")[0]
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG}.{schema}")
    _drop_tables(spark)
    yield JobRunner(spark, tmp_path / "volume", monkeypatch)
    _drop_tables(spark)


@pytest.fixture
def local_not_null(monkeypatch):
    """Sustituye `SET NOT NULL`, que Delta local rechaza, solo en las pruebas de migración."""
    return LocalSetNotNull(monkeypatch)
