"""Fixtures de Spark local con Delta Lake y contratos aprobados de la unidad."""

import os
import shlex
import sys
import tomllib
from pathlib import Path

import pytest

UNIT_DIR = Path(__file__).resolve().parents[1]
ETL_ROOT = UNIT_DIR.parents[2]

if str(ETL_ROOT) not in sys.path:
    sys.path.insert(0, str(ETL_ROOT))


def load_contract(name):
    """Lee un contrato TOML aprobado de la unidad."""
    return tomllib.loads((UNIT_DIR / name).read_text(encoding="utf-8"))


def _configured_keys():
    """Devuelve las claves ya fijadas por el entorno de ejecución en PYSPARK_SUBMIT_ARGS."""
    arguments = shlex.split(os.environ.get("PYSPARK_SUBMIT_ARGS", ""))
    keys = set()
    for flag, value in zip(arguments, arguments[1:], strict=False):
        if flag == "--conf" and "=" in value:
            keys.add(value.split("=", 1)[0])
    return keys


def _local_settings(temporary):
    """Construye la configuración local, sin red, con almacén y metastore temporales."""
    jars = [item for item in os.environ.get("ETL_DELTA_JARS", "").split(os.pathsep) if item]
    if not jars:
        raise RuntimeError("ETL_DELTA_JARS no proporciona los JAR de Delta Lake 4.0.0.")
    return {
        "spark.jars": ",".join(jars),
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.catalogImplementation": "hive",
        "spark.sql.warehouse.dir": (temporary / "warehouse").as_uri(),
        "spark.hadoop.javax.jdo.option.ConnectionURL": (
            f"jdbc:derby:;databaseName={temporary / 'metastore'};create=true"
        ),
        "spark.driver.extraJavaOptions": (
            f"-Dderby.stream.error.file={temporary / 'derby.log'} -Duser.timezone=UTC"
        ),
        "spark.driver.bindAddress": "127.0.0.1",
        "spark.driver.host": "127.0.0.1",
        "spark.sql.shuffle.partitions": "1",
        "spark.ui.enabled": "false",
        "spark.pyspark.python": sys.executable,
        "spark.pyspark.driver.python": sys.executable,
    }


class SparkProvider:
    """Mantiene una única sesión local y la recrea si el código evaluado la detiene."""

    def __init__(self, temporary):
        """Guarda el directorio temporal privado de almacén y metastore."""
        self.temporary = temporary

    def session(self):
        """Devuelve la sesión activa en UTC con Delta Lake disponible."""
        from pyspark.sql import SparkSession

        active = SparkSession.getActiveSession()
        if active is None or active.sparkContext._jsc is None:
            builder = SparkSession.builder.master("local[*]").appName("deduplicated-products")
            configured = _configured_keys()
            for key, value in _local_settings(self.temporary).items():
                if key not in configured:
                    builder = builder.config(key, value)
            active = builder.enableHiveSupport().getOrCreate()
        active.conf.set("spark.sql.session.timeZone", "UTC")
        return active


@pytest.fixture(scope="session")
def spark_provider(tmp_path_factory):
    """Crea el proveedor de sesiones de Spark para toda la ejecución de pytest."""
    from pyspark.sql import SparkSession

    # Directorio sin numerar ni enlaces simbólicos dentro del basetemp privado de pytest.
    temporary = tmp_path_factory.getbasetemp() / "spark-local"
    temporary.mkdir(exist_ok=True)
    provider = SparkProvider(temporary)
    yield provider
    active = SparkSession.getActiveSession()
    if active is not None and active.sparkContext._jsc is not None:
        active.stop()


@pytest.fixture
def spark(spark_provider):
    """Entrega una sesión de Spark local operativa para cada prueba."""
    return spark_provider.session()


@pytest.fixture(scope="session")
def package_contract():
    """Contrato aprobado package.toml."""
    return load_contract("package.toml")


@pytest.fixture(scope="session")
def scenarios_contract():
    """Contrato aprobado data-scenarios.toml."""
    return load_contract("data-scenarios.toml")
