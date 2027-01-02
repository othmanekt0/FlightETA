"""The quick tests need neither Kafka, nor MySQL, nor the Internet: just Python, Java and Spark."""
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

RACINE = Path(__file__).parent.parent
sys.path[:0] = [str(RACINE / "spark"), str(RACINE / "ingestion")]
collect_ignore = ["e2e.py"]


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[2]").appName("tests")
        .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def prediction(spark, monkeypatch):
    """The prediction module, without an MLflow server or a MySQL database."""
    faux_mlflow = SimpleNamespace(set_tracking_uri=lambda _: None, spark=SimpleNamespace(load_model=lambda _: None))
    monkeypatch.setitem(sys.modules, "mlflow", faux_mlflow)
    monkeypatch.setitem(sys.modules, "service", SimpleNamespace(publier=lambda *_: None))
    monkeypatch.delitem(sys.modules, "prediction", raising=False)
    import prediction
    return prediction
