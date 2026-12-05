"""Fixtures partagées : une seule session Spark locale (avec Delta si disponible) pour tous les tests."""
import pytest


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("tests-sncf")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
    )
    try:
        from delta import configure_spark_with_delta_pip
    except ImportError:
        session = builder.getOrCreate()
    else:
        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
