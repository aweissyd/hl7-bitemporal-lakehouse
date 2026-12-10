"""Local Spark session with Delta Lake (and optionally the Kafka source) configured."""

from __future__ import annotations

import os
import sys

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


def get_spark(app: str = "hl7lake", cores: int = 4, kafka: bool = False, shuffle_partitions: int = 8):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers must run the same interpreter
    builder = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName(app)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
        .config("spark.driver.memory", os.environ.get("HL7LAKE_DRIVER_MEMORY", "4g"))
    )
    if os.environ.get("HL7LAKE_JAVA_OPTS"):
        builder = builder.config("spark.driver.extraJavaOptions", os.environ["HL7LAKE_JAVA_OPTS"])
    extra = [KAFKA_PACKAGE] if kafka else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
