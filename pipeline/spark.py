"""Shared SparkSession factory."""
from pyspark.sql import SparkSession

from pipeline import config


def get_spark(app_name: str = "olist-pipeline") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(config.SPARK_MASTER)
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
