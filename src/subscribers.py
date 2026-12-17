
import os

from pyspark.sql import DataFrame
from pyspark.sql import SparkSession


def read_subscribers(spark: SparkSession) -> DataFrame:
    """Читает подписки на рестораны из PostgreSQL."""

    jdbc_url = os.environ.get(
        "POSTGRES_JDBC_URL",
        "jdbc:postgresql://localhost:5432/de",
    )

    connection_properties = {
        "user": os.environ.get("POSTGRES_USER", "jovyan"),
        "password": os.environ.get("POSTGRES_PASSWORD", "jovyan"),
        "driver": "org.postgresql.Driver",
    }

    return (
        spark.read
        .jdbc(
            url=jdbc_url,
            table="public.subscribers_restaurants",
            properties=connection_properties,
        )
    )
