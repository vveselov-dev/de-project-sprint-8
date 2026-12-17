import os

from pyspark.sql import DataFrame
from pyspark.sql.functions import lit


def write_feedback_to_postgres(batch_df: DataFrame) -> None:
    """Сохраняет уведомления для подписчиков в PostgreSQL."""

    jdbc_url = os.environ.get(
        "POSTGRES_JDBC_URL",
        "jdbc:postgresql://localhost:5432/de",
    )

    connection_properties = {
        "user": os.environ.get("POSTGRES_USER", "jovyan"),
        "password": os.environ.get("POSTGRES_PASSWORD", "jovyan"),
        "driver": "org.postgresql.Driver",
    }

    feedback_df = batch_df.withColumn("feedback", lit(None).cast("string"))

    (
        feedback_df
        .write
        .mode("append")
        .jdbc(
            url=jdbc_url,
            table="public.subscribers_feedback",
            properties=connection_properties,
        )
    )