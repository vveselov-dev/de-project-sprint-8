import os

from pyspark.sql import DataFrame
from pyspark.sql.functions import to_json, struct

from src.config import get_kafka_producer_options
from src.feedback import write_feedback_to_postgres


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Сохраняет уведомления в PostgreSQL и отправляет их в Kafka."""

    batch_df.persist()

    try:
        if batch_df.isEmpty():
            return

        # Сохраняем полную информацию для аналитики feedback
        write_feedback_to_postgres(batch_df)

        # Подготавливаем уведомления для Kafka без поля feedback
        kafka_df = batch_df.select(
            to_json(struct(*batch_df.columns)).alias("value")
        )

        (
            kafka_df
            .write
            .format("kafka")
            .options(**get_kafka_producer_options())
            .option("topic", os.environ["KAFKA_OUTPUT_TOPIC"])
            .save()
        )

    finally:
        batch_df.unpersist()
