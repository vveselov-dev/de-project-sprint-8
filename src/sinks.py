from pyspark.sql import DataFrame
from pyspark.sql.functions import to_json, struct

from src.feedback import write_feedback_to_postgres
from src.config import get_kafka_producer_options

import os


def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Сохраняет результаты в PostgreSQL и отправляет уведомления в Kafka."""

    if batch_df.isEmpty():
        return

    # Сохраняем DataFrame, чтобы не вычислять JOIN повторно
    batch_df.persist()

    try:
        # Сохраняем полную информацию в PostgreSQL
        write_feedback_to_postgres(batch_df)

        # Для Kafka feedback не нужен
        kafka_df = batch_df.select(
            to_json(struct(*batch_df.columns)).alias("value")
        )

        # Отправляем уведомления в Kafka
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