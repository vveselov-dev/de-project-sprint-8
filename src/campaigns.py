
import os

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StringType,
    StructType,
    StructField,
    LongType,
)

from src.config import get_kafka_options


CAMPAIGN_SCHEMA = StructType(
    [
        StructField("restaurant_id", StringType(), False),
        StructField("adv_campaign_id", StringType(), False),
        StructField("adv_campaign_content", StringType(), False),
        StructField("adv_campaign_owner", StringType(), False),
        StructField("adv_campaign_owner_contact", StringType(), False),
        StructField("adv_campaign_datetime_start", LongType(), False),
        StructField("adv_campaign_datetime_end", LongType(), False),
        StructField("datetime_created", LongType(), False),
    ]
)


def read_campaigns(spark) -> DataFrame:
    """Читает поток рекламных кампаний из Kafka и разбирает JSON."""

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .options(**get_kafka_options())
        .option("subscribe", os.environ["KAFKA_INPUT_TOPIC"])
        .option("startingOffsets", "latest")
        .load()
    )

    return (
        kafka_stream
        .select(col("value").cast("string").alias("campaign_json"))
        .select(
            from_json(
                col("campaign_json"),
                CAMPAIGN_SCHEMA,
            ).alias("campaign")
        )
        .select("campaign.*")
    )
