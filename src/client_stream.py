
import os
import uuid

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    from_unixtime,
    to_timestamp,
    current_timestamp,
    radians,
    sin,
    cos,
    sqrt,
    atan2,
    lit,
    least,
    greatest,
    struct,
    to_json,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
)

from postgres_source import load_marketing_companies


EARTH_RADIUS_METERS = 6_371_000
MAX_DISTANCE_METERS = 1_000


def jaas_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def get_kafka_connection_options() -> dict:
    """
    Общие параметры защищённого подключения к Kafka.
    """

    username = jaas_escape(os.environ["KAFKA_USERNAME"])
    password = jaas_escape(os.environ["KAFKA_PASSWORD"])

    return {
        "kafka.bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="{username}" password="{password}";'
        ),
        "kafka.ssl.truststore.location": (
            "/workspace/certs/kafka-truststore.jks"
        ),
        "kafka.ssl.truststore.type": "JKS",
        "kafka.ssl.truststore.password": "changeit",
    }


def get_kafka_consumer_options() -> dict:
    """
    Параметры чтения Kafka с уникальной consumer group.
    """

    options = get_kafka_connection_options()

    options["kafka.group.id"] = (
        os.environ["KAFKA_GROUP_PREFIX"] + str(uuid.uuid4())
    )

    return options


def calculate_distance(df):
    """
    Расстояние между клиентом и рекламной точкой по формуле Haversine.
    Результат в метрах.
    """

    lat1 = radians(col("lat"))
    lon1 = radians(col("lon"))

    lat2 = radians(col("point_lat"))
    lon2 = radians(col("point_lon"))

    dlat = lat2 - lat1
    dlon = lon2 - lon1

    a = (
        sin(dlat / 2) ** 2
        + cos(lat1) * cos(lat2) * sin(dlon / 2) ** 2
    )

    a = least(greatest(a, lit(0.0)), lit(1.0))

    c = 2 * atan2(sqrt(a), sqrt(1 - a))

    return df.withColumn(
        "distance",
        lit(EARTH_RADIUS_METERS) * c
    )


def main():
    spark = (
        SparkSession.builder
        .master("local")
        .appName("project-client-campaign-service")
        .config(
            "spark.jars.packages",
            ",".join([
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
                "org.postgresql:postgresql:42.4.0",
            ])
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Загружаем рекламные акции из PostgreSQL.
        adv_campaign_df = load_marketing_companies(spark)

        # 2. Схема входящего JSON из Kafka.
        input_schema = StructType([
            StructField("client_id", StringType(), True),
            StructField("timestamp", LongType(), True),
            StructField("lat", DoubleType(), True),
            StructField("lon", DoubleType(), True),
        ])

        # 3. Читаем поток геолокаций из Kafka.
        raw_stream = (
            spark.readStream
            .format("kafka")
            .options(**get_kafka_consumer_options())
            .option("subscribe", os.environ["KAFKA_INPUT_TOPIC"])
            .option("startingOffsets", "latest")
            .load()
        )

        # 4. Разбираем JSON.
        client_stream_df = (
            raw_stream
            .select(
                from_json(
                    col("value").cast("string"),
                    input_schema
                ).alias("event")
            )
            .select(
                col("event.client_id").alias("client_id"),
                to_timestamp(
                    from_unixtime(col("event.timestamp"))
                ).alias("timestamp"),
                col("event.lat").alias("lat"),
                col("event.lon").alias("lon"),
            )
        )

        # 5. Удаляем дубликаты в пределах 10 минут.
        deduplicated_stream = (
            client_stream_df
            .withWatermark("timestamp", "10 minutes")
            .dropDuplicates(["client_id", "timestamp"])
        )

        # 6. Объединяем поток клиентов со статичным справочником акций.
        joined_stream = deduplicated_stream.crossJoin(adv_campaign_df)

        # 7. Рассчитываем расстояние.
        distance_stream = calculate_distance(joined_stream)

        # 8. Оставляем клиентов в радиусе одного километра.
        nearby_stream = distance_stream.filter(
            col("distance") <= MAX_DISTANCE_METERS
        )

        # 9. Формируем выходное сообщение.
        result_stream = nearby_stream.select(
            col("client_id"),
            col("distance"),
            col("id").alias("adv_campaign_id"),
            col("name").alias("adv_campaign_name"),
            col("description").alias("adv_campaign_description"),
            col("start_time").alias("adv_campaign_start_time"),
            col("end_time").alias("adv_campaign_end_time"),
            col("point_lat").alias("adv_campaign_point_lat"),
            col("point_lon").alias("adv_campaign_point_lon"),
            current_timestamp().alias("created_at"),
        )

        # 10. Сериализуем все поля в JSON внутри колонки value.
        kafka_output_stream = result_stream.select(
            to_json(
                struct(
                    col("client_id"),
                    col("distance"),
                    col("adv_campaign_id"),
                    col("adv_campaign_name"),
                    col("adv_campaign_description"),
                    col("adv_campaign_start_time"),
                    col("adv_campaign_end_time"),
                    col("adv_campaign_point_lat"),
                    col("adv_campaign_point_lon"),
                    col("created_at"),
                )
            ).alias("value")
        )

        # 11. Отправляем сообщения в выходной Kafka-топик.
        query = (
            kafka_output_stream.writeStream
            .format("kafka")
            .options(**get_kafka_connection_options())
            .option("topic", os.environ["KAFKA_OUTPUT_TOPIC"])
            .outputMode("append")
            .trigger(processingTime="1 minute")
            .option(
                "checkpointLocation",
                "/workspace/checkpoints/kafka-output-v1"
            )
            .start()
        )

        print("Streaming service started.")
        print("Waiting for client events...")

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
