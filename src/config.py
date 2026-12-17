
import os
import uuid

from pyspark.sql import SparkSession


SPARK_PACKAGES = ",".join(
    [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0",
        "org.postgresql:postgresql:42.4.0",
    ]
)


def jaas_escape(value: str) -> str:
    """Экранирует спецсимволы для JAAS-конфигурации Kafka."""
    return value.replace("\\", "\\\\").replace('"', '\\"')


def get_kafka_options() -> dict:
    """Возвращает параметры подключения к Kafka для чтения."""

    username = jaas_escape(os.environ["KAFKA_USERNAME"])
    password = jaas_escape(os.environ["KAFKA_PASSWORD"])
    group_prefix = os.environ["KAFKA_GROUP_PREFIX"]

    return {
        "kafka.bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="{username}" '
            f'password="{password}";'
        ),
        "kafka.group.id": group_prefix + str(uuid.uuid4()),
        "kafka.ssl.truststore.location": os.environ[
            "KAFKA_TRUSTSTORE_LOCATION"
        ],
        "kafka.ssl.truststore.type": "JKS",
        "kafka.ssl.truststore.password": os.environ.get(
            "KAFKA_TRUSTSTORE_PASSWORD", "changeit"
        ),
    }


def get_kafka_producer_options() -> dict:
    """Возвращает параметры подключения Kafka для записи."""

    options = get_kafka_options()
    options.pop("kafka.group.id")

    return options


def create_spark_session(app_name: str) -> SparkSession:
    """Создаёт SparkSession с зависимостями Kafka и PostgreSQL."""

    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .getOrCreate()
    )
