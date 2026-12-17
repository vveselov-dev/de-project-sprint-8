
from pyspark.sql import SparkSession, DataFrame


def load_marketing_companies(spark: SparkSession) -> DataFrame:
    """
    Загружает справочник маркетинговых акций из PostgreSQL.
    """

    return (
        spark.read
        .format("jdbc")
        .option(
            "url",
            "jdbc:postgresql://localhost:5432/de"
        )
        .option("driver", "org.postgresql.Driver")
        .option("dbtable", "public.marketing_companies")
        .option("user", "jovyan")
        .option("password", "jovyan")
        .load()
    )
