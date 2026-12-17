from pyspark.sql import DataFrame
from pyspark.sql.functions import col, current_timestamp, unix_timestamp


def filter_active_campaigns(campaigns: DataFrame) -> DataFrame:
    """Оставляет кампании, активные в момент обработки."""

    current_time = unix_timestamp(current_timestamp())

    return campaigns.filter(
        (col("adv_campaign_datetime_start") <= current_time)
        & (col("adv_campaign_datetime_end") >= current_time)
    )


def join_campaigns_with_subscribers(
    campaigns: DataFrame,
    subscribers: DataFrame,
) -> DataFrame:
    """Находит клиентов, подписанных на рестораны активных кампаний."""

    active_campaigns = filter_active_campaigns(campaigns)

    return (
        active_campaigns
        .join(
            subscribers,
            on="restaurant_id",
            how="inner",
        )
        .select(
            "restaurant_id",
            "adv_campaign_id",
            "adv_campaign_content",
            "adv_campaign_owner",
            "adv_campaign_owner_contact",
            "adv_campaign_datetime_start",
            "adv_campaign_datetime_end",
            "datetime_created",
            "client_id",
        )
        .withColumn(
            "trigger_datetime_created",
            unix_timestamp(current_timestamp()).cast("int"),
        )
    )