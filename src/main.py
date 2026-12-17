
from src.config import create_spark_session
from src.campaigns import read_campaigns
from src.subscribers import read_subscribers
from src.processing import join_campaigns_with_subscribers
from src.sinks import process_batch


def main() -> None:
    spark = create_spark_session("restaurant-campaign-notifications")

    try:
        campaigns = read_campaigns(spark)
        subscribers = read_subscribers(spark)

        notifications = join_campaigns_with_subscribers(
            campaigns,
            subscribers,
        )

        query = (
            notifications.writeStream
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                "/workspace/checkpoints/campaign-notifications",
            )
            .start()
        )

        query.awaitTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
