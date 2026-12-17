# Restaurant Campaign Notification Service

A streaming service that delivers restaurant advertising campaign notifications to subscribed customers.

The service is implemented in Python using Apache Spark Structured Streaming. Advertising campaign events are consumed from Kafka, while customer subscriptions are stored in PostgreSQL.

## Architecture

```text
Kafka: Campaign Events
        |
        v
Spark Structured Streaming
        |
        v
JSON Deserialization
        |
        v
Filter Active Campaigns
        |
        v
JOIN with PostgreSQL Subscribers
        |
        +--------------------+
        |                    |
        v                    v
PostgreSQL Feedback     Kafka Notifications
```

## Technologies

- Python 3.9
- Apache Spark 3.3.0
- Spark Structured Streaming
- Apache Kafka
- PostgreSQL 13
- JDBC
- Docker

## Project Structure

```text
src/
    config.py        # Spark and Kafka configuration
    campaigns.py     # Kafka campaign event reader
    subscribers.py   # PostgreSQL subscription reader
    processing.py    # Campaign filtering and JOIN
    feedback.py      # PostgreSQL notification persistence
    sinks.py         # PostgreSQL and Kafka output handlers
    main.py          # Application entry point

sql/
    01_create_tables.sql    # Database table definitions
    02_seed_subscribers.sql # Sample subscription data

certs/               # Certificates (not tracked by Git)
checkpoints/         # Spark checkpoints (not tracked by Git)
```

## Processing Logic

1. Read advertising campaign events from Kafka.
2. Deserialize JSON messages into a Spark DataFrame using a predefined schema.
3. Filter campaigns that are currently active.
4. Load customer subscriptions from PostgreSQL.
5. Join active campaigns with subscribers using `restaurant_id`.
6. Add `trigger_datetime_created` to each notification.
7. Persist notification records to PostgreSQL `subscribers_feedback`.
8. Publish notifications to the output Kafka topic.

## Database Setup

The service requires PostgreSQL tables:

- `public.subscribers_restaurants` — customer subscriptions to restaurants.
- `public.subscribers_feedback` — history of generated notifications.

### Create Tables

Run the following SQL script:

```text
sql/01_create_tables.sql
```

This script creates the required database tables and their primary keys.

### Load Sample Data

To populate the subscriptions table with sample records, run:

```text
sql/02_seed_subscribers.sql
```

The seed script inserts sample customer subscriptions and skips records that already exist.

The sample data is intended for development and testing.

## Configuration

Connection settings are provided through environment variables.

### Kafka

- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_USERNAME`
- `KAFKA_PASSWORD`
- `KAFKA_INPUT_TOPIC`
- `KAFKA_OUTPUT_TOPIC`
- `KAFKA_GROUP_PREFIX`
- `KAFKA_CA_LOCATION`
- `KAFKA_TRUSTSTORE_LOCATION`
- `KAFKA_TRUSTSTORE_PASSWORD`

### PostgreSQL

- `POSTGRES_JDBC_URL` — defaults to `jdbc:postgresql://localhost:5432/de`
- `POSTGRES_USER` — defaults to `jovyan`
- `POSTGRES_PASSWORD` — defaults to `jovyan`

Credentials, certificates, and local configuration files must not be committed to Git.

## Running the Service

Kafka connection parameters and a running PostgreSQL instance must be available in the environment.

From the project root, run:

```bash
python3 -m src.main
```

Spark dependencies are configured in `src/config.py`.

## Current Limitations

- With `startingOffsets=latest`, the service consumes new events arriving after startup rather than replaying existing topic history.
- PostgreSQL subscriptions are loaded as a static DataFrame. Subscription changes may require restarting the service.
- PostgreSQL and Kafka writes are performed sequentially without a shared transaction.
- Batch retries may result in duplicate PostgreSQL records.
- Spark checkpoints are used to track streaming progress and recover query state.

## Project Status

The core streaming pipeline has been implemented and successfully tested end to end:

Kafka → Spark → PostgreSQL JOIN → PostgreSQL Feedback → Kafka Notifications.

An integration test confirmed that a single active campaign generated 9 notifications for 9 subscribed customers.
