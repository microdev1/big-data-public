#!/usr/bin/env python3
"""
Spark Structured Streaming Consumer
Reads from Kafka and performs windowed aggregations
"""

import logging

from config import KAFKA_CONFIG, KAFKA_TOPIC, LOG_FORMAT
from pyspark.sql import SparkSession, functions as F, types as T

TRIGGER_INTERVAL = "5 seconds"  # Consumer processing interval
WINDOW_DURATION = "10 seconds"  # Aggregation window size

logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)


class Consumer:
    # fmt: off
    schema = T.StructType(
        [
            T.StructField("id",         T.IntegerType(), True),
            T.StructField("name",       T.StringType(), True),
            T.StructField("email",      T.StringType(), True),
            T.StructField("phone",      T.StringType(), True),
            T.StructField("city",       T.StringType(), True),
            T.StructField("country",    T.StringType(), True),
            T.StructField("amount",     T.DoubleType(), True),
            T.StructField("category",   T.StringType(), True),
        ]
    )
    # fmt: on

    def __init__(self, kafka_config: dict, kafka_topic: str):
        self.kafka_config = kafka_config
        self.kafka_topic = kafka_topic
        self.spark = self._create_spark_session()

    def _create_spark_session(self):
        spark = (
            SparkSession.builder.appName("Kafka-Streaming-Consumer")
            .config(
                "spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0",
            )
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
            .getOrCreate()
        )
        logger.info("Spark session created successfully")
        return spark

    def _get_kafka_options(self):
        """Get Kafka options"""
        options = {
            "kafka.bootstrap.servers": ",".join(self.kafka_config["bootstrap_servers"]),
            "subscribe": self.kafka_topic,
            "startingOffsets": "latest",
            "failOnDataLoss": "true",
        }

        return options

    def stream(self, interval=TRIGGER_INTERVAL):
        logger.info("Starting streaming application")

        df = self.spark.readStream.format("kafka")
        for key, value in self._get_kafka_options().items():
            df = df.option(key, value)
        df = df.load()

        logger.info("Raw data logging query started")

        # Parse the JSON value and extract timestamp
        df = df.select(
            F.from_json(F.col("value").cast("string"), self.schema).alias("data"),
            F.col("timestamp"),
        ).select("data.*", "timestamp")

        # Filter records received in last 10 seconds
        df = df.filter(
            F.col("timestamp")
            >= F.current_timestamp() - F.expr(f"INTERVAL {WINDOW_DURATION} SECONDS")
        )

        # Start streaming query with console output
        query = (
            df.writeStream.outputMode("update")
            .format("console")
            .option("truncate", "false")
            .option("checkpointLocation", "/tmp/kafka-streaming-checkpoint")
            .trigger(processingTime=interval)  # Every 5 seconds
            .start()
        )

        logger.info("Streaming application is running. Press Ctrl+C to stop.")

        query.awaitTermination()
        self.spark.stop()

        logger.info("Streaming application stopped")


def main():
    logger.info("Starting Spark Consumer...")

    consumer = Consumer(kafka_config=KAFKA_CONFIG, kafka_topic=KAFKA_TOPIC)
    consumer.stream()

    logger.info("Finished")


if __name__ == "__main__":
    main()
