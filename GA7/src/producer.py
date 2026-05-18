#!/usr/bin/env python3
"""
Kafka Producer for GCP - Reads data from GCS and publishes to Kafka in batches
"""

import io
import json
import time
import logging

import pandas as pd

from kafka import KafkaProducer
from google.cloud import storage

from config import LOG_FORMAT, KAFKA_CONFIG, KAFKA_TOPIC

BUCKET = "bucket-ibd"
PATH = "GA7/users.csv"


logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)
logger = logging.getLogger(__name__)


class Producer:
    def __init__(
        self, kafka_config: dict, kafka_topic: str, gcs_bucket: str, gcs_path: str
    ):
        self.kafka_config = kafka_config
        self.kafka_topic = kafka_topic

        self.gcs_bucket = gcs_bucket
        self.gcs_path = gcs_path

        self.gcs = storage.Client()

        self.producer = KafkaProducer(
            **self.kafka_config,
            key_serializer=lambda x: x.encode("utf-8") if x else None,
            value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        )

    def read_from_gcs(self):
        logger.info(f"Reading data from GCS: gs://{self.gcs_bucket}/{self.gcs_path}")
        bucket = self.gcs.bucket(self.gcs_bucket)
        blob = bucket.blob(self.gcs_path)

        if not blob.exists():
            raise FileNotFoundError(
                f"File {self.gcs_path} not found in bucket {self.gcs_bucket}"
            )

        df = pd.read_csv(io.StringIO(blob.download_as_text()))
        logger.info(f"Successfully read {len(df)} rows from GCS")

        if len(df) < 1000:
            logger.warning(
                f"Data file has only {len(df)} rows, less than 1000 required"
            )

        return df

    def produce(self, batch_size=10, max_records=1000, interval=10):
        df = self.read_from_gcs().head(max_records)
        records = df.to_dict("records")
        logger.info(f"Producing {len(records)} records in batches of {batch_size}")

        for i in range(0, len(records), batch_size):
            for record in records[i : i + batch_size]:
                self.producer.send(self.kafka_topic, record)

            self.producer.flush()
            logger.info(f"Sent: {i + batch_size}")

            time.sleep(interval)

    def close(self):
        self.producer.close()
        logger.info("Kafka producer closed")


def main():
    logger.info("Starting Kafka Producer...")

    producer = Producer(
        kafka_config=KAFKA_CONFIG,
        kafka_topic=KAFKA_TOPIC,
        gcs_bucket=BUCKET,
        gcs_path=PATH,
    )
    producer.produce()
    producer.close()

    logger.info("Finished")


if __name__ == "__main__":
    main()
