#!/usr/bin/env python3
"""
Pub/Sub Subscriber for Real-time File Line Counting
Subscribes to file upload notifications and counts lines in the uploaded files.
"""

import os
import json

from abc import ABC, abstractmethod

from google.auth import default
from google.cloud import pubsub
from google.cloud import storage
from google.cloud.pubsub_v1.subscriber.message import Message

PROJECT_ID = os.environ.get("PROJECT_ID", default()[1])
SUB_NAME = os.environ.get("TOPIC_NAME", "file-uploaded") + "-sub"
TIMEOUT = float(os.environ.get("TIMEOUT", "300"))  # 5 minutes default


class Subscriber(ABC):
    """Abstract Pub/Sub Subscriber."""

    def __init__(self, project_id: str, subscription_name: str, timeout=60.0):
        """Initialize the subscriber."""
        self.project_id = project_id
        self.sub_name = subscription_name
        self.timeout = timeout

        self.sub_client = pubsub.SubscriberClient()
        self.sub_path = self.sub_client.subscription_path(
            self.project_id, self.sub_name
        )

        print(f"Initialized subscriber for subscription: {self.sub_path}")

    @abstractmethod
    def callback(self, message: Message):
        pass

    def listen(self):
        """Start listening for messages on the subscription."""
        print(f"Starting to listen for messages on {self.sub_path}")
        print(f"Timeout: {self.timeout} seconds")
        print("Press Ctrl+C to stop...")

        future = None

        try:
            # Pull messages
            future = self.sub_client.subscribe(
                self.sub_path,
                callback=self.callback,
                flow_control=pubsub.types.FlowControl(max_messages=10),
            )

            print(f"Listening for messages on {self.sub_path}...")

            # Keep the main thread running
            with self.sub_client:
                try:
                    future.result(timeout=self.timeout)

                except TimeoutError:
                    print(f"Timeout after {self.timeout} seconds")
                    self.cleanup(future)

        except KeyboardInterrupt:
            print("Received interrupt signal. Shutting down...")
            self.cleanup(future)

    def cleanup(self, future):
        """Clean up resources and cancel the future."""
        if future is not None:
            future.cancel()
            future.result()  # Block until shutdown is complete


class SubscriberCounter(Subscriber):
    """Subscriber that processes file upload notifications and counts lines."""

    def __init__(self, project_id: str, subscription_name: str, timeout=60.0):
        super().__init__(project_id, subscription_name, timeout)
        self.storage_client = storage.Client()

    def count(self, bucket: str, file: str):
        """Count lines in a file stored in Google Cloud Storage."""
        blob = self.storage_client.bucket(bucket).blob(file)

        if not blob.exists():
            raise FileNotFoundError(f"File {file} does not exist in bucket {bucket}")

        return len(blob.download_as_text(encoding="utf-8").splitlines())

    def callback(self, message):
        """Process a single Pub/Sub message."""
        message.ack()

        # Decode message data
        data: dict = json.loads(message.data.decode("utf-8"))
        print(f"Received message: {message.message_id}")

        bucket = data.get("bucket")
        file = data.get("file")

        if not bucket or not file:
            print("Invalid message: missing bucket_name or file_name")
            return

        print(f"Processing {file} from {bucket}")

        # Count lines in the file
        count = self.count(bucket, file)
        print(f"Line count for {file}: {count}")


def main():
    print("🚀 Starting File Line Counter Subscriber")
    print(f"Project ID: {PROJECT_ID}")
    print(f"Subscription: {SUB_NAME}")
    print(f"Timeout: {TIMEOUT} seconds")
    print("=" * 60)

    subscriber = SubscriberCounter(PROJECT_ID, SUB_NAME, TIMEOUT)
    subscriber.listen()


if __name__ == "__main__":
    main()
