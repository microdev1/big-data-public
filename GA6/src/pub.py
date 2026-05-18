import os
import json
import functions_framework

from google.auth import default
from google.cloud import pubsub

PROJECT_ID: str = os.environ.get("PROJECT_ID", default()[1])
TOPIC_NAME: str = os.environ.get("TOPIC_NAME", "file-uploaded")


@functions_framework.cloud_event
def file_uploaded_handler(cloud_event):
    """
    Cloud Function triggered by Cloud Storage file upload.
    Publishes file name to Pub/Sub topic for processing.

    Args:
        cloud_event: CloudEvent containing storage event data
    """
    # Extract file information from the Cloud Event
    data = cloud_event.data
    file = data.get("name")
    bucket = data.get("bucket")

    print(f"File uploaded: {file} in bucket: {bucket}")

    # Create message payload
    message_data = {
        "file": file,
        "bucket": bucket,
        "timestamp": cloud_event.get("time"),
    }

    # Initialize Pub/Sub publisher client
    pub_client = pubsub.PublisherClient()

    # Publish message to Pub/Sub topic
    topic = pub_client.topic_path(PROJECT_ID, TOPIC_NAME)
    message = json.dumps(message_data).encode("utf-8")

    future = pub_client.publish(topic, message)
    message_id = future.result()

    print(f"Published message {message_id} to topic {topic}")
