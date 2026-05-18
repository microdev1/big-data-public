## Problem Statement

Create a system to count the number of lines in a file in real-time using Google Cloud Functions and Pub/Sub:

1. Upload an input file to a Google Cloud Storage bucket.
2. Implement a Google Cloud Function (GCF) that triggers automatically when a new file is added to the bucket. This function should publish the file name to a Pub/Sub topic.
3. Write a Python program that subscribes to this Pub/Sub topic. When it receives a file name, it should:
    - Access the file from the bucket.
    - Count the number of lines in the file.
    - Print the line count.

Test your solution by uploading a file to the bucket and verifying that the line count is printed.

## Approach

### Steps

1. **Prepare Data**: Place the input file (e.g., `nos.txt`) in the GCS bucket.
2. **Cloud Function**: Deploy the function in `src/pub.py` to GCP. This function is triggered by file uploads to the bucket and publishes file metadata to a Pub/Sub topic.
3. **Pub/Sub Topic**: Create a Pub/Sub topic (default: `file-uploaded`) in your GCP project.
4. **Subscriber**: Run the subscriber in `src/sub.py` locally or on a VM. It listens to the Pub/Sub topic, downloads the file from GCS, counts the lines, and prints the result.
5. **Test**: Upload a file to the bucket and observe the subscriber output.
6. **Cleanup**: Delete GCP resources after use to avoid unnecessary costs.

### Notes

- Mostly the default config or config as in earlier assigments was used for resources.

## Configuration

Set the following environment variables as needed:

| Variable     | Description                  | Default            |
|--------------|------------------------------|--------------------|
| `PROJECT_ID` | GCP Project ID               | `your-project-id`  |
| `TOPIC_NAME` | Pub/Sub topic                | `file-uploaded`    |
| `TIMEOUT`    | Subscriber timeout (seconds) | `300`              |

## Files

- `src/pub.py`: Cloud Function to publish file upload events to Pub/Sub.
- `src/sub.py`: Python subscriber to process Pub/Sub messages and count lines.
- `data/nos.txt`: Example input file.
- `requirements.txt`: Python dependencies.

## Architecture

```
[File Upload] → [Cloud Storage] → [Eventarc Trigger] → [Cloud Function] → [Pub/Sub Topic] → [Python Subscriber] → [Line Count Output]
```

## How It Works

### 1. Trigger
When a file is uploaded to the Cloud Storage bucket, it triggers the Cloud Function via Eventarc.

### 2. Publisher
The Cloud Function (`pub.py`):
- Receives the storage event with file metadata
- Extracts bucket name and file name
- Publishes a message to the Pub/Sub topic with this information

### 3. Subscriber
The Python subscriber (`sub.py`):
- Pulls messages from the Pub/Sub subscription
- Downloads the file from Cloud Storage
- Counts the lines using `splitlines()`
- Prints the result and acknowledges the message
