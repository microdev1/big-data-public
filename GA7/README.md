## Problem Statement

Implement a real-time data streaming pipeline using Apache Kafka and Spark Streaming with Google Cloud's Managed Service for Apache Kafka:

1. **Input Data Preparation**:
    - Create an input data file with at least 1000 rows.
    - Upload this file to a Google Cloud Storage (GCS) bucket.
    - You may reuse a file from previous assignments if it meets the row requirement.

2. **Kafka Producer Implementation**:
    - Develop a Producer that reads the input file and splits the data into batches of 10 records each.
    - Send each batch to a Kafka topic, waiting 10 seconds between batches.
    - The Producer should stop after sending 1000 records.

3. **Spark Streaming Consumer**:
    - Implement a Spark Streaming consumer that reads from the same Kafka topic.
    - Every 5 seconds, the consumer should output the count of records received in the last 10 seconds.

4. **Execution**:
    - Run the Producer and Spark Streaming consumer in two separate terminal windows simultaneously.
    - Both processes can be stopped once all 1000 records have been processed.

## Approach

### Steps

1. **Setup Managed Kafka Cluster**: Create a Google Cloud Managed Service for Apache Kafka cluster in the `us-east1` region.
2. **Prepare Data**: Upload the input file (`users.csv` with 120 records) to a GCS bucket for the producer to access.
3. **Authentication**: Implement OAuth2 authentication using GCP Application Default Credentials to securely connect to the managed Kafka cluster.
4. **Producer Implementation**: Create a Kafka producer that reads data from GCS, batches records, and publishes to the Kafka topic with proper timing intervals.
5. **Consumer Implementation**: Develop a Spark Structured Streaming consumer that processes messages from Kafka and performs windowed aggregations.
6. **Cleanup**: Delete GCP resources after testing to avoid unnecessary costs.

### Notes

- Using `us-east1` region for consistency with other resources.
- The solution uses Google Cloud's Managed Service for Apache Kafka for simplified cluster management.
- Authentication is handled through OAuth2 with GCP compute engine service account credentials.
- The consumer implements windowed processing to count records received in the last 10 seconds.

## Configuration

The system uses the following key configurations:

| Component | Configuration | Value |
|-----------|--------------|-------|
| Kafka Cluster | Bootstrap Server | `bootstrap.{CLUSTER_ID}.us-east1.managedkafka.{PROJECT_ID}.cloud.goog:9092` |
| Security | Protocol | `SASL_SSL` with `OAUTHBEARER` |
| Topic | Name | `{TOPIC}` |
| Producer | Batch Size | 10 records |
| Producer | Batch Interval | 10 seconds |
| Consumer | Processing Interval | 5 seconds |
| Consumer | Window Duration | 10 seconds |

## Files

- `src/producer.py`: Kafka producer that reads from GCS and publishes to Kafka in batches.
- `src/consumer.py`: Spark Structured Streaming consumer for windowed message processing.
- `src/config.py`: Configuration settings for Kafka cluster.
- `src/auth.py`: OAuth2 authentication provider for GCP integration.
- `data/users.csv`: Input dataset with user transaction data (1201 rows).
- `requirements.txt`: Python dependencies for the project.

## Architecture

```
[GCS Bucket] → [Kafka Producer] → [Managed Kafka Cluster] → [Spark Streaming Consumer] → [Console Output]
     ↑              ↓                        ↑                         ↓
[users.csv]    [Batch Processing]    [OAuth2 Auth]           [Windowed Aggregation]
```

## Resources

[Google Cloud Managed Service for Apache Kafka](https://cloud.google.com/managed-service-for-apache-kafka/docs/overview)
