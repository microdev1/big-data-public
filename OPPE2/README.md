## Problem Statement

Implement a real-time NSE stock anomaly detection system using Apache Kafka and Spark Structured Streaming:

1. **Data Ingestion**:
    - Set up a Kafka producer to stream NSE stock minute-level data from GitHub repository.
    - Process stock data in time-based batches with rate limiting.

2. **Anomaly Detection**:
    - Implement a Spark Structured Streaming consumer that processes stock data in real-time.
    - Detect two types of anomalies:
        - **A1 (Price Deviation)**: Significant price deviations (>1%) from batch average
        - **A2 (Volume Spike)**: Volume spikes exceeding 102% of batch average
    - Use time-based windowing (5-minute windows) for statistical analysis.

3. **Output Management**:
    - Display detected anomalies in real-time via console output.
    - Store anomaly data to Google Cloud Storage for further analysis.
    - Support both local testing and cloud deployment scenarios.

4. **Data Processing**:
    - Handle late-arriving data using watermarks.
    - Process multiple NSE stock symbols simultaneously.
    - Maintain proper partitioning by stock symbol for scalability.

## Approach

### Steps

1. **Setup Kafka Infrastructure**: Configure Apache Kafka cluster using marketplace image with appropriate topics for NSE stock data streaming.
2. **Data Source Integration**: Connect to NSE stock data repository on GitHub containing minute-level stock data in CSV format.
3. **Producer Implementation**: Create a Kafka producer that fetches NSE data, applies rate limiting, and streams data by symbol and time windows.
4. **Consumer Implementation**: Develop a Spark Structured Streaming consumer with windowed anomaly detection algorithms.
5. **Cloud Integration**: Configure Google Cloud Storage integration for persistent anomaly storage.
6. **Testing & Monitoring**: Run producer and consumer simultaneously to validate real-time anomaly detection.

## Configuration

The system uses the following key configurations:

| Component | Configuration | Value |
|-----------|--------------|-------|
| Kafka Cluster | Bootstrap Server | `10.142.0.46:9092` |
| Topic | Name | `stock-trades` |
| Data Source | Repository | `ShabbirHasan1/NSE-Data` |
| Window | Duration | 5 minutes |
| Watermark | Delay | 5 minutes |
| Thresholds | Price Deviation | 1.0% |
| Thresholds | Volume Spike | 102% |
| Processing | Trigger Interval | 10 seconds |
| Storage | Trigger Interval | 30 seconds |
| Rate Limiting | File Interval | 60 seconds |

## Files

- `src/producer.py`: Kafka producer for streaming NSE stock data from GitHub repository.
- `src/consumer.py`: Spark Structured Streaming consumer with anomaly detection algorithms.
- `src/config.py`: Centralized configuration settings for Kafka, Spark, and anomaly detection.
- `src/auth.py`: Authentication utilities for cloud services integration.
- `data/data.csv`: Sample NSE stock data for local testing and development.
- `requirements.txt`: Python dependencies including PySpark, Kafka, and GCS libraries.
- `assets/`: Architecture diagrams showing data flow and anomaly detection pipeline.

## Architecture

```
[GitHub NSE Data] → [Kafka Producer] → [Kafka Cluster] → [Spark Streaming Consumer] → [Anomaly Detection] → [Console + GCS Output]
        ↑                ↓                    ↑                      ↓                        ↓
   [CSV Files]    [Rate Limiting]    [stock-trades topic]    [Time Windows]          [A1/A2 Classification]
```

## Implementation Details

### Anomaly Detection Algorithm

The system implements two primary anomaly detection mechanisms:

#### 1. Price Deviation Anomaly (A1)
- Calculates percentage deviation of current price from batch average
- Threshold: 1.0% deviation from window average
- Formula: `|current_price - batch_avg_price| / batch_avg_price * 100 > 1.0%`

#### 2. Volume Spike Anomaly (A2)
- Detects unusual trading volume compared to window average
- Threshold: 102% of batch average volume
- Formula: `current_volume > batch_avg_volume * 1.02`

#### 3. Combined Anomaly (A1_A2_BOTH)
- Identifies records exhibiting both price and volume anomalies simultaneously
- Indicates potentially significant market events

### Data Processing Pipeline

#### Producer Pipeline:
1. **File Discovery**: Fetch NSE CSV file list from GitHub API
2. **Symbol Extraction**: Parse stock symbols from filename patterns
3. **Rate Limiting**: Apply 60-second delays between file processing
4. **Batch Creation**: Split hourly data into streaming batches
5. **Kafka Publishing**: Send JSON messages partitioned by symbol

#### Consumer Pipeline:
1. **Stream Reading**: Consume from Kafka with proper deserialization
2. **Timestamp Parsing**: Handle NSE timestamp format with timezone
3. **Windowing**: Create 5-minute tumbling windows per symbol
4. **Statistical Computation**: Calculate batch averages, max, and standard deviations
5. **Anomaly Classification**: Apply thresholds to identify anomalous trades
6. **Output Generation**: Stream to console and persist to GCS

### Data Schema

#### Stock Data Schema:
```json
{
  "timestamp": "2017-01-02 09:15:00",
  "open": 340.0,
  "high": 340.0,
  "low": 340.0,
  "close": 340.0,
  "volume": 11.0
}
```

#### Anomaly Output Schema:
```json
{
  "symbol": "STOCKNAME",
  "timestamp": "2017-01-02 09:15:00",
  "window_start": "2017-01-02 09:15:00",
  "window_end": "2017-01-02 09:20:00",
  "current_price": 340.0,
  "current_volume": 11.0,
  "batch_max_price": 343.7,
  "batch_avg_price": 341.2,
  "batch_avg_volume": 8.5,
  "price_deviation_pct": 1.5,
  "anomaly_type": "A1_PRICE_DEVIATION"
}
```

## Usage Examples

### Running the Producer:
```python
from src.producer import NSEKafkaProducer

producer = NSEKafkaProducer()
producer.stream_nse_data_batched()
```

### Running the Consumer:
```python
from src.consumer import NSEAnomalyDetector

detector = NSEAnomalyDetector()
detector.run_anomaly_detection()
```

## Performance Considerations

- **Partitioning**: Data partitioned by stock symbol for parallel processing
- **Watermarking**: 5-minute watermark handles late-arriving data
- **Batch Processing**: Configurable trigger intervals for performance tuning
- **Memory Management**: Structured streaming with checkpointing for fault tolerance
- **Rate Limiting**: Prevents overwhelming downstream systems

## Monitoring & Alerting

The system provides multiple monitoring capabilities:

1. **Console Output**: Real-time anomaly display with detailed metrics
2. **GCS Storage**: Persistent anomaly records for historical analysis
3. **Batch Statistics**: Window-level aggregations for trend analysis
4. **Error Handling**: Graceful handling of malformed data and network issues

## Cloud Integration

- **Google Cloud Storage**: Persistent storage for anomaly data and checkpoints
- **Managed Kafka**: Can be adapted to use Google Cloud Managed Kafka
- **Dataproc**: Compatible with Google Cloud Dataproc for Spark execution
- **Authentication**: Supports GCP service account authentication

## Testing Strategy

1. **Local Development**: Use sample data for algorithm validation
2. **Integration Testing**: Validate end-to-end pipeline with real NSE data
3. **Performance Testing**: Measure throughput and latency under load
4. **Anomaly Validation**: Verify detection accuracy with known anomalous patterns

## Resources

- [NSE Data Repository](https://github.com/ShabbirHasan1/NSE-Data)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spark Structured Streaming Guide](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
- [Google Cloud Storage Python Client](https://cloud.google.com/storage/docs/reference/libraries)
