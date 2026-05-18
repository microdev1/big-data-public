"""
Shared configuration for NSE Kafka Producer and Consumer
"""

# Kafka Configuration
KAFKA_BROKERS = "10.142.0.46:9092"
KAFKA_TOPIC = "stock-trade"

# Spark Configuration
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0"

# NSE Data Configuration
GITHUB_REPO = "ShabbirHasan1/NSE-Data"
GITHUB_FOLDER = "NSE%20Minute%20Data/NSE_Stocks_Data"

# GCS Configuration
GCS_BUCKET = "bucket-ibd/OPPE2"

# Processing Configuration
MIN_DELAY_BETWEEN_FILES = 60  # seconds
PROCESSING_TIME_TRIGGER = "10 seconds"

# Anomaly Detection Thresholds
PRICE_DEVIATION_THRESHOLD = 1.0  # 1% deviation
VOLUME_SPIKE_THRESHOLD = 1.02  # 2% above average
WATERMARK_DELAY = "2 minutes"
WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"
