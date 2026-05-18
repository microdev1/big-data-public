"""
NSE Stock Anomaly Detection using Spark Structured Streaming
Consumes from Kafka and detects price and volume anomalies
"""

import os
import tempfile

from datetime import datetime
from google.cloud import storage
from pyspark.sql import SparkSession, DataFrame, functions as F, types as T

from config import (
    KAFKA_BROKERS,
    KAFKA_TOPIC,
    SPARK_KAFKA_PACKAGE,
    GCS_BUCKET,
    PROCESSING_TIME_TRIGGER,
    PRICE_DEVIATION_THRESHOLD,
    VOLUME_SPIKE_THRESHOLD,
)


class NSEAnomalyDetector:
    # fmt: off
    schema = T.StructType([
        T.StructField("timestamp",  T.StringType(), True),
        T.StructField("open",       T.FloatType(),  True),
        T.StructField("high",       T.FloatType(),  True),
        T.StructField("low",        T.FloatType(),  True),
        T.StructField("close",      T.FloatType(),  True),
        T.StructField("volume",     T.FloatType(),  True)
    ])
    # fmt: on

    def __init__(
        self, kafka_brokers=KAFKA_BROKERS, topic=KAFKA_TOPIC, gcs_bucket=GCS_BUCKET
    ):
        self.kafka_brokers = kafka_brokers
        self.topic = topic
        self.gcs_bucket = gcs_bucket

        spark_builder = (
            SparkSession.builder.appName("NSE-Anomaly-Detector")
            .config(
                "spark.jars.packages",
                SPARK_KAFKA_PACKAGE,
            )
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        )

        self.spark = spark_builder.getOrCreate()
        self.spark.sparkContext.setLogLevel("ERROR")

        # Initialize GCS client
        if self.gcs_bucket:
            self.gcs_client = storage.Client()
        else:
            self.gcs_client = None

    def _filter_anomalous_trades(self, df: DataFrame) -> DataFrame:
        """Filter dataframe to only include anomalous trades"""
        return df.filter(F.col("is_anomaly") == True)

    def _select_anomaly_columns(
        self, df: DataFrame, include_ohlcv: bool = True
    ) -> DataFrame:
        """Select standard columns for anomaly output"""
        base_columns = [
            F.col("symbol"),  # Include symbol first
            F.col("timestamp"),
            F.col("window_start"),
            F.col("window_end"),
            F.col("batch_max_price"),
            F.col("batch_avg_price"),
            F.col("batch_avg_volume"),
            F.col("price_deviation_pct"),
            F.col("anomaly_type"),
        ]

        if include_ohlcv:
            ohlcv_columns = [
                F.col("open"),
                F.col("high"),
                F.col("low"),
                F.col("close"),
                F.col("volume"),
            ]
            return df.select(*(ohlcv_columns + base_columns))
        else:
            console_columns = [
                F.col("close").alias("current_price"),
                F.col("volume").alias("current_volume"),
            ]
            return df.select(*(console_columns + base_columns))

    def read_kafka_stream(self):
        """Read streaming data from Kafka"""
        kafka_df = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_brokers)
            .option("subscribe", self.topic)
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", 1000)
            .option("failOnDataLoss", "false")
            .load()
        )

        # Parse JSON data and extract symbol from key
        parsed_df = (
            kafka_df.select(
                F.col("key")
                .cast("string")
                .alias("symbol"),  # Extract symbol from Kafka key
                F.from_json(F.col("value").cast("string"), self.schema).alias("data"),
            )
            .select(
                F.col("symbol"),
                # Parse clean timestamp format from producer: 'yyyy-MM-dd HH:mm:ss'
                F.to_timestamp(F.col("data.timestamp"), "yyyy-MM-dd HH:mm:ss").alias(
                    "timestamp"
                ),
                F.col("data.open"),
                F.col("data.high"),
                F.col("data.low"),
                F.col("data.close"),
                F.col("data.volume"),
            )
            .filter(
                # Filter out any malformed records
                F.col("timestamp").isNotNull()
                & F.col("symbol").isNotNull()
                & F.col("close").isNotNull()
            )
        )

        return parsed_df

    def detect_batch_anomalies(self, df: DataFrame):
        """Detect anomalies using time-based windowing"""
        # Add watermark for late data (5 minutes)
        df_with_watermark = df.withWatermark("timestamp", "5 minutes")

        # Use time-based windowing (5 minute tumbling windows)
        windowed_df = df_with_watermark.groupBy(
            F.window(F.col("timestamp"), "5 minutes", "5 minutes"), F.col("symbol")
        ).agg(
            F.max("high").alias("batch_max_price"),
            F.avg("close").alias("batch_avg_price"),
            F.avg("volume").alias("batch_avg_volume"),
            F.stddev("volume").alias("batch_stddev_volume"),
            F.count("*").alias("batch_trade_count"),
            F.collect_list(
                F.struct(
                    F.col("timestamp"),
                    F.col("open"),
                    F.col("high"),
                    F.col("low"),
                    F.col("close"),
                    F.col("volume"),
                )
            ).alias("trades"),
        )

        # Explode the trades back to individual rows with computed statistics
        anomaly_df = (
            windowed_df.select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                F.col("symbol"),
                F.col("batch_max_price"),
                F.col("batch_avg_price"),
                F.col("batch_avg_volume"),
                F.col("batch_stddev_volume"),
                F.col("batch_trade_count"),
                F.explode("trades").alias("trade"),
            )
            .select(
                F.col("window_start"),
                F.col("window_end"),
                F.col("symbol"),
                F.col("batch_max_price"),
                F.col("batch_avg_price"),
                F.col("batch_avg_volume"),
                F.col("batch_stddev_volume"),
                F.col("batch_trade_count"),
                F.col("trade.timestamp").alias("timestamp"),
                F.col("trade.open").alias("open"),
                F.col("trade.high").alias("high"),
                F.col("trade.low").alias("low"),
                F.col("trade.close").alias("close"),
                F.col("trade.volume").alias("volume"),
            )
            .withColumn(
                "price_deviation_pct",
                F.when(
                    F.col("batch_avg_price").isNotNull()
                    & (F.col("batch_avg_price") > 0),
                    F.abs(
                        (F.col("close") - F.col("batch_avg_price"))
                        / F.col("batch_avg_price")
                    )
                    * 100,
                ).otherwise(F.lit(0.0)),
            )
            .withColumn(
                "volume_threshold",
                F.when(
                    F.col("batch_avg_volume").isNotNull(),
                    F.col("batch_avg_volume") * VOLUME_SPIKE_THRESHOLD,
                ).otherwise(F.lit(0)),
            )
            .withColumn(
                "is_price_anomaly",
                F.when(
                    F.col("price_deviation_pct") > PRICE_DEVIATION_THRESHOLD,
                    F.lit(True),
                ).otherwise(F.lit(False)),
            )
            .withColumn(
                "is_volume_anomaly",
                F.when(
                    F.col("volume") > F.col("volume_threshold"), F.lit(True)
                ).otherwise(F.lit(False)),
            )
            .withColumn(
                "anomaly_type",
                F.when(
                    F.col("is_price_anomaly") & F.col("is_volume_anomaly"),
                    F.lit("A1_A2_BOTH"),
                )
                .when(F.col("is_price_anomaly"), F.lit("A1_PRICE_DEVIATION"))
                .when(F.col("is_volume_anomaly"), F.lit("A2_VOLUME_SPIKE"))
                .otherwise(F.lit("NORMAL")),
            )
            .withColumn(
                "is_anomaly", F.col("is_price_anomaly") | F.col("is_volume_anomaly")
            )
        )

        return anomaly_df

    def write_anomalies_to_console(self, anomaly_df: DataFrame):
        """Write detected anomalies to console for monitoring"""
        # Filter and select columns for console output
        anomalous_trades = self._filter_anomalous_trades(anomaly_df)
        console_output = self._select_anomaly_columns(
            anomalous_trades, include_ohlcv=False
        )

        query = (
            console_output.writeStream.outputMode("append")
            .format("console")
            .option("truncate", False)
            .option("numRows", 20)
            .trigger(processingTime=PROCESSING_TIME_TRIGGER)
            .start()
        )

        return query

    def write_anomalies_to_gcs(
        self,
        anomaly_df: DataFrame,
        bucket_name: str,
        output_prefix: str = "nse-anomalies",
    ):
        """Write all anomalies to Google Cloud Storage using direct API calls"""

        if not bucket_name:
            raise ValueError("GCS bucket name must be provided")

        if not self.gcs_client:
            raise ValueError("GCS client not initialized")

        # Filter and select columns for GCS output
        anomalous_trades = self._filter_anomalous_trades(anomaly_df)
        gcs_output = self._select_anomaly_columns(anomalous_trades, include_ohlcv=True)

        def upload_batch_to_gcs(batch_df, batch_id):
            """Upload each batch directly to GCS using the API"""
            if batch_df.count() > 0:
                # Get unique symbols in this batch
                symbols = [
                    row.symbol for row in batch_df.select("symbol").distinct().collect()
                ]

                for symbol in symbols:
                    symbol_df = batch_df.filter(F.col("symbol") == symbol)
                    if symbol_df.count() > 0:
                        # Create temporary local file
                        timestamp_str = datetime.now().strftime("%Y%m%d_%H%M%S")
                        filename = (
                            f"{output_prefix}_{symbol}_{timestamp_str}_{batch_id}.csv"
                        )

                        with tempfile.NamedTemporaryFile(
                            mode="w", suffix=".csv", delete=False
                        ) as tmp_file:
                            # Convert to pandas and write to temporary CSV
                            pandas_df = symbol_df.toPandas()
                            pandas_df.to_csv(tmp_file.name, index=False)

                            # Upload to GCS
                            try:
                                if not self.gcs_client:
                                    print("GCS client not available, skipping upload")
                                    return

                                # Parse bucket name and path
                                if "/" in bucket_name:
                                    bucket_only = bucket_name.split("/")[0]
                                    bucket_path = "/".join(bucket_name.split("/")[1:])
                                    blob_path = f"{bucket_path}/{filename}"
                                else:
                                    bucket_only = bucket_name
                                    blob_path = filename

                                bucket = self.gcs_client.bucket(bucket_only)
                                blob = bucket.blob(blob_path)

                                blob.upload_from_filename(tmp_file.name)
                                print(
                                    f"Uploaded {filename} to GCS: gs://{bucket_only}/{blob_path}"
                                )

                            except Exception as e:
                                print(f"Error uploading {filename} to GCS: {e}")
                            finally:
                                # Clean up temporary file
                                os.unlink(tmp_file.name)

        query = (
            gcs_output.writeStream.outputMode("append")
            .foreachBatch(upload_batch_to_gcs)
            .trigger(processingTime=PROCESSING_TIME_TRIGGER)
            .start()
        )

        return query

    def run(self):
        """Main method to run the anomaly detection pipeline"""

        print("Starting NSE Stock Anomaly Detection...")
        print(f"Kafka brokers: {self.kafka_brokers}")
        print(f"Topic: {self.topic}")
        print(f"Output: GCS bucket gs://{self.gcs_bucket}/nse-anomalies")

        # Read stream from Kafka
        kafka_stream = self.read_kafka_stream()

        # Detect anomalies
        anomaly_stream = self.detect_batch_anomalies(kafka_stream)

        # Start console output for monitoring
        console_query = self.write_anomalies_to_console(anomaly_stream)

        # Start GCS upload (no checkpointing, direct API upload)
        storage_query = self.write_anomalies_to_gcs(anomaly_stream, self.gcs_bucket)

        print("Anomaly detection pipeline started!")
        print("Monitoring console for anomalies...")
        print("Direct upload to GCS using Cloud Storage API")

        # Keep the application running
        try:
            console_query.awaitTermination()
        except KeyboardInterrupt:
            print("Stopping anomaly detection...")
            console_query.stop()
            storage_query.stop()
            print("Anomaly detection stopped.")


if __name__ == "__main__":
    consumer = NSEAnomalyDetector()
    consumer.run()
