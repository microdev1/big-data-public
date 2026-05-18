"""
NSE Stock Data Kafka Producer
Fetches CSV files from GitHub repository and streams with rate limiting
"""

import os
import re
import time
import requests

from typing import List, Dict
from pyspark.sql import SparkSession, DataFrame, functions as F, types as T
from config import (
    KAFKA_BROKERS,
    KAFKA_TOPIC,
    SPARK_KAFKA_PACKAGE,
    GITHUB_REPO,
    GITHUB_FOLDER,
    MIN_DELAY_BETWEEN_FILES,
)

# Hour batching configuration
MIN_DELAY_BETWEEN_HOUR_BATCHES = 60  # seconds between hour batches within same symbol


class NSEKafkaProducer:
    # fmt: off
    schema = T.StructType([
        T.StructField("timestamp",  T.StringType(), True),
        T.StructField("open",       T.FloatType(),  True),
        T.StructField("high",       T.FloatType(),  True),
        T.StructField("low",        T.FloatType(),  True),
        T.StructField("close",      T.FloatType(),  True),
        T.StructField("volume",     T.FloatType(),True)
    ])
    # fmt: on

    def __init__(
        self,
        kafka_brokers=KAFKA_BROKERS,
        topic=KAFKA_TOPIC,
        github_repo=GITHUB_REPO,
        github_folder=GITHUB_FOLDER,
        github_token=None,
    ):
        self.kafka_brokers = kafka_brokers
        self.topic = topic
        self.github_repo = github_repo
        self.github_folder = github_folder
        self.github_token = github_token
        self.session = requests.Session()

        # Set up GitHub API headers
        if self.github_token:
            self.session.headers.update(
                {
                    "Authorization": f"token {self.github_token}",
                    "Accept": "application/vnd.github.v3+json",
                }
            )

        self.spark = (
            SparkSession.builder.appName("NSE-Kafka-Producer")
            .config(
                "spark.jars.packages",
                SPARK_KAFKA_PACKAGE,
            )
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "false")
            .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .getOrCreate()
        )

        self.spark.sparkContext.setLogLevel("WARN")

    def get_github_csv_files(self) -> List[Dict]:
        """
        Fetch list of CSV files from GitHub repository folder using REST API
        Returns list of file info dictionaries
        """
        if not self.github_repo or not self.github_folder:
            raise ValueError("GitHub repo and folder must be specified")

        api_url = f"https://api.github.com/repos/{self.github_repo}/contents/{self.github_folder}"

        print(f"Fetching file list from: {api_url}")

        try:
            response = self.session.get(api_url)
            response.raise_for_status()

            files = response.json()

            # Filter for NSE CSV files
            nse_files = [
                file_info
                for file_info in files
                if file_info["name"].endswith("__EQ__NSE__NSE__MINUTE.csv")
                and file_info["type"] == "file"
            ]

            return nse_files

        except requests.RequestException as e:
            print(f"Error fetching file list from GitHub: {e}")
            raise

    def download_csv_file(self, file_info: Dict) -> str:
        """
        Download CSV file from GitHub using raw URL and save to disk
        Returns local file path
        """
        raw_url = file_info["download_url"]
        filename = file_info["name"]

        # Create local file path
        local_file_path = os.path.join("/tmp", filename)

        print(f"Downloading: {filename} to {local_file_path}")

        try:
            response = self.session.get(raw_url)
            response.raise_for_status()

            # Save to disk
            with open(local_file_path, "w", encoding="utf-8") as f:
                f.write(response.text)

            return local_file_path

        except requests.RequestException as e:
            print(f"Error downloading {filename}: {e}")
            raise
        except IOError as e:
            print(f"Error saving {filename} to disk: {e}")
            raise

    def extract_symbol_from_filename(self, filename: str):
        """Extract symbol from NSE filename format: SYMBOL__EQ__NSE__NSE__MINUTE.csv"""
        match = re.search(r"([A-Z0-9]+)__EQ__NSE__NSE__MINUTE\.csv", filename)
        return match.group(1) if match else None

    def read_csv_file(self, file_path: str, symbol: str) -> DataFrame:
        """
        Read CSV file from disk using spark.read.csv and add symbol
        """
        print(f"Reading CSV file: {file_path}")

        # Read CSV file using Spark
        df = (
            self.spark.read.option("header", "true")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .schema(self.schema)
            .csv(file_path)
        )

        # Add symbol column
        df = df.withColumn("symbol", F.lit(symbol))

        return df

    def parse_timestamp(self, df: DataFrame):
        """Parse NSE timestamp format: '2017-01-02 09:15:00+05:30'"""
        return (
            df.withColumn(
                "parsed_timestamp",
                F.to_timestamp(
                    F.regexp_replace(F.col("timestamp"), r"\+05:30", ""),
                    "yyyy-MM-dd HH:mm:ss",
                ),
            )
            .withColumn(
                "date_key", F.date_format(F.col("parsed_timestamp"), "yyyy-MM-dd")
            )
            .withColumn("hour_key", F.hour(F.col("parsed_timestamp")))
        )

    def create_kafka_message(self, df):
        """Transform NSE data into Kafka message format"""
        kafka_df = df.select(
            F.col("symbol").alias("key"),  # Partition by symbol
            F.to_json(
                F.struct(
                    F.date_format(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss").alias(
                        "timestamp"
                    ),
                    F.col("open"),
                    F.col("high"),
                    F.col("low"),
                    F.col("close"),
                    F.col("volume"),
                )
            ).alias("value"),
        )

        return kafka_df

    def split_data_by_hour(self, df: DataFrame) -> List[DataFrame]:
        """
        Split DataFrame into hour-based batches
        Returns list of DataFrames, one for each hour
        """
        # Get unique hours from the data
        hours_df = (
            df.select(F.hour(F.col("timestamp")).alias("hour"))
            .distinct()
            .orderBy("hour")
        )
        hours_list = [row["hour"] for row in hours_df.collect()]

        print(f"Found data for hours: {hours_list}")

        # Create a DataFrame for each hour
        hour_batches = []
        for hour in hours_list:
            hour_df = df.filter(F.hour(F.col("timestamp")) == hour)
            hour_batches.append(hour_df)

        return hour_batches

    def run(
        self,
        min_delay_seconds=MIN_DELAY_BETWEEN_FILES,
        hour_batch_delay=MIN_DELAY_BETWEEN_HOUR_BATCHES,
    ):
        """
        Stream NSE files from GitHub repository one by one with rate limiting
        Fetches files using GitHub REST API and streams with hour-based batching
        """
        if not self.github_repo or not self.github_folder:
            raise ValueError("GitHub repo and folder must be configured")

        print(f"Starting NSE data streaming with hour-based batching...")
        print(f"Repository: {self.github_repo}")
        print(f"Folder: {self.github_folder}")
        print(f"Minimum delay between files: {min_delay_seconds} seconds")
        print(f"Minimum delay between hour batches: {hour_batch_delay} seconds")

        # Get list of CSV files from GitHub
        csv_files = self.get_github_csv_files()

        if not csv_files:
            print("No NSE CSV files found in the repository")
            return

        print(f"Found {len(csv_files)} files to process")

        for i, file_info in enumerate(csv_files):
            start_time = time.time()
            filename = file_info["name"]

            print(f"\nProcessing file {i+1}/{len(csv_files)}: {filename}")

            try:
                # Extract symbol from filename
                symbol = self.extract_symbol_from_filename(filename)
                if not symbol:
                    print(f"Could not extract symbol from filename: {filename}")
                    continue

                print(f"Symbol: {symbol}")

                # Download CSV file to disk
                local_file_path = self.download_csv_file(file_info)

                # Read CSV file using spark.read.csv
                df = self.read_csv_file(local_file_path, symbol)

                # Parse timestamp and clean data
                df_parsed = self.parse_timestamp(df)

                # Basic cleaning for single file
                df_clean = (
                    df_parsed.filter(
                        F.col("parsed_timestamp").isNotNull()
                        & F.col("close").isNotNull()
                        & (F.col("open") > 0)
                        & (F.col("high") > 0)
                        & (F.col("low") > 0)
                        & (F.col("close") > 0)
                        & (F.col("volume") >= 0)
                    )
                    .select(
                        F.col("parsed_timestamp").alias("timestamp"),
                        F.col("symbol"),
                        F.col("open"),
                        F.col("high"),
                        F.col("low"),
                        F.col("close"),
                        F.col("volume"),
                    )
                    .orderBy("timestamp")
                )

                df_clean.show(5, truncate=False)

                record_count = df_clean.count()

                if record_count == 0:
                    print(f"No valid records found in {filename}")
                    continue

                # Split data by hour for batching
                hour_batches = self.split_data_by_hour(df_clean)

                print(f"Split {symbol} data into {len(hour_batches)} hour batches")

                total_records_streamed = 0

                # Process each hour batch separately
                for batch_idx, hour_batch in enumerate(hour_batches):
                    batch_start_time = time.time()

                    # Get the hour for this batch
                    hour_sample = hour_batch.select(
                        F.hour(F.col("timestamp")).alias("hour")
                    ).first()
                    hour = hour_sample["hour"] if hour_sample else "unknown"

                    batch_record_count = hour_batch.count()

                    if batch_record_count == 0:
                        print(f"  Hour {hour}: No records to stream")
                        continue

                    print(
                        f"  Processing hour {hour} batch {batch_idx + 1}/{len(hour_batches)}: {batch_record_count} records"
                    )

                    # Transform for Kafka
                    kafka_df = self.create_kafka_message(hour_batch)

                    # Stream to Kafka
                    kafka_df.write.format("kafka").option(
                        "kafka.bootstrap.servers", self.kafka_brokers
                    ).option("topic", self.topic).mode("append").save()

                    total_records_streamed += batch_record_count
                    print(
                        f"  Successfully streamed hour {hour} batch: {batch_record_count} records"
                    )

                    # Add delay between hour batches (except for the last batch)
                    if batch_idx < len(hour_batches) - 1:
                        batch_processing_time = time.time() - batch_start_time
                        remaining_batch_delay = max(
                            0, hour_batch_delay - batch_processing_time
                        )
                        if remaining_batch_delay > 0:
                            print(
                                f"  Waiting {remaining_batch_delay:.1f} seconds before next hour batch..."
                            )
                            time.sleep(remaining_batch_delay)

                print(
                    f"Successfully streamed all hour batches for {symbol}: {total_records_streamed} total records"
                )

            except Exception as e:
                print(f"Error processing {filename}: {e}")
                continue

            # Calculate processing time and implement rate limiting
            processing_time = time.time() - start_time

            # Ensure minimum delay between files
            if i < len(csv_files) - 1:  # Don't wait after the last file
                remaining_delay = max(0, min_delay_seconds - processing_time)
                if remaining_delay > 0:
                    print(f"Waiting {remaining_delay:.1f} seconds before next file...")
                    time.sleep(remaining_delay)
                else:
                    print(
                        f"Processing took {processing_time:.1f}s (no additional delay needed)"
                    )

        print(f"\nCompleted processing all {len(csv_files)} files")


if __name__ == "__main__":
    producer = NSEKafkaProducer()
    producer.run()
