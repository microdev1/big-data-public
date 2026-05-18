import socket

from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType


# Function to check if running on Dataproc
def is_dataproc():
    return socket.gethostname().startswith("cluster-")


# Define time block mapping function
def time_to_block(time: datetime):
    hour = time.hour
    if 0 <= hour < 6:
        return "00-06"
    elif 6 <= hour < 12:
        return "06-12"
    elif 12 <= hour < 18:
        return "12-18"
    else:
        return "18-24"


# Register UDF
time_block_udf = F.udf(time_to_block, StringType())

# Initialize Spark
spark = SparkSession.builder.appName("ClickAnalysis").getOrCreate()

# Determine input path based on environment
input_path = (
    "gs://bucket-ibd/" if is_dataproc() else ""
) + "click-analysis.csv"

# Read input data
df = spark.read.csv(input_path, header=True, inferSchema=True)

# Process data
result = (
    df
    # Add block column using hashing function
    .withColumn("block", time_block_udf(F.col("time")))
    # Hash-based aggregation per partition
    .groupBy("block").agg(F.count("*").alias("total_clicks"))
    # Sort by time block
    .orderBy("block")
)

result.show()

spark.stop()
