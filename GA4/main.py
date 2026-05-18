import socket

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    lit,
    when,
    to_date,
    current_date,
    monotonically_increasing_id,
)

# Initialize Spark session
spark = SparkSession.builder.appName("SCDType2").getOrCreate()

DATE_FORMAT = "dd-mm-yyyy"
DATE_TODAY = current_date()
DATE_MAX = to_date(lit("12-12-9999"), DATE_FORMAT)

BUCKET = "bucket-ibd"
PREFIX = (
    f"gs://{BUCKET}/" if socket.gethostname().startswith("cluster-") else ""
) + "GA4/"


def transform_to_date(df: DataFrame, cols: list[str], date_format=DATE_FORMAT):
    """
    Transform specified columns in a DataFrame to date format.
    """
    for col_name in cols:
        df = df.withColumn(col_name, to_date(col(col_name), date_format))
    return df


def extract():
    """
    Extract data from source files.
    """
    # Read
    df_master = spark.read.csv(PREFIX + "master.csv", header=True, inferSchema=True)
    df_update = spark.read.csv(PREFIX + "update.csv", header=True, inferSchema=True)

    # Preprocess
    df_master = transform_to_date(df_master, ["dob", "validity_start", "validity_end"])
    df_update = transform_to_date(df_update, ["dob_updated"])

    # Join master and update
    df_joined = df_master.join(df_update, "name", "left")

    return df_joined


def transform(df: DataFrame):
    """
    Transform the data through several processing steps.
    """
    # 1. Create conditions to identify records that need updates
    df_with_flags = df.withColumn(
        "needs_update",
        when(col("dob_updated").isNull(), False).otherwise(
            col("dob") != col("dob_updated")
        ),
    )

    # 2. Update validity_end for existing records that need to be expired
    df_with_updated_validity = df_with_flags.withColumn(
        "validity_end",
        when(col("needs_update"), DATE_TODAY).otherwise(col("validity_end")),
    )

    # 3. Create a DataFrame with new records (that will be inserted)
    key = df.tail(1)[0]["key"] + 1
    df_new_records = df_with_flags.filter(col("needs_update")).select(
        (monotonically_increasing_id() + key).alias("key"),
        "name",
        col("dob_updated").alias("dob"),
        DATE_TODAY.alias("validity_start"),
        DATE_MAX.alias("validity_end"),
    )

    # 4. Create final result by combining the updated records with new active records
    df_final = df_with_updated_validity.select(
        "key", "name", "dob", "validity_start", "validity_end"
    ).union(df_new_records)

    return df_final


def load(df: DataFrame):
    """
    Load the transformed DataFrame into the target system.
    This function shows the DataFrame and saves it as a CSV file.
    """
    # Display the DataFrame
    df.show()

    # Save the DataFrame as a CSV file
    path = PREFIX + "output"
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)


def run_pipeline():
    """
    Execute the full ETL pipeline.
    """
    try:
        # Run
        load(transform(extract()))

    finally:
        # Cleanup
        spark.stop()


if __name__ == "__main__":
    run_pipeline()
