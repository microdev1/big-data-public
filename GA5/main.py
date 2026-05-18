import socket

from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, to_date

# Initialize Spark session
spark = SparkSession.builder.appName("SCDType2").getOrCreate()

DATE_FORMAT = "dd-mm-yyyy"
DATE_MAX = "12-12-9999"

BUCKET = "bucket-ibd"
PREFIX = (
    f"gs://{BUCKET}/" if socket.gethostname().startswith("cluster-") else ""
) + "GA5/"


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
    Transform the data using the pipeline approach.
    """
    # Step 1: Flag records that need updates
    flag_updates = SQLTransformer().setStatement(
        """
        SELECT
            *,
            CASE
                WHEN dob_updated IS NULL THEN false
                WHEN dob != dob_updated THEN true
                ELSE false
            END as needs_update
        FROM __THIS__
        """
    )

    # Step 2: Update validity_end for existing records
    update_validity = SQLTransformer().setStatement(
        """
        SELECT
            key,
            name,
            dob,
            validity_start,
            CASE
                WHEN needs_update THEN current_date()
                ELSE validity_end
            END as validity_end,
            dob_updated,
            needs_update
        FROM __THIS__
        """
    )

    # Step 3: Create final result with new active records
    key = df.tail(1)[0]["key"] + 1
    create_final = SQLTransformer().setStatement(
        f"""
        SELECT key, name, dob, validity_start, validity_end FROM __THIS__
        UNION
        SELECT
            monotonically_increasing_id() + {key} as key,
            name,
            dob_updated as dob,
            current_date() as validity_start,
            to_date('{DATE_MAX}', '{DATE_FORMAT}') as validity_end
        FROM __THIS__
        WHERE needs_update
        ORDER BY key
        """
    )

    # Create and return the pipeline
    pipeline = Pipeline(stages=[flag_updates, update_validity, create_final])

    # Fit and transform the data
    return pipeline.fit(df).transform(df)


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
