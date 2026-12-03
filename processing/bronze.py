from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from processing.schemas import BRONZE_SCHEMA


def read_raw_crashes(
    spark: SparkSession,
    source_path: str
) -> DataFrame:

    return (
        spark.read
        .schema(BRONZE_SCHEMA)
        .json(source_path)
    )


def add_ingestion_metadata(
    df: DataFrame,
    run_id: str,
    ingestion_date: str
) -> DataFrame:

    return (
        df
        .withColumn("_run_id", F.lit(run_id))
        .withColumn("_ingestion_date", F.lit(ingestion_date).cast("date"))
        .withColumn("_processed_at", F.current_timestamp())
    )

def write_bronze(
    df: DataFrame,
    table_name: str,
    run_id: str
) -> None:

    spark = df.sparkSession

    if spark.catalog.tableExists(table_name):

        existing_run = (
            spark.table(table_name)
            .filter(F.col("_run_id") == run_id)
            .limit(1)
            .count()
        )

        if existing_run > 0:
            print(f"Run {run_id} already exists in Bronze. Skipping append.")
            return

    (
        df.write
        .format("delta")
        .mode("append")
        .saveAsTable(table_name)
    )