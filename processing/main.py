from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.bronze import (
    read_raw_crashes,
    add_ingestion_metadata,
    write_bronze
)

from processing.silver import (
    transform_silver,
    write_silver
)

from processing.gold import (
    aggregate_daily_crashes,
    aggregate_h3_crashes,
    write_gold
)

def run_pipeline(
        spark: SparkSession,
        source_path: str,
        run_id: str,
        ingestion_date: str,
        catalog: str,
        schema: str,
        resolution: int = 9
) -> None:

    namespace = f"{catalog}.{schema}"

    bronze_table = f"{namespace}.bronze_crashes"
    silver_table = f"{namespace}.silver_crashes"
    daily_table = f"{namespace}.gold_daily_crash_summary"
    h3_table = f"{namespace}.gold_h3_crash_summary"

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")


    # bronze
    raw_df = read_raw_crashes(spark, source_path)

    bronze_df = add_ingestion_metadata(
        raw_df, run_id, ingestion_date
    )

    write_bronze(bronze_df, bronze_table, run_id)

    # reads the committed Bronze records for the specified ingestion run
    persisted_bronze_df = (
        spark.table(bronze_table)
        .filter(F.col("_run_id") == run_id)
    )

    # silver
    silver_df = transform_silver(persisted_bronze_df, resolution=resolution)

    write_silver(silver_df, silver_table)

    full_silver_df = spark.table(silver_table)

    # gold 
    gold_daily_crashes = aggregate_daily_crashes(full_silver_df)
    write_gold(gold_daily_crashes, daily_table)

    gold_h3_crashes = aggregate_h3_crashes(full_silver_df)
    write_gold(gold_h3_crashes, h3_table)