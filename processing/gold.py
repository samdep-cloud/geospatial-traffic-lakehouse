from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def aggregate_daily_crashes(df: DataFrame) -> DataFrame:

    df = df.withColumn(
        "crash_date_day",
        F.to_date("crash_date")
    )

    return (
        df
        .groupBy("crash_date_day")
        .agg(
            F.count("*").alias("total_crashes"),
            F.sum("injuries_total").alias("total_injuries"),
            F.sum("injuries_fatal").alias("total_fatalities"),
            F.sum(
                F.when(F.col("coordinate_status") == "valid", 1)
                .otherwise(0)
            ).alias("crashes_with_valid_coordinates")
        )
    )


def aggregate_h3_crashes(df: DataFrame) -> DataFrame:

    df = df.withColumn(
        "crash_date_day",
        F.to_date("crash_date")
    )

    df = df.filter(F.col("h3_index").isNotNull())

    return (
        df
        .groupBy("crash_date_day", "h3_index")
        .agg(
            F.count("*").alias("total_crashes"),
            F.sum("injuries_total").alias("total_injuries"),
            F.sum("injuries_fatal").alias("total_fatalities")

        )
    )


def write_gold(
    df: DataFrame,
    table_name: str
) -> None:

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(table_name)
    )