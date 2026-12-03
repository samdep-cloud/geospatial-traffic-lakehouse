from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StringType
import h3 


def standardize_columns(df: DataFrame) -> DataFrame:

    return (
        df
        .withColumnRenamed(":created_at", "source_created_at")
        .withColumnRenamed(":updated_at", "source_updated_at")
    )


def cast_data_types(
        df: DataFrame
) -> DataFrame:

    df = (

        df
        .withColumn(
            "source_created_at",
            F.to_timestamp("source_created_at")
        )
        .withColumn(
            "source_updated_at",
            F.to_timestamp("source_updated_at")
        )
        .withColumn(
            "crash_date",
            F.to_timestamp_ntz("crash_date")
        )
        .withColumn(
            "date_police_notified",
            F.to_timestamp_ntz("date_police_notified")
        )
        .withColumn(
            "latitude",
            F.col("latitude").try_cast("double")
        )
        .withColumn(
            "longitude",
            F.col("longitude").try_cast("double")
        )

    )

    integer_columns = [
        "crash_day_of_week",
        "crash_hour",
        "crash_month",
        "injuries_fatal",
        "injuries_incapacitating",
        "injuries_no_indication",
        "injuries_non_incapacitating",
        "injuries_reported_not_evident",
        "injuries_total",
        "injuries_unknown",
        "lane_cnt",
        "num_units",
        "posted_speed_limit",
    ]

    for column in integer_columns:

        numeric_value = F.col(column).try_cast("double")

        df = df.withColumn(
            column,
            F.when(
                numeric_value == F.floor(numeric_value),
                numeric_value.try_cast("int")
            ).otherwise(F.lit(None).cast("int"))
        )

    return df


def validate_required_fields(df: DataFrame) -> DataFrame:
    
    df = (
        df
        .filter(
            (F.col("crash_record_id").isNotNull()) &
            (F.trim(F.col("crash_record_id")) != "") &
            (F.col("crash_date").isNotNull())

        )
    )

    return df


def validate_coordinates(df: DataFrame) -> DataFrame:

    lat = F.col("latitude")
    lon = F.col("longitude")

    missing = (
        lat.isNull() |
        lon.isNull()
    )

    invalid = (
        (~lat.between(-90, 90)) |
        (~lon.between(-180, 180)) |
        ((lat == 0) & (lon == 0))
    )

    return df.withColumn(
        "coordinate_status",
        F.when(missing, "missing")
        .when(invalid, "invalid")
        .otherwise("valid")
    )

def deduplicate_crashes(df: DataFrame) -> DataFrame:

    window_spec = (
        Window
        .partitionBy("crash_record_id")
        .orderBy(
            F.col("source_updated_at").desc_nulls_last(),
            F.col("_ingestion_date").desc_nulls_last(),
            F.col("_record_hash").desc()
        )
    )

    return (
        df
        .withColumn("_row_num", F.row_number().over(window_spec))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def add_record_hash(df: DataFrame) -> DataFrame:

    source_columns = sorted(
        col for col in df.columns
        if not col.startswith("_")
    )

    return df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(F.struct(*source_columns)),
            256
        )
    )

# h3 udf 

def coordinates_to_h3(
        lat: float | None,
        lon: float | None,
        status: str,
        resolution: int
) -> str | None:

    if status != "valid" or lat is None or lon is None:
        return None

    return h3.latlng_to_cell(lat, lon, resolution)


def add_h3_index(
        df: DataFrame,
        resolution: int = 9
) -> DataFrame:

    h3_udf = F.udf(coordinates_to_h3, StringType())

    return df.withColumn(
        "h3_index",
        h3_udf(
            F.col("latitude"),
            F.col("longitude"),
            F.col("coordinate_status"),
            F.lit(resolution)
        )
    )


def transform_silver(
        df: DataFrame,
        resolution: int = 9
) -> DataFrame:

    df = standardize_columns(df)
    df = cast_data_types(df)
    df = validate_required_fields(df)
    df = validate_coordinates(df)
    df = add_record_hash(df)
    df = deduplicate_crashes(df)
    df = add_h3_index(df)

    return df


def write_silver(
        df: DataFrame,
        table_name: str
) -> None:

    from delta.tables import DeltaTable

    spark = df.sparkSession

    if not spark.catalog.tableExists(table_name):
        (
            df.write
            .format("delta")
            .mode("errorifexists")
            .saveAsTable(table_name)
        )

        return

    target = DeltaTable.forName(spark, table_name)

    (
    target.alias("t")
    .merge(
        df.alias("s"),
        "t.crash_record_id = s.crash_record_id"
    )
    .whenMatchedUpdateAll(
        condition="""
            s.source_updated_at > t.source_updated_at

            OR (
                t.source_updated_at IS NULL
                AND s.source_updated_at IS NOT NULL
            )

            OR (
                s.source_updated_at <=> t.source_updated_at
                AND (
                    s._ingestion_date > t._ingestion_date

                    OR (
                        s._ingestion_date <=> t._ingestion_date
                        AND s._record_hash > t._record_hash
                    )
                )
            )
        """
    )
    .whenNotMatchedInsertAll()
    .execute()
)
