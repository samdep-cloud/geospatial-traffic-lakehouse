from pyspark.sql.types import(
    StructType,
    StructField,
    StringType,
    ArrayType,
    DoubleType
)

BRONZE_SCHEMA = StructType([
    StructField(":created_at", StringType(), True),
    StructField(":updated_at", StringType(), True),
    StructField("alignment", StringType(), True),
    StructField("beat_of_occurrence", StringType(), True),
    StructField("crash_date", StringType(), True),
    StructField("crash_date_est_i", StringType(), True),
    StructField("crash_day_of_week", StringType(), True),
    StructField("crash_hour", StringType(), True),
    StructField("crash_month", StringType(), True),
    StructField("crash_record_id", StringType(), True),
    StructField("crash_type", StringType(), True),
    StructField("damage", StringType(), True),
    StructField("date_police_notified", StringType(), True),
    StructField("device_condition", StringType(), True),
    StructField("dooring_i", StringType(), True),
    StructField("first_crash_type", StringType(), True),
    StructField("hit_and_run_i", StringType(), True),
    StructField("idot_control_no", StringType(), True),
    StructField("injuries_fatal", StringType(), True),
    StructField("injuries_incapacitating", StringType(), True),
    StructField("injuries_no_indication", StringType(), True),
    StructField("injuries_non_incapacitating", StringType(), True),
    StructField("injuries_reported_not_evident", StringType(), True),
    StructField("injuries_total", StringType(), True),
    StructField("injuries_unknown", StringType(), True),
    StructField("intersection_related_i", StringType(), True),
    StructField("lane_cnt", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("lighting_condition", StringType(), True),
    StructField(
        "location",
        StructType([
            StructField("coordinates", ArrayType(DoubleType()), True),
            StructField("type", StringType(), True),
        ]),
        True,
    ),
    StructField("longitude", StringType(), True),
    StructField("most_severe_injury", StringType(), True),
    StructField("num_units", StringType(), True),
    StructField("photos_taken_i", StringType(), True),
    StructField("posted_speed_limit", StringType(), True),
    StructField("prim_contributory_cause", StringType(), True),
    StructField("private_property_i", StringType(), True),
    StructField("report_type", StringType(), True),
    StructField("road_defect", StringType(), True),
    StructField("roadway_surface_cond", StringType(), True),
    StructField("sec_contributory_cause", StringType(), True),
    StructField("statements_taken_i", StringType(), True),
    StructField("street_direction", StringType(), True),
    StructField("street_name", StringType(), True),
    StructField("street_no", StringType(), True),
    StructField("traffic_control_device", StringType(), True),
    StructField("trafficway_type", StringType(), True),
    StructField("weather_condition", StringType(), True),
    StructField("work_zone_i", StringType(), True),
    StructField("work_zone_type", StringType(), True),
    StructField("workers_present_i", StringType(), True)
   
])

# Check for duplicate column names
# assert len(BRONZE_SCHEMA.names) == len(set(BRONZE_SCHEMA.names))

# Check schema equivalence
# assert inferred_df.schema == bronze_df.schema

# Check record count
# assert bronze_df.count() == 10000