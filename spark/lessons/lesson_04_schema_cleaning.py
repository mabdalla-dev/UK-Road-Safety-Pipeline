from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    sum as spark_sum,
    try_to_date,
    try_to_time,
    lit,
)

from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType

collision_schema = (
    StructType()
    # Identifiers
    .add("collision_index", StringType(), True)
    .add("collision_year", IntegerType(), True)
    .add("collision_ref_no", StringType(), True)
    # Geographic information
    .add("location_easting_osgr", IntegerType(), True)
    .add("location_northing_osgr", IntegerType(), True)
    .add("longitude", DoubleType(), True)
    .add("latitude", DoubleType(), True)
    # Collision information
    .add("police_force", IntegerType(), True)
    .add("collision_severity", IntegerType(), True)
    .add("number_of_vehicles", IntegerType(), True)
    .add("number_of_casualties", IntegerType(), True)
    # Date and time
    .add("date", StringType(), True)
    .add("day_of_week", IntegerType(), True)
    .add("time", StringType(), True)
    # Local authority
    .add("local_authority_district", IntegerType(), True)
    .add("local_authority_ons_district", StringType(), True)
    .add("local_authority_highway", StringType(), True)
    .add("local_authority_highway_current", StringType(), True)
    # Road information
    .add("first_road_class", IntegerType(), True)
    .add("first_road_number", IntegerType(), True)
    .add("road_type", IntegerType(), True)
    .add("speed_limit", IntegerType(), True)
    # Junction information
    .add("junction_detail_historic", IntegerType(), True)
    .add("junction_detail", IntegerType(), True)
    .add("junction_control", IntegerType(), True)
    .add("second_road_class", IntegerType(), True)
    .add("second_road_number", IntegerType(), True)
    # Pedestrian crossing information
    .add("pedestrian_crossing_human_control_historic", IntegerType(), True)
    .add("pedestrian_crossing_physical_facilities_historic", IntegerType(), True)
    .add("pedestrian_crossing", IntegerType(), True)
    # Environmental conditions
    .add("light_conditions", IntegerType(), True)
    .add("weather_conditions", IntegerType(), True)
    .add("road_surface_conditions", IntegerType(), True)
    .add("special_conditions_at_site", IntegerType(), True)
    .add("carriageway_hazards_historic", IntegerType(), True)
    .add("carriageway_hazards", IntegerType(), True)
    # Additional information
    .add("urban_or_rural_area", IntegerType(), True)
    .add("did_police_officer_attend_scene_of_accident", IntegerType(), True)
    .add("trunk_road_flag", IntegerType(), True)
    .add("lsoa_of_accident_location", StringType(), True)
    .add("enhanced_severity_collision", IntegerType(), True)
    .add("collision_injury_based", IntegerType(), True)
    .add("collision_adjusted_severity_serious", DoubleType(), True)
    .add("collision_adjusted_severity_slight", DoubleType(), True)
)


PROJECT_ROOT = Path(__file__).resolve().parents[2]

COLLISIONS_PATH = (
    PROJECT_ROOT / "data" / "raw" / "dft-road-casualty-statistics-collision-2025.csv"
)


spark = (
    SparkSession.builder.appName("UK-Road-Safety-Explicit-Schema")
    .master("local[*]")
    .config("spark.sql.timeType.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    collisions_df = (
        spark.read.option("header", "true")
        .option("enforceSchema", "false")
        .schema(collision_schema)
        .csv(str(COLLISIONS_PATH))
    )

    cleaned_df = collisions_df.withColumn(
        "collision_date", try_to_date(col("date"), "dd/MM/yyyy")
    ).withColumn("collision_time", try_to_time(col("time"), lit("HH:mm")))

    print("\nCollision dataset schema:")
    collisions_df.printSchema()

    print("\nRecord count:")
    print(collisions_df.count())

    print("\nCleaned version:")
    cleaned_df.select("date", "collision_date", "time", "collision_time").show(10)

    invalid_dates = cleaned_df.filter(
        col("date").isNotNull() & col("collision_date").isNull()
    )

    invalid_times = cleaned_df.filter(
        col("time").isNotNull() & col("collision_time").isNull()
    )

    print("\nInvalid dates:", invalid_dates.count())

    print("Invalid times:", invalid_times.count())

    coordinate_columns = [
        "location_easting_osgr",
        "location_northing_osgr",
        "longitude",
        "latitude",
    ]

    null_counts = cleaned_df.agg(
        *[
            spark_sum(when(col(column).isNull(), 1).otherwise(0)).alias(column)
            for column in coordinate_columns
        ]
    )

    print("\nMissing geographical values:")
    null_counts.show()
finally:

    spark.stop()
