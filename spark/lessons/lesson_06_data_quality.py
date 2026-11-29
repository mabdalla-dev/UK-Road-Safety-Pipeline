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

    grouped_df = collisions_df.groupBy("collision_index").count()

    duplicate_groups = grouped_df.filter(col("count") > 1)

    duplicate_groups.show()

    duplicate_count = duplicate_groups.count()

    print("Number of duplicate identifier groups:", duplicate_count)

    unexpected_severity_count = collisions_df.filter(
        col("collision_severity").isNotNull() & ~col("collision_severity").isin(1, 2, 3)
    ).count()

    invalid_weekdays = collisions_df.filter(
        col("day_of_week").isNotNull() & ~col("day_of_week").isin(1, 2, 3, 4, 5, 6, 7)
    )
    invalid_weekdays.show()

    invalid_weekday_count = invalid_weekdays.count()

    print("Unexpected severity count:", unexpected_severity_count)
    print("Invalid weekday count:", invalid_weekday_count)


finally:
    spark.stop()
