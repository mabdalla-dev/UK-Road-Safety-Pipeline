from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.types import (
    StructType,
    StringType,
    IntegerType,
    DoubleType,
)

# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

COLLISIONS_PATH = (
    PROJECT_ROOT / "data" / "raw" / "dft-road-casualty-statistics-collision-2025.csv"
)

VEHICLES_PATH = (
    PROJECT_ROOT / "data" / "raw" / "dft-road-casualty-statistics-vehicle-2025.csv"
)

CASUALTIES_PATH = (
    PROJECT_ROOT / "data" / "raw" / "dft-road-casualty-statistics-casualty-2025.csv"
)


# ============================================================
# 2. COLLISION DATA SCHEMA
# ============================================================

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


# ============================================================
# 3. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder.appName("UK-Road-Safety-Spark-Joins")
    .master("local[*]")
    .config("spark.sql.timeType.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 4. HELPER FUNCTION
# ============================================================


def display_record_count(description, dataframe):
    """Display the number of records in a DataFrame."""

    print(f"\n{description}: {dataframe.count():,}")


# ============================================================
# 5. EXTRACT DATASETS
# ============================================================

try:

    print("\n========== EXTRACTING DATA ==========")

    collisions_df = (
        spark.read.option("header", "true")
        .option("enforceSchema", "false")
        .schema(collision_schema)
        .csv(str(COLLISIONS_PATH))
    )

    vehicles_df = spark.read.option("header", "true").csv(str(VEHICLES_PATH))

    casualties_df = spark.read.option("header", "true").csv(str(CASUALTIES_PATH))

    display_record_count("Collision records", collisions_df)
    display_record_count("Vehicle records", vehicles_df)
    display_record_count("Casualty records", casualties_df)

    # ========================================================
    # 6. PREPARE DATASETS
    # ========================================================

    print("\n========== PREPARING DATASETS ==========")

    collision_details = collisions_df.select(
        "collision_index",
        "collision_year",
        "collision_severity",
        "number_of_vehicles",
        "number_of_casualties",
    )

    vehicle_details = vehicles_df.select(
        "collision_index",
        "vehicle_reference",
        "vehicle_type",
        "age_of_driver",
        "sex_of_driver",
    )

    casualty_details = casualties_df.select(
        "collision_index",
        "vehicle_reference",
        "casualty_reference",
        "casualty_class",
    )

    # ========================================================
    # 7. INNER JOIN: COLLISIONS AND VEHICLES
    # ========================================================

    print("\n========== INNER JOIN ==========")

    joined_df = collision_details.join(
        vehicle_details,
        on="collision_index",
        how="inner",
    )

    display_record_count("Collision and vehicle records", joined_df)

    joined_df.show(10, truncate=False)

    print("Columns:", joined_df.columns)

    # ========================================================
    # 8. LEFT JOIN: COLLISIONS AND VEHICLES
    # ========================================================

    print("\n========== LEFT JOIN ==========")

    left_joined_df = collision_details.join(
        vehicle_details,
        on="collision_index",
        how="left",
    )

    display_record_count("Left joined records", left_joined_df)

    unmatched_left_records = left_joined_df.filter(
        col("vehicle_reference").isNull()
    ).count()

    print("Collisions without matching vehicles:", unmatched_left_records)

    # ========================================================
    # 9. RIGHT JOIN: COLLISIONS AND VEHICLES
    # ========================================================

    print("\n========== RIGHT JOIN ==========")

    right_joined_df = collision_details.join(
        vehicle_details,
        on="collision_index",
        how="right",
    )

    display_record_count("Right joined records", right_joined_df)

    # ========================================================
    # 10. FULL OUTER JOIN: MATCHING VALIDATION
    # ========================================================

    print("\n========== FULL OUTER JOIN ==========")

    collisions_marked = collision_details.withColumn(
        "collision_present",
        lit(1),
    )

    vehicles_marked = vehicle_details.withColumn(
        "vehicle_present",
        lit(1),
    )

    full_joined_df = collisions_marked.join(
        vehicles_marked,
        on="collision_index",
        how="full",
    )

    display_record_count("Full outer joined records", full_joined_df)

    unmatched_collisions = full_joined_df.filter(
        col("vehicle_present").isNull()
    ).count()

    unmatched_vehicles = full_joined_df.filter(
        col("collision_present").isNull()
    ).count()

    print("Collisions without matching vehicles:", unmatched_collisions)
    print("Vehicles without matching collisions:", unmatched_vehicles)

    # ========================================================
    # 11. JOIN: VEHICLES AND CASUALTIES
    # ========================================================

    print("\n========== VEHICLE AND CASUALTY JOIN ==========")

    casualty_vehicle_df = casualty_details.join(
        vehicle_details,
        on=["collision_index", "vehicle_reference"],
        how="inner",
    )

    display_record_count(
        "Casualty and vehicle records",
        casualty_vehicle_df,
    )

    casualty_vehicle_df.show(10, truncate=False)

    print("Columns:", casualty_vehicle_df.columns)

    # ========================================================
    # 12. JOIN ALL THREE DATASETS
    # ========================================================

    print("\n========== COMPLETE ROAD SAFETY JOIN ==========")

    complete_road_safety_df = casualty_vehicle_df.join(
        collision_details,
        on="collision_index",
        how="inner",
    )

    display_record_count(
        "Complete road safety records",
        complete_road_safety_df,
    )

    complete_road_safety_df.show(10, truncate=False)

    print("Final columns:", complete_road_safety_df.columns)


finally:

    spark.stop()
