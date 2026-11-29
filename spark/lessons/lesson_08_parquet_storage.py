from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# ========================================================
# 1. Project paths
# ========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DATA_PATH = PROJECT_ROOT / "data" / "raw"

LESSON_OUTPUT_PATH = (
    PROJECT_ROOT / "data" / "processed" / "spark" / "lessons" / "lesson_08"
)

PARQUET_PATH = LESSON_OUTPUT_PATH / "parquet"

COLLISIONS_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-collision-2025.csv"
VEHICLES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-vehicle-2025.csv"
CASUALTIES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-casualty-2025.csv"

COLLISIONS_PARQUET_PATH = PARQUET_PATH / "collisions"
VEHICLES_PARQUET_PATH = PARQUET_PATH / "vehicles"
CASUALTIES_PARQUET_PATH = PARQUET_PATH / "casualties"
ANALYTICS_PARQUET_PATH = PARQUET_PATH / "casualty_level_analytics"


# ========================================================
# 2. Spark session
# ========================================================

spark = (
    SparkSession.builder.appName("Road Safety - Parquet Storage")
    .master("local[*]")
    .config("spark.sql.timeType.enabled", "true")
    .getOrCreate()
)


try:

    # ========================================================
    # 3. Extract datasets
    # ========================================================

    collisions_df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(COLLISIONS_PATH))
    )

    vehicles_df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(VEHICLES_PATH))
    )

    casualties_df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(CASUALTIES_PATH))
    )

    print("\n========================================")
    print("       ORIGINAL DATASET COUNTS")
    print("========================================")

    print("Collisions:", collisions_df.count())
    print("Vehicles:", vehicles_df.count())
    print("Casualties:", casualties_df.count())

    # ========================================================
    # 4. Prepare datasets for storage
    # ========================================================

    collision_details = collisions_df.select(
        "collision_index",
        "collision_year",
        "collision_severity",
        "number_of_vehicles",
        "number_of_casualties",
        "day_of_week",
        "date",
        "time",
        "road_type",
        "speed_limit",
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
        "sex_of_casualty",
        "age_of_casualty",
        "casualty_severity",
    )

    # ========================================================
    # 5. Create combined analytical dataset
    # ========================================================

    casualty_vehicle_df = casualty_details.join(
        vehicle_details,
        on=["collision_index", "vehicle_reference"],
        how="inner",
    )

    complete_road_safety_df = casualty_vehicle_df.join(
        collision_details,
        on="collision_index",
        how="inner",
    )

    print("\nCombined analytical dataset:")
    print("Records:", complete_road_safety_df.count())

    complete_road_safety_df.show(5)

    # ========================================================
    # 6. Write datasets to Parquet
    # ========================================================

    collision_details.write.mode("overwrite").option("compression", "snappy").parquet(
        str(COLLISIONS_PARQUET_PATH)
    )

    vehicle_details.write.mode("overwrite").option("compression", "snappy").parquet(
        str(VEHICLES_PARQUET_PATH)
    )

    casualty_details.write.mode("overwrite").option("compression", "snappy").parquet(
        str(CASUALTIES_PARQUET_PATH)
    )

    complete_road_safety_df.write.mode("overwrite").option(
        "compression", "snappy"
    ).parquet(str(ANALYTICS_PARQUET_PATH))

    print("\nAll datasets successfully written to Parquet.")

    # ========================================================
    # 7. Read Parquet datasets back into Spark
    # ========================================================

    collisions_parquet_df = spark.read.parquet(str(COLLISIONS_PARQUET_PATH))

    vehicles_parquet_df = spark.read.parquet(str(VEHICLES_PARQUET_PATH))

    casualties_parquet_df = spark.read.parquet(str(CASUALTIES_PARQUET_PATH))

    analytics_parquet_df = spark.read.parquet(str(ANALYTICS_PARQUET_PATH))

    print("\nAll Parquet datasets successfully read.")

    # ========================================================
    # 8. Verify record counts
    # ========================================================

    dataset_comparisons = [
        ("Collisions", collision_details, collisions_parquet_df),
        ("Vehicles", vehicle_details, vehicles_parquet_df),
        ("Casualties", casualty_details, casualties_parquet_df),
        ("Casualty-level analytics", complete_road_safety_df, analytics_parquet_df),
    ]

    print("\n========================================")
    print("          PARQUET VALIDATION")
    print("========================================")

    all_counts_match = True

    for dataset_name, original_df, parquet_df in dataset_comparisons:

        original_count = original_df.count()
        parquet_count = parquet_df.count()

        passed = original_count == parquet_count

        if not passed:
            all_counts_match = False

        status = "PASS" if passed else "FAIL"

        print(
            f"{dataset_name:<30} "
            f"Original: {original_count:<10} "
            f"Parquet: {parquet_count:<10} "
            f"[{status}]"
        )

    print("----------------------------------------")

    if not all_counts_match:
        raise ValueError("Parquet storage validation failed.")

    print("OVERALL RESULT: ALL RECORD COUNTS MATCH")

    # ========================================================
    # 9. Inspect Parquet schemas
    # ========================================================

    print("\n========================================")
    print("          PARQUET SCHEMAS")
    print("========================================")

    print("\nCOLLISIONS SCHEMA:")
    collisions_parquet_df.printSchema()

    print("\nVEHICLES SCHEMA:")
    vehicles_parquet_df.printSchema()

    print("\nCASUALTIES SCHEMA:")
    casualties_parquet_df.printSchema()

    print("\nANALYTICS SCHEMA:")
    analytics_parquet_df.printSchema()

    # ========================================================
    # 10. Query Parquet data
    # ========================================================

    print("\n========================================")
    print("       COLLISIONS BY SEVERITY")
    print("========================================")

    collisions_parquet_df.groupBy("collision_severity").count().orderBy(
        "collision_severity"
    ).show()

    print("\n========================================")
    print("       VEHICLES BY VEHICLE TYPE")
    print("========================================")

    vehicles_parquet_df.groupBy("vehicle_type").count().orderBy(
        col("count").desc()
    ).show(10)

    print("\n========================================")
    print("       CASUALTIES BY SEVERITY")
    print("========================================")

    casualties_parquet_df.groupBy("casualty_severity").count().orderBy(
        "casualty_severity"
    ).show()


finally:

    # ========================================================
    # 11. Stop Spark session
    # ========================================================

    spark.stop()
    print("\nSpark session stopped.")
