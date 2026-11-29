from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, coalesce, lit

# ========================================================
# Project paths
# ========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DATA_PATH = PROJECT_ROOT / "data" / "raw"

COLLISIONS_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-collision-2025.csv"
VEHICLES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-vehicle-2025.csv"
CASUALTIES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-casualty-2025.csv"


# ========================================================
# Spark session
# ========================================================

spark = (
    SparkSession.builder.appName("Road Safety - Cross Dataset Validation")
    .master("local[*]")
    .config("spark.sql.timeType.enabled", "true")
    .getOrCreate()
)


try:

    # ========================================================
    # 1. Extract datasets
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
    print("       DATASET RECORD COUNTS")
    print("========================================")

    print("Collisions:", collisions_df.count())
    print("Vehicles:", vehicles_df.count())
    print("Casualties:", casualties_df.count())

    # ========================================================
    # 2. Prepare collision details
    # ========================================================

    collision_details = collisions_df.select(
        "collision_index",
        col("number_of_vehicles").cast("int").alias("number_of_vehicles"),
        col("number_of_casualties").cast("int").alias("number_of_casualties"),
    )

    # ========================================================
    # 3. Validate vehicle counts
    # ========================================================

    actual_vehicle_counts = (
        vehicles_df.groupBy("collision_index")
        .count()
        .withColumnRenamed("count", "actual_vehicles")
    )

    vehicle_validation_df = collision_details.join(
        actual_vehicle_counts, on="collision_index", how="left"
    ).withColumn("actual_vehicles", coalesce(col("actual_vehicles"), lit(0)))

    mismatched_vehicle_count = vehicle_validation_df.filter(
        col("number_of_vehicles").isNull()
        | (col("number_of_vehicles") != col("actual_vehicles"))
    ).count()

    # ========================================================
    # 4. Validate casualty counts
    # ========================================================

    actual_casualty_counts = (
        casualties_df.groupBy("collision_index")
        .count()
        .withColumnRenamed("count", "actual_casualties")
    )

    casualty_validation_df = collision_details.join(
        actual_casualty_counts, on="collision_index", how="left"
    ).withColumn("actual_casualties", coalesce(col("actual_casualties"), lit(0)))

    mismatched_casualty_count = casualty_validation_df.filter(
        col("number_of_casualties").isNull()
        | (col("number_of_casualties") != col("actual_casualties"))
    ).count()

    # ========================================================
    # 5. Detect orphan vehicle records
    # ========================================================

    orphan_vehicles_df = vehicles_df.join(
        collisions_df.select("collision_index"), on="collision_index", how="left_anti"
    )

    orphan_vehicle_count = orphan_vehicles_df.count()

    # ========================================================
    # 6. Detect orphan casualty records
    # ========================================================

    # Casualties without an existing collision
    orphan_casualties_df = casualties_df.join(
        collisions_df.select("collision_index"), on="collision_index", how="left_anti"
    )

    orphan_casualty_count = orphan_casualties_df.count()

    # Casualties without a matching vehicle
    orphan_casualties_vehicle_df = casualties_df.join(
        vehicles_df.select("collision_index", "vehicle_reference"),
        on=["collision_index", "vehicle_reference"],
        how="left_anti",
    )

    orphan_casualty_vehicle_count = orphan_casualties_vehicle_df.count()

    # ========================================================
    # 7. Consolidated validation report
    # ========================================================

    validation_results = {
        "Vehicle count mismatches": mismatched_vehicle_count,
        "Casualty count mismatches": mismatched_casualty_count,
        "Orphan vehicle records": orphan_vehicle_count,
        "Orphan casualty records (missing collision)": orphan_casualty_count,
        "Orphan casualty records (missing vehicle)": orphan_casualty_vehicle_count,
    }

    all_checks_passed = all(result == 0 for result in validation_results.values())

    # ========================================================
    # 8. Display validation report
    # ========================================================

    print("\n========================================")
    print("       CROSS-DATASET VALIDATION")
    print("========================================")

    for check, result in validation_results.items():

        status = "PASS" if result == 0 else "FAIL"

        print(f"{check:<55} {result:<8} [{status}]")

    print("----------------------------------------")

    if all_checks_passed:
        print("OVERALL RESULT: ALL VALIDATION CHECKS PASSED")
    else:
        print("OVERALL RESULT: VALIDATION ISSUES DETECTED")

    print("========================================\n")

    if not all_checks_passed:
        raise ValueError(
            "Cross-dataset validation failed. Check the validation report."
        )


finally:

    # ========================================================
    # Stop Spark session
    # ========================================================

    spark.stop()
    print("Spark session stopped.")
