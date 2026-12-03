from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col,
    when,
    try_to_date,
    try_to_time,
    lit,
    coalesce,
    to_date,
)

from pyspark.sql.types import (
    DateType,
    TimestampType,
    TimestampNTZType,
)

# ========================================================
# 1. Project paths
# ========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DATA_PATH = PROJECT_ROOT / "data" / "raw"

# Original CSV input files
COLLISIONS_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-collision-2025.csv"

VEHICLES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-vehicle-2025.csv"

CASUALTIES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-casualty-2025.csv"

SPARK_OUTPUT_PATH = PROJECT_ROOT / "data" / "processed" / "spark"

PARQUET_PATH = SPARK_OUTPUT_PATH / "parquet"

PARTITIONED_PATH = SPARK_OUTPUT_PATH / "partitioned"

COLLISIONS_PARQUET_PATH = PARQUET_PATH / "collisions"
VEHICLES_PARQUET_PATH = PARQUET_PATH / "vehicles"
CASUALTIES_PARQUET_PATH = PARQUET_PATH / "casualties"

ANALYTICS_PARQUET_PATH = PARQUET_PATH / "casualty_level_analytics"

PARTITIONED_COLLISIONS_PATH = PARTITIONED_PATH / "collisions"


# ========================================================
# 2. Spark session
# ========================================================


def create_spark_session() -> SparkSession:

    spark = (
        SparkSession.builder.appName("Road Safety - PySpark")
        .master("local[*]")
        .config("spark.sql.timeType.enabled", "true")
        .getOrCreate()
    )

    return spark


# ========================================================
# 3. Extract datasets
# ========================================================


def extract_datasets(
    spark: SparkSession,
) -> tuple[DataFrame, DataFrame, DataFrame]:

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

    return collisions_df, vehicles_df, casualties_df


# ========================================================
# 4. Transform datasets
# ========================================================


def transform_datasets(
    collisions_df: DataFrame,
    vehicles_df: DataFrame,
    casualties_df: DataFrame,
) -> tuple[DataFrame, DataFrame, DataFrame, DataFrame]:

    # ----------------------------------------------------
    # 4.1 Transform collision details
    # ----------------------------------------------------

    # Detect the incoming date data type
    date_data_type = collisions_df.schema["date"].dataType

    # Support both CSV strings and Parquet dates
    if isinstance(date_data_type, (DateType, TimestampType, TimestampNTZType)):
        collision_date_expression = to_date(col("date"))

    else:
        collision_date_expression = try_to_date(col("date"), "dd/MM/yyyy")

    collision_details = (
        collisions_df.select(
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
        # Convert numeric columns
        .withColumn("collision_year", col("collision_year").cast("int"))
        .withColumn("collision_severity", col("collision_severity").cast("int"))
        .withColumn("number_of_vehicles", col("number_of_vehicles").cast("int"))
        .withColumn("number_of_casualties", col("number_of_casualties").cast("int"))
        .withColumn("day_of_week", col("day_of_week").cast("int"))
        .withColumn("speed_limit", col("speed_limit").cast("int"))
        # Convert date and time
        .withColumn(
            "collision_date",
            collision_date_expression,
        )
        .withColumn(
            "collision_time",
            coalesce(
                try_to_time(
                    col("time").cast("string"),
                    lit("HH:mm"),
                ),
                try_to_time(
                    col("time").cast("string"),
                    lit("HH:mm:ss[.SSSSSS]"),
                ),
            ),
        )
        # Create severity labels
        .withColumn(
            "severity_label",
            when(col("collision_severity") == 1, "Fatal")
            .when(col("collision_severity") == 2, "Serious")
            .when(col("collision_severity") == 3, "Slight")
            .otherwise("Unknown"),
        )
        # Create day names
        .withColumn(
            "day_name",
            when(col("day_of_week") == 1, "Sunday")
            .when(col("day_of_week") == 2, "Monday")
            .when(col("day_of_week") == 3, "Tuesday")
            .when(col("day_of_week") == 4, "Wednesday")
            .when(col("day_of_week") == 5, "Thursday")
            .when(col("day_of_week") == 6, "Friday")
            .when(col("day_of_week") == 7, "Saturday")
            .otherwise("Unknown"),
        )
    )

    # ----------------------------------------------------
    # 4.2 Prepare vehicle details
    # ----------------------------------------------------

    vehicle_details = vehicles_df.select(
        "collision_index",
        "vehicle_reference",
        "vehicle_type",
        "age_of_driver",
        "sex_of_driver",
    )

    # ----------------------------------------------------
    # 4.3 Prepare casualty details
    # ----------------------------------------------------

    casualty_details = casualties_df.select(
        "collision_index",
        "vehicle_reference",
        "casualty_reference",
        "casualty_class",
        "sex_of_casualty",
        "age_of_casualty",
        "casualty_severity",
    )

    # ----------------------------------------------------
    # 4.4 Join casualties with vehicles
    # ----------------------------------------------------

    casualty_vehicle_df = casualty_details.join(
        vehicle_details,
        on=["collision_index", "vehicle_reference"],
        how="inner",
    )

    # ----------------------------------------------------
    # 4.5 Join with collision details
    # ----------------------------------------------------

    complete_road_safety_df = casualty_vehicle_df.join(
        collision_details,
        on="collision_index",
        how="inner",
    )

    # ----------------------------------------------------
    # 4.6 Return transformed DataFrames
    # ----------------------------------------------------

    return (
        collision_details,
        vehicle_details,
        casualty_details,
        complete_road_safety_df,
    )


# ========================================================
# 5. Validate datasets
# ========================================================


def validate_datasets(
    collision_details: DataFrame,
    vehicle_details: DataFrame,
    casualty_details: DataFrame,
) -> dict:

    # ----------------------------------------------------
    # 5.1 Validate vehicle counts
    # ----------------------------------------------------

    actual_vehicle_counts = (
        vehicle_details.groupBy("collision_index")
        .count()
        .withColumnRenamed("count", "actual_vehicles")
    )

    vehicle_validation_df = collision_details.join(
        actual_vehicle_counts,
        on="collision_index",
        how="left",
    ).withColumn("actual_vehicles", coalesce(col("actual_vehicles"), lit(0)))

    mismatched_vehicle_count = vehicle_validation_df.filter(
        col("number_of_vehicles").isNull()
        | (col("number_of_vehicles") != col("actual_vehicles"))
    ).count()

    # ----------------------------------------------------
    # 5.2 Validate casualty counts
    # ----------------------------------------------------

    actual_casualty_counts = (
        casualty_details.groupBy("collision_index")
        .count()
        .withColumnRenamed("count", "actual_casualties")
    )

    casualty_validation_df = collision_details.join(
        actual_casualty_counts,
        on="collision_index",
        how="left",
    ).withColumn("actual_casualties", coalesce(col("actual_casualties"), lit(0)))

    mismatched_casualty_count = casualty_validation_df.filter(
        col("number_of_casualties").isNull()
        | (col("number_of_casualties") != col("actual_casualties"))
    ).count()

    # ----------------------------------------------------
    # 5.3 Detect orphan vehicles
    # ----------------------------------------------------

    orphan_vehicles_df = vehicle_details.join(
        collision_details.select("collision_index"),
        on="collision_index",
        how="left_anti",
    )

    orphan_vehicle_count = orphan_vehicles_df.count()

    # ----------------------------------------------------
    # 5.4 Detect orphan casualties
    # ----------------------------------------------------

    orphan_casualties_df = casualty_details.join(
        collision_details.select("collision_index"),
        on="collision_index",
        how="left_anti",
    )

    orphan_casualty_count = orphan_casualties_df.count()

    # ----------------------------------------------------
    # 5.5 Detect casualties without matching vehicles
    # ----------------------------------------------------

    orphan_casualties_vehicle_df = casualty_details.join(
        vehicle_details.select(
            "collision_index",
            "vehicle_reference",
        ),
        on=["collision_index", "vehicle_reference"],
        how="left_anti",
    )

    orphan_casualty_vehicle_count = orphan_casualties_vehicle_df.count()

    # ----------------------------------------------------
    # 5.6 Consolidated validation results
    # ----------------------------------------------------

    validation_results = {
        "Vehicle count mismatches": mismatched_vehicle_count,
        "Casualty count mismatches": mismatched_casualty_count,
        "Orphan vehicle records": orphan_vehicle_count,
        "Orphan casualty records": orphan_casualty_count,
        "Casualties without matching vehicles": orphan_casualty_vehicle_count,
    }

    all_checks_passed = all(result == 0 for result in validation_results.values())

    # ----------------------------------------------------
    # 5.7 Display validation report
    # ----------------------------------------------------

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
        raise ValueError("Data quality validation failed. Pipeline stopped.")

    print("========================================\n")

    return validation_results


# ========================================================
# 6. Save datasets to Parquet
# ========================================================


def save_parquet_datasets(
    spark: SparkSession,
    collision_details: DataFrame,
    vehicle_details: DataFrame,
    casualty_details: DataFrame,
    complete_road_safety_df: DataFrame,
) -> dict:

    # ----------------------------------------------------
    # 6.1 Write datasets to Parquet
    # ----------------------------------------------------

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

    # ----------------------------------------------------
    # 6.2 Write partitioned collision dataset
    # ----------------------------------------------------

    collision_details.write.mode("overwrite").partitionBy("collision_severity").option(
        "compression", "snappy"
    ).parquet(str(PARTITIONED_COLLISIONS_PATH))

    print("\nAll datasets successfully written to Parquet.")

    # ----------------------------------------------------
    # 6.3 Read Parquet datasets back
    # ----------------------------------------------------

    collisions_parquet_df = spark.read.parquet(str(COLLISIONS_PARQUET_PATH))

    vehicles_parquet_df = spark.read.parquet(str(VEHICLES_PARQUET_PATH))

    casualties_parquet_df = spark.read.parquet(str(CASUALTIES_PARQUET_PATH))

    analytics_parquet_df = spark.read.parquet(str(ANALYTICS_PARQUET_PATH))

    partitioned_collisions_df = spark.read.parquet(str(PARTITIONED_COLLISIONS_PATH))

    # ----------------------------------------------------
    # 6.4 Compare original and Parquet record counts
    # ----------------------------------------------------

    dataset_comparisons = [
        ("Collisions", collision_details, collisions_parquet_df),
        ("Vehicles", vehicle_details, vehicles_parquet_df),
        ("Casualties", casualty_details, casualties_parquet_df),
        ("Casualty-level analytics", complete_road_safety_df, analytics_parquet_df),
        ("Partitioned collisions", collision_details, partitioned_collisions_df),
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
    print("========================================\n")

    # ----------------------------------------------------
    # 6.5 Return Parquet DataFrames
    # ----------------------------------------------------

    return {
        "collisions": collisions_parquet_df,
        "vehicles": vehicles_parquet_df,
        "casualties": casualties_parquet_df,
        "analytics": analytics_parquet_df,
        "partitioned_collisions": partitioned_collisions_df,
    }


# ========================================================
# . Main
# ========================================================


def main():

    spark = create_spark_session()

    try:

        # 1. Extract datasets
        collisions_df, vehicles_df, casualties_df = extract_datasets(spark)

        print("\nExtraction completed.")

        # 2. Transform datasets
        (
            collision_details,
            vehicle_details,
            casualty_details,
            complete_road_safety_df,
        ) = transform_datasets(
            collisions_df,
            vehicles_df,
            casualties_df,
        )

        print("\nTransformation completed.")

        # 3. Validate datasets
        validation_results = validate_datasets(
            collision_details,
            vehicle_details,
            casualty_details,
        )

        print("\nData quality validation passed.")

        # 4. Save and verify Parquet datasets
        parquet_dataframes = save_parquet_datasets(
            spark,
            collision_details,
            vehicle_details,
            casualty_details,
            complete_road_safety_df,
        )

        print("\nParquet storage completed successfully.")

    finally:

        spark.stop()
        print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
