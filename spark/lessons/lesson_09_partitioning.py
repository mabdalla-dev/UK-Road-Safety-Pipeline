from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# ========================================================
# 1. Project paths
# ========================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DATA_PATH = PROJECT_ROOT / "data" / "raw"

LESSON_OUTPUT_PATH = (
    PROJECT_ROOT / "data" / "processed" / "spark" / "lessons" / "lesson_09"
)

PARQUET_PATH = LESSON_OUTPUT_PATH / "parquet"

PARTITIONED_COLLISIONS_PATH = LESSON_OUTPUT_PATH / "partitioned" / "collisions"
COLLISIONS_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-collision-2025.csv"

VEHICLES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-vehicle-2025.csv"

CASUALTIES_PATH = RAW_DATA_PATH / "dft-road-casualty-statistics-casualty-2025.csv"

COLLISIONS_PARQUET_PATH = PARQUET_PATH / "collisions"
VEHICLES_PARQUET_PATH = PARQUET_PATH / "vehicles"
CASUALTIES_PARQUET_PATH = PARQUET_PATH / "casualties"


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
    print("          ORIGINAL DATASETS")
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
    # 5. Write datasets to Parquet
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

    print("\nAll datasets successfully written to Parquet.")

    # ========================================================
    # 6. Read Parquet dataset
    # ========================================================

    collisions_parquet_df = spark.read.parquet(str(COLLISIONS_PARQUET_PATH))

    print("\nCollision Parquet record count:")
    print(collisions_parquet_df.count())

    collisions_parquet_df.printSchema()

    # ========================================================
    # 7. Inspect distinct severity values
    # ========================================================

    print("\nDistinct collision severity values:")

    collisions_parquet_df.select("collision_severity").distinct().show()

    # ========================================================
    # 8. Write partitioned Parquet dataset
    # ========================================================

    collisions_parquet_df.write.mode("overwrite").partitionBy(
        "collision_severity"
    ).option("compression", "snappy").parquet(str(PARTITIONED_COLLISIONS_PATH))

    # ========================================================
    # 9. Read partitioned Parquet dataset
    # ========================================================

    partitioned_collisions_df = spark.read.parquet(str(PARTITIONED_COLLISIONS_PATH))

    print("\nPartitioned dataset schema:")
    partitioned_collisions_df.printSchema()

    print("\nPartitioned dataset record count:")
    print(partitioned_collisions_df.count())

    # ========================================================
    # 10. Query a specific partition
    # ========================================================

    fatal_collisions_df = partitioned_collisions_df.filter(
        col("collision_severity") == 1
    )

    print("\nFatal collisions count:")
    print(fatal_collisions_df.count())

    print("\nQuery execution plan:")
    fatal_collisions_df.explain(True)

    # ========================================================
    # 11. Partition management
    # ========================================================

    print("\nOriginal number of partitions:")
    print(partitioned_collisions_df.rdd.getNumPartitions())

    repartitioned_df = collisions_parquet_df.repartition(4)

    print("\nNumber of partitions after repartition:")
    print(repartitioned_df.rdd.getNumPartitions())

    coalesced_df = repartitioned_df.coalesce(2)

    print("\nNumber of partitions after coalesce:")
    print(coalesced_df.rdd.getNumPartitions())


finally:

    # ========================================================
    # 12. Stop Spark session
    # ========================================================

    spark.stop()

    print("\nSpark session stopped.")
