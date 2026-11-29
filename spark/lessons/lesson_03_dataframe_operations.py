from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when

PROJECT_ROOT = Path(__file__).resolve().parents[2]

COLLISIONS_PATH = (
    PROJECT_ROOT / "data" / "raw" / "dft-road-casualty-statistics-collision-2025.csv"
)

spark = (
    SparkSession.builder.appName("UK-Road-Safety-DataFrame-Operations")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # Read collision dataset
    collisions_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(COLLISIONS_PATH))
    )

    print("\nOriginal dataset:")
    collisions_df.show(5)

    # TASK 1: Select four relevant columns
    selected_df = collisions_df.select(
        "collision_index", "collision_severity", "speed_limit", "number_of_casualties"
    )

    selected_df.show(10)

    # TASK 2: Filter fatal collisions
    fatal_df = collisions_df.filter(col("collision_severity") == 1)

    fatal_df.show(10)

    # TASK 3: Create a severity_label column
    collisions_transformed = collisions_df.withColumn(
        "severity_label",
        when(col("collision_severity") == 1, "Fatal")
        .when(col("collision_severity") == 2, "Serious")
        .when(col("collision_severity") == 3, "Slight")
        .otherwise("Unknown"),
    )

    collisions_transformed.select(
        "collision_index", "collision_severity", "severity_label"
    ).show(10)

    # TASK 4: Group collisions by severity and count them
    severity_summary = (
        collisions_df.groupBy("collision_severity")
        .count()
        .orderBy("collision_severity")
    )

    severity_summary.show()

    # TASK 5: Find the ten collisions with the highest casualty counts
    largest_collisions = collisions_df.orderBy(
        col("number_of_casualties").desc()
    ).limit(10)

    largest_collisions.select(
        "collision_index", "number_of_casualties", "collision_severity", "speed_limit"
    ).show()

finally:

    spark.stop()
