from pathlib import Path

from pyspark.sql import SparkSession

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]

COLLISIONS_PATH = (
    PROJECT_ROOT / "data" / "raw" / "dft-road-casualty-statistics-collision-2025.csv"
)


# Check that the dataset exists
if not COLLISIONS_PATH.exists():
    raise FileNotFoundError(f"Collision dataset not found: {COLLISIONS_PATH}")


# Create Spark session
spark = (
    SparkSession.builder.appName("UK-Road-Safety-CSV-Exploration")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # Read collision CSV
    collisions_df = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(COLLISIONS_PATH))
    )

    # Display dataset information
    print("\nCOLLISION DATASET")

    print("\nDataset schema:")
    collisions_df.printSchema()

    print("\nColumn names:")
    print(collisions_df.columns)

    print("\nNumber of columns:")
    print(len(collisions_df.columns))

    print("\nNumber of records:")
    print(collisions_df.count())

    print("\nFirst five records:")
    collisions_df.show(5, truncate=False)

finally:

    spark.stop()
