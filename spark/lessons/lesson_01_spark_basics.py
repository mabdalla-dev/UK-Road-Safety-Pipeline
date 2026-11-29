from pyspark.sql import SparkSession

from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Create Spark session
spark = (
    SparkSession.builder.appName("UKRoadSafety-PySpark")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    # Define sample collision data
    sample_data = [
        ("C001", 1, 2, 1),
        ("C002", 2, 1, 2),
        ("C003", 3, 2, 3),
        ("C004", 1, 3, 2),
        ("C005", 3, 1, 1),
    ]

    # Define schema
    schema = StructType(
        [
            StructField("collision_index", StringType(), False),
            StructField("collision_severity", IntegerType(), False),
            StructField("number_of_vehicles", IntegerType(), False),
            StructField("number_of_casualties", IntegerType(), False),
        ]
    )

    # Create Spark DataFrame
    collisions_df = spark.createDataFrame(sample_data, schema=schema)

    # Display DataFrame
    print("\nCollision DataFrame:")

    collisions_df.show()

    # Display schema
    print("\nDataFrame Schema:")

    collisions_df.printSchema()

    # Count records
    print("\nTotal records:")

    print(collisions_df.count())

    # Filter fatal collisions
    print("\nFatal collisions:")

    collisions_df.filter(collisions_df.collision_severity == 1).show()

    # Group by collision severity
    print("\nCollisions by severity:")

    collisions_df.groupBy("collision_severity").count().orderBy(
        "collision_severity"
    ).show()


finally:

    spark.stop()
