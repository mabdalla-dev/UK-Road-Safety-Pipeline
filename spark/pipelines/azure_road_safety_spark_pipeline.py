import os
from pathlib import Path

from pyspark.sql import SparkSession

from spark.pipelines.road_safety_spark_pipeline import (
    transform_datasets,
    validate_datasets,
)

# ============================================================
# 1. AZURE CONFIGURATION
# ============================================================

ACCOUNT_NAME = "stroadsafetydev01"
FILESYSTEM_NAME = "road-safety"

ACCOUNT_HOST = f"{ACCOUNT_NAME}.dfs.core.windows.net"

FILESYSTEM_URI = f"abfss://{FILESYSTEM_NAME}@{ACCOUNT_HOST}"


# ============================================================
# 2. SILVER SOURCE PATHS
# ============================================================

SILVER_PATHS = {
    "collisions": f"{FILESYSTEM_URI}/Silver/accidents/collisions_2025.parquet",
    "vehicles": f"{FILESYSTEM_URI}/Silver/vehicles/vehicles_2025.parquet",
    "casualties": f"{FILESYSTEM_URI}/Silver/casualties/casualties_2025.parquet",
}


# ============================================================
# 3. GOLD DESTINATION PATHS
# ============================================================

GOLD_BASE = f"{FILESYSTEM_URI}/Gold/analytics"

GOLD_PATHS = {
    "collisions": f"{GOLD_BASE}/collisions",
    "vehicles": f"{GOLD_BASE}/vehicles",
    "casualties": f"{GOLD_BASE}/casualties",
    "analytics": f"{GOLD_BASE}/casualty_level_analytics",
    "partitioned_collisions": f"{GOLD_BASE}/partitioned_collisions",
}


# ============================================================
# 4. AUTHENTICATION CONFIGURATION
# ============================================================


def required_environment_variable(name):

    value = os.getenv(name)

    if not value:

        raise RuntimeError(f"Missing required environment variable: {name}")

    return value


def create_spark_session():
    provider_jar = (
        Path(__file__).resolve().parents[1]
        / "jars"
        / "roadsafety-managed-identity-provider.jar"
    )

    if not provider_jar.exists():
        raise FileNotFoundError(
            f"Managed identity provider JAR not found: {provider_jar}"
        )

    builder = (
        SparkSession.builder
        .appName("UK Road Safety - Azure PySpark")
        .master("local[*]")
        .config("spark.sql.timeType.enabled", "true")
        .config("spark.jars.packages", "org.apache.hadoop:hadoop-azure:3.5.0")
        .config("spark.jars", str(provider_jar))
        .config("spark.sql.shuffle.partitions", "8")
    )

    if os.getenv("IDENTITY_ENDPOINT") and os.getenv("IDENTITY_HEADER"):
        # Azure Container Apps managed identity authentication.
        print("Using Azure Container Apps managed identity.")

        authentication_config = {
            f"spark.hadoop.fs.azure.account.auth.type.{ACCOUNT_HOST}": "Custom",
            f"spark.hadoop.fs.azure.account.oauth.provider.type.{ACCOUNT_HOST}":
                "com.mabdalla.roadsafety.auth.ContainerAppsManagedIdentityTokenProvider",
        }

    else:
        # Local development fallback using a service principal.
        print("Using service principal authentication.")

        client_id = required_environment_variable("AZURE_CLIENT_ID")
        client_secret = required_environment_variable("AZURE_CLIENT_SECRET")
        tenant_id = required_environment_variable("AZURE_TENANT_ID")

        authentication_config = {
            f"spark.hadoop.fs.azure.account.auth.type.{ACCOUNT_HOST}": "OAuth",
            f"spark.hadoop.fs.azure.account.oauth.provider.type.{ACCOUNT_HOST}":
                "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
            f"spark.hadoop.fs.azure.account.oauth2.client.id.{ACCOUNT_HOST}": client_id,
            f"spark.hadoop.fs.azure.account.oauth2.client.secret.{ACCOUNT_HOST}": client_secret,
            f"spark.hadoop.fs.azure.account.oauth2.client.endpoint.{ACCOUNT_HOST}":
                f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
        }

    for key, value in authentication_config.items():
        builder = builder.config(key, value)

    return builder.getOrCreate()


# ============================================================
# 5. EXTRACT SILVER DATASETS
# ============================================================


def extract_silver_datasets(spark):

    print("\nREADING DATA FROM AZURE SILVER")

    collisions_df = spark.read.parquet(SILVER_PATHS["collisions"])

    vehicles_df = spark.read.parquet(SILVER_PATHS["vehicles"])

    casualties_df = spark.read.parquet(SILVER_PATHS["casualties"])

    datasets = {
        "collisions": collisions_df,
        "vehicles": vehicles_df,
        "casualties": casualties_df,
    }

    for name, df in datasets.items():

        count = df.count()

        print(f"{name}: {count:,} records | " f"{len(df.columns)} columns")

    return collisions_df, vehicles_df, casualties_df


# ============================================================
# 6. WRITE AND VERIFY GOLD DATASETS
# ============================================================


def write_and_verify_dataset(
    dataset_name,
    df,
    destination_path,
    partition_column=None,
):

    print(f"\nWriting {dataset_name} to Gold...")

    writer = df.write.mode("overwrite").option("compression", "snappy")

    if partition_column:

        writer = writer.partitionBy(partition_column)

    writer.parquet(destination_path)

    print("Write completed. Reading output back...")

    stored_df = spark_session.read.parquet(destination_path)

    original_count = df.count()

    stored_count = stored_df.count()

    print(f"Original records: {original_count:,}")

    print(f"Stored records:   {stored_count:,}")

    if original_count != stored_count:

        raise ValueError(f"{dataset_name} Parquet verification failed.")

    print(f"{dataset_name}: VERIFICATION PASSED")

    return stored_count


# ============================================================
# 7. MAIN PIPELINE
# ============================================================


def run_pipeline(spark):

    print("=" * 65)
    print("UK ROAD SAFETY - AZURE PYSPARK PIPELINE")
    print("=" * 65)

    # --------------------------------------------------------
    # EXTRACT
    # --------------------------------------------------------

    (
        collisions_df,
        vehicles_df,
        casualties_df,
    ) = extract_silver_datasets(spark)

    print("\nSilver extraction completed.")

    # --------------------------------------------------------
    # TRANSFORM
    # --------------------------------------------------------

    print("\nTRANSFORMING DATASETS")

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

    print("Spark transformations completed.")

    # --------------------------------------------------------
    # VALIDATE
    # --------------------------------------------------------

    print("\nRUNNING CROSS-DATASET VALIDATION")

    validation_results = validate_datasets(
        collision_details,
        vehicle_details,
        casualty_details,
    )

    print("\nAll Spark validation checks passed.")

    # --------------------------------------------------------
    # DEFINE GOLD OUTPUTS
    # --------------------------------------------------------

    datasets_to_write = {
        "collisions": collision_details,
        "vehicles": vehicle_details,
        "casualties": casualty_details,
        "analytics": complete_road_safety_df,
    }

    # --------------------------------------------------------
    # LOAD GOLD
    # --------------------------------------------------------

    print("\nWRITING ANALYTICAL DATASETS TO AZURE GOLD")

    results = {}

    for name, df in datasets_to_write.items():

        results[name] = write_and_verify_dataset(
            name,
            df,
            GOLD_PATHS[name],
        )

    # --------------------------------------------------------
    # PARTITIONED COLLISION DATASET
    # --------------------------------------------------------

    results["partitioned_collisions"] = write_and_verify_dataset(
        "partitioned_collisions",
        collision_details,
        GOLD_PATHS["partitioned_collisions"],
        partition_column="collision_severity",
    )

    # --------------------------------------------------------
    # FINAL SUMMARY
    # --------------------------------------------------------

    print("\n" + "=" * 65)
    print("AZURE PYSPARK PIPELINE COMPLETED")
    print("=" * 65)

    for name, count in results.items():

        print(f"{name}: {count:,} records | SUCCESS")

    print("\nAll five Gold datasets verified successfully.")


# ============================================================
# 8. APPLICATION ENTRY POINT
# ============================================================

spark_session = None


def main():

    global spark_session

    try:

        spark_session = create_spark_session()

        spark_session.sparkContext.setLogLevel("WARN")

        print("\nConnected to Spark.")

        run_pipeline(spark_session)

    except Exception as error:

        print("\nAZURE PYSPARK PIPELINE FAILED")

        print(f"{type(error).__name__}: {error}")

        raise

    finally:

        if spark_session is not None:

            spark_session.stop()

            print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
