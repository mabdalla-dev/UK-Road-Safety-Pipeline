print("STARTING AZURE PIPELINE", flush=True)

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

from src.adls import upload_parquet_to_adls
from src.extract import extract_adls_csv
from src.transform import transform_collisions
from src.validate import validate_collisions, validate_relationships

# ------------------------------------------------------------
# 1. AZURE CONFIGURATION
# ------------------------------------------------------------

ACCOUNT_NAME = "stroadsafetydev01"
FILESYSTEM_NAME = "road-safety"

ACCOUNT_URL = f"https://{ACCOUNT_NAME}.dfs.core.windows.net"


# ------------------------------------------------------------
# 2. BRONZE SOURCE PATHS
# ------------------------------------------------------------

BRONZE_PATHS = {
    "collisions": "Bronze/accidents/collisions_2025.csv",
    "vehicles": "Bronze/vehicles/vehicles_2025.csv",
    "casualties": "Bronze/casualties/casualties_2025.csv",
}


# ------------------------------------------------------------
# 3. SILVER DESTINATION PATHS
# ------------------------------------------------------------

SILVER_PATHS = {
    "collisions": "Silver/accidents/collisions_2025.parquet",
    "vehicles": "Silver/vehicles/vehicles_2025.parquet",
    "casualties": "Silver/casualties/casualties_2025.parquet",
}


# Existing blocking validation checks from run_pipeline.py

BLOCKING_COLLISION_CHECKS = [
    "missing_severity_labels",
    "missing_weather_labels",
    "missing_road_surface_labels",
    "missing_day_labels",
    "missing_collision_ids",
    "duplicate_collision_ids",
    "invalid_dates",
    "invalid_severity_codes",
    "invalid_day_codes",
    "invalid_weather_codes",
    "invalid_road_surface_codes",
    "invalid_vehicle_counts",
    "invalid_casualty_counts",
]


# ------------------------------------------------------------
# 4. REPORTING
# ------------------------------------------------------------


def print_report(title: str, report: dict) -> None:

    print(f"\n{title}")
    print("-" * len(title))

    for check, result in report.items():

        print(f"{check}: {result}")


# ------------------------------------------------------------
# 5. MAIN PIPELINE
# ------------------------------------------------------------


def run_pipeline(filesystem_client):

    # --------------------------------------------------------
    # EXTRACTION
    # --------------------------------------------------------

    print("\nEXTRACTING DATA FROM AZURE BRONZE")

    collisions_raw = extract_adls_csv(
        filesystem_client,
        BRONZE_PATHS["collisions"],
    )

    vehicles_raw = extract_adls_csv(
        filesystem_client,
        BRONZE_PATHS["vehicles"],
    )

    casualties_raw = extract_adls_csv(
        filesystem_client,
        BRONZE_PATHS["casualties"],
    )

    source_datasets = {
        "collisions": collisions_raw,
        "vehicles": vehicles_raw,
        "casualties": casualties_raw,
    }

    for name, df in source_datasets.items():

        print(f"{name}: {len(df):,} rows, " f"{len(df.columns)} columns")

    # --------------------------------------------------------
    # TRANSFORMATION
    # --------------------------------------------------------

    print("\nTRANSFORMING COLLISIONS")

    collisions_processed = transform_collisions(collisions_raw)

    print("Collision transformations completed.")

    # --------------------------------------------------------
    # COLLISION VALIDATION
    # --------------------------------------------------------

    print("\nVALIDATING COLLISIONS")

    collision_report = validate_collisions(collisions_processed)

    print_report(
        "COLLISION VALIDATION REPORT",
        collision_report,
    )

    validation_failures = {
        check: collision_report[check]
        for check in BLOCKING_COLLISION_CHECKS
        if collision_report[check] > 0
    }

    if validation_failures:

        raise ValueError(
            "Collision validation failed. "
            "Silver outputs were not written: "
            f"{validation_failures}"
        )

    print("\nAll blocking collision checks passed.")

    # --------------------------------------------------------
    # RELATIONSHIP VALIDATION
    # --------------------------------------------------------

    print("\nVALIDATING RELATIONSHIPS BETWEEN DATASETS")

    relationship_report = validate_relationships(
        collisions_processed,
        vehicles_raw,
        casualties_raw,
    )

    print_report(
        "RELATIONSHIP VALIDATION REPORT",
        relationship_report,
    )

    if any(relationship_report.values()):

        raise ValueError(
            "Relationship validation failed. "
            "Silver outputs were not written: "
            f"{relationship_report}"
        )

    print("\nAll relationship checks passed.")

    # --------------------------------------------------------
    # LOADING TO SILVER
    # --------------------------------------------------------

    print("\nWRITING VALIDATED DATASETS TO AZURE SILVER")

    silver_datasets = {
        "collisions": collisions_processed,
        "vehicles": vehicles_raw,
        "casualties": casualties_raw,
    }

    for name, df in silver_datasets.items():

        destination_path = SILVER_PATHS[name]

        uploaded_bytes = upload_parquet_to_adls(
            filesystem_client,
            df,
            destination_path,
        )

        print(
            f"{name}: uploaded {len(df):,} rows to "
            f"{destination_path} "
            f"({uploaded_bytes:,} bytes)"
        )

    print("\nAZURE PANDAS PIPELINE COMPLETED SUCCESSFULLY.")


# ------------------------------------------------------------
# 6. AZURE CONNECTION
# ------------------------------------------------------------


def main():

    credential = AzureCliCredential()

    service_client = None

    try:

        service_client = DataLakeServiceClient(
            account_url=ACCOUNT_URL,
            credential=credential,
        )

        filesystem_client = service_client.get_file_system_client(
            file_system=FILESYSTEM_NAME,
        )

        # Confirm the filesystem exists and is accessible.
        filesystem_client.get_file_system_properties()

        print("Connected to Azure Data Lake Storage Gen2.")

        run_pipeline(filesystem_client)

    finally:

        if service_client is not None:
            service_client.close()

        credential.close()


if __name__ == "__main__":

    main()
