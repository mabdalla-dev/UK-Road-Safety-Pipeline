from prefect import task, flow, get_run_logger
from pathlib import Path
import pandas as pd

from src.extract import extract_csv
from src.transform import transform_collisions
from src.validate import validate_collisions, validate_relationships
from src.load import load_datasets

BASE_DIR = Path(__file__).resolve().parent.parent

DB_PATH = BASE_DIR / "data" / "processed" / "road_safety.db"

RAW_DIR = BASE_DIR / "data" / "raw"

# Dataset locations
COLLISIONS_PATH = RAW_DIR / "dft-road-casualty-statistics-collision-2025.csv"
VEHICLES_PATH = RAW_DIR / "dft-road-casualty-statistics-vehicle-2025.csv"
CASUALTIES_PATH = RAW_DIR / "dft-road-casualty-statistics-casualty-2025.csv"


@task(name="Extract collisions", retries=3, retry_delay_seconds=5)
def extract_collisions_task(path: Path) -> pd.DataFrame:

    logger = get_run_logger()

    logger.info("Starting collision dataset extraction: %s", path)

    data = extract_csv(path)

    logger.info(
        "Collision extraction completed: %s records, %s columns",
        f"{len(data):,}",
        len(data.columns),
    )

    return data


@task(name="Extract vehicles", retries=3, retry_delay_seconds=5)
def extract_vehicles_task(path: Path) -> pd.DataFrame:
    logger = get_run_logger()

    logger.info("Starting vehicle dataset extraction: %s", path)

    data = extract_csv(path)

    logger.info(
        "Vehicle extraction completed: %s records, %s columns",
        f"{len(data):,}",
        len(data.columns),
    )

    return data


@task(name="Extract casualties", retries=3, retry_delay_seconds=5)
def extract_casualties_task(path: Path) -> pd.DataFrame:
    logger = get_run_logger()

    logger.info("Starting casualty dataset extraction: %s", path)

    data = extract_csv(path)

    logger.info(
        "Casualty extraction completed: %s records, %s columns",
        f"{len(data):,}",
        len(data.columns),
    )

    return data


@task(name="Transform collisions")
def transform_collisions_task(df: pd.DataFrame) -> pd.DataFrame:

    logger = get_run_logger()

    logger.info("Starting collision transformation: %s records", f"{len(df):,}")

    transformed_data = transform_collisions(df)

    logger.info("Collision transformation completed successfully")

    return transformed_data


@task(name="Validate Collisions")
def validate_collisions_task(df: pd.DataFrame) -> dict:

    logger = get_run_logger()

    logger.info("Starting collision data validation")

    validation_report = validate_collisions(df)

    blocking_checks = [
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

    validation_failures = {
        check: validation_report[check]
        for check in blocking_checks
        if validation_report[check] > 0
    }

    if validation_failures:
        logger.error("Collision validation failed: %s", validation_failures)
        raise ValueError(f"Collision validation failed: {validation_failures}")

    logger.info(
        "Collision validation passed. Missing values: %s",
        validation_report["total_missing_values"],
    )

    return validation_report


@task(name="Valid dataset relationships")
def validate_relationships_task(
    collisions: pd.DataFrame, vehicles: pd.DataFrame, casualties: pd.DataFrame
) -> dict:

    logger = get_run_logger()
    logger.info("Starting relationship validation")

    relationship_report = validate_relationships(collisions, vehicles, casualties)

    if any(relationship_report.values()):
        raise ValueError(f"Relationship validation failed: {relationship_report}")

    logger.info("Relationship validation passed: %s", relationship_report)

    return relationship_report


@task(name="Load datasets into SQLite")
def load_datasets_task(
    collisions: pd.DataFrame,
    vehicles: pd.DataFrame,
    casualties: pd.DataFrame,
    db_path: Path,
) -> dict:

    logger = get_run_logger()

    logger.info("Starting SQLite database loading: %s", db_path)

    loaded_counts = load_datasets(collisions, vehicles, casualties, db_path)

    logger.info("Database loading completed: %s", loaded_counts)

    return loaded_counts


@flow(name="UK Road Safety - Pandas ETL")
def road_safety_prefect_flow():

    raw_collisions_data = extract_collisions_task(COLLISIONS_PATH)
    raw_vehicles_data = extract_vehicles_task(VEHICLES_PATH)
    raw_casualties_data = extract_casualties_task(CASUALTIES_PATH)

    collisions_record_count = len(raw_collisions_data)
    vehicles_record_count = len(raw_vehicles_data)
    casualties_record_count = len(raw_casualties_data)

    processed_collisions_data = transform_collisions_task(raw_collisions_data)

    validation_report = validate_collisions_task(processed_collisions_data)

    relationship_report = validate_relationships_task(
        processed_collisions_data, raw_vehicles_data, raw_casualties_data
    )

    loaded_counts = load_datasets_task(
        processed_collisions_data, raw_vehicles_data, raw_casualties_data, DB_PATH
    )

    return {
        "collisions": collisions_record_count,
        "vehicles": vehicles_record_count,
        "casualties": casualties_record_count,
        "transformed_collisions": len(processed_collisions_data),
        "validation_report": validation_report,
        "relationship_report": relationship_report,
        "loaded_counts": loaded_counts,
    }


if __name__ == "__main__":
    print(road_safety_prefect_flow())
