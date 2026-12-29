from prefect import flow

from orchestration.prefect_local_pipeline import (
    COLLISIONS_PATH,
    VEHICLES_PATH,
    CASUALTIES_PATH,
    extract_collisions_task,
    extract_vehicles_task,
    extract_casualties_task,
    transform_collisions_task,
    validate_collisions_task,
    validate_relationships_task,
    load_datasets_task,
    DB_PATH,
)


@flow(name="Road Safety - Failure Handling Demo")
def failure_handling_demo():

    # Extract
    collisions = extract_collisions_task(COLLISIONS_PATH)
    vehicles = extract_vehicles_task(VEHICLES_PATH)
    casualties = extract_casualties_task(CASUALTIES_PATH)

    # Transform
    processed_collisions = transform_collisions_task(collisions)

    # Deliberately introduce an invalid severity code.
    test_collisions = processed_collisions.copy()
    test_collisions.loc[test_collisions.index[0], "collision_severity"] = 99

    # Validation should fail here.
    validate_collisions_task(test_collisions)

    # These tasks should never execute.
    validate_relationships_task(test_collisions, vehicles, casualties)

    load_datasets_task(test_collisions, vehicles, casualties, DB_PATH)


if __name__ == "__main__":
    failure_handling_demo()
