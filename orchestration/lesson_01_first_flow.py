from prefect import flow, task


@task
def extract_data():
    return [10, 20, 30, 40, 50]


@task
def transform_data(data):
    return [value * 2 for value in data]


@task
def validate_data(data):
    for value in data:
        if value <= 0:
            raise ValueError("Invalid data: non-positive value detected")

        record_count = len(data)
        total = sum(data)

        return {
            "record_count ": record_count,
            "total": total,
            "validation_status": "PASSED",
        }


@flow
def prefect_fundamentals_flow():
    raw_data = extract_data()
    transformed_data = transform_data(raw_data)

    return validate_data(transformed_data)


if __name__ == "__main__":
    result = prefect_fundamentals_flow()
    print(result)
