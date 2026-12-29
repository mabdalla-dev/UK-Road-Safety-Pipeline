from prefect import task, flow, get_run_logger

attempts = {"count": 0}


@task(name="Simulate temporary failure", retries=2, retry_delay_seconds=3)
def unreliable_task():

    logger = get_run_logger()

    attempts["count"] += 1

    logger.info("Attempt number: %s", attempts["count"])

    if attempts["count"] == 1:
        raise RuntimeError("Simulated temporary failure")

    logger.info("Operation recovered successfully")

    return "SUCCESS"


@flow(name="Retry demonstration")
def retry_demo_flow():

    result = unreliable_task()

    return result


if __name__ == "__main__":
    print(retry_demo_flow())
