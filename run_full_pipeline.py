import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent

PANDAS_PIPELINE = PROJECT_ROOT / "run_pipeline.py"
SPARK_PIPELINE = PROJECT_ROOT / "spark" / "pipelines" / "road_safety_spark_pipeline.py"


def main():
    print("\n========================================")
    print("          UK ROAD SAFETY PIPELINE")
    print("========================================")

    try:
        print("\nStarting Pandas ETL...", flush=True)

        subprocess.run(
            [sys.executable, str(PANDAS_PIPELINE)],
            check=True,
        )

        print("\nPandas ETL completed successfully.")

        print("\nStarting PySpark pipeline...", flush=True)

        subprocess.run(
            [sys.executable, str(SPARK_PIPELINE)],
            check=True,
        )

        print("\nPySpark pipeline completed successfully.")
        print("\nFULL PIPELINE COMPLETED SUCCESSFULLY.")

    except subprocess.CalledProcessError as error:
        print(f"\nPIPELINE FAILED. Exit code: {error.returncode}")
        sys.exit(1)


if __name__ == "__main__":
    main()
