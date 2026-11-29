# UK Road Safety Data Engineering Pipeline

![Python CI](https://github.com/mabdalla-dev/uk-road-safety-pipeline/actions/workflows/tests.yml/badge.svg)

An end-to-end data engineering project that processes UK road safety data from the Department for Transport (DfT) using Python, pandas and PySpark.

The project extracts, transforms and validates three related STATS19 datasets covering road collisions, vehicles and casualties. It implements two complementary data processing pipelines: a pandas-based ETL pipeline that loads data into a relational SQLite database, and a PySpark pipeline that produces analytics-ready Parquet datasets.

The project processes **413,356 source records** across the three datasets and demonstrates practical data engineering concepts including ETL development, data quality validation, relational database design, SQL analysis, Spark DataFrame operations, joins, columnar storage and partitioning.

## Project Overview

This project uses the 2025 STATS19 road safety datasets published by the Department for Transport.

The datasets contain information about:

- Personal injury road collisions reported to the police.
- Vehicles involved in those collisions.
- Casualties resulting from those collisions.

The project implements two complementary pipelines.

### Pandas ETL Pipeline

The pandas pipeline:

- Extracts the three source CSV datasets.
- Transforms collision dates and categorical values.
- Performs data quality and cross-dataset relationship validation.
- Loads the datasets into relational SQLite tables.
- Enforces primary key and foreign key constraints.
- Supports SQL querying and analysis.

### PySpark Pipeline

The PySpark pipeline:

- Reads the three source CSV datasets into Spark DataFrames.
- Performs DataFrame transformations and type conversions.
- Joins collision, vehicle and casualty datasets.
- Performs cross-dataset data quality checks.
- Stores transformed datasets in Parquet format using Snappy compression.
- Creates partitioned collision data.
- Reads the stored datasets back and verifies record counts.

A root-level entry point, `run_full_pipeline.py`, executes both pipelines sequentially.

## Key Features

- Extraction of multiple CSV datasets.
- Data transformation using pandas and PySpark.
- Date and time conversion.
- Categorical value mapping.
- Explicit data quality and relationship validation.
- Primary key and foreign key enforcement.
- Relational SQLite database design.
- SQL querying and analysis.
- PySpark DataFrame transformations.
- Inner, left, right and full outer joins.
- Composite-key joins.
- Cross-dataset validation.
- Parquet storage using Snappy compression.
- Partitioned Parquet datasets.
- Partition pruning and execution plan inspection.
- Automated testing using pytest.
- Statement coverage reporting using pytest-cov.
- Continuous integration using GitHub Actions.
- A single entry point for executing both pipelines.

## Technology Stack

| Technology     | Purpose                                                           |
| -------------- | ----------------------------------------------------------------- |
| Python         | Pipeline development and orchestration                            |
| pandas         | Data extraction, transformation and validation                    |
| PySpark        | DataFrame processing and distributed data processing capabilities |
| SQLite         | Relational database storage                                       |
| SQL            | Data querying and analysis                                        |
| Parquet        | Columnar data storage                                             |
| Snappy         | Parquet compression                                               |
| pytest         | Automated testing                                                 |
| pytest-cov     | Test coverage reporting                                           |
| Java 17        | Java runtime for the local Spark environment                      |
| Git and GitHub | Version control and repository hosting                            |
| GitHub Actions | Continuous integration                                            |

## Pipeline Architecture

Both pipelines read the same raw CSV datasets and produce different outputs.

```text
                 DfT STATS19 CSV DATASETS
                  Collisions / Vehicles
                        / Casualties
                             |
                             |
                   run_full_pipeline.py
                             |
                +------------+------------+
                |                         |
                v                         v
          PANDAS PIPELINE           PYSPARK PIPELINE
                |                         |
            Extraction                Extraction
                |                         |
          Transformation            Transformation
                |                         |
            Validation                  Joins
                |                         |
             Loading                  Validation
                |                         |
                v                         v
         SQLite Database             Parquet Storage
                |                         |
                v                         v
           SQL Analysis           Partitioned Datasets
```

## 1. Pandas ETL Pipeline

The pandas pipeline is implemented in the `src/` directory.

### Extraction

The extraction module reads the three source CSV files:

- Collisions
- Vehicles
- Casualties

### Transformation

The transformation stage processes the collision dataset, including:

- Converting date columns into datetime values.
- Mapping collision severity codes to descriptive labels.
- Mapping day-of-week codes to day names.
- Mapping weather condition codes to descriptive labels.
- Mapping road surface condition codes to descriptive labels.

The vehicle and casualty datasets retain their original fields and coded values during loading.

### Validation

Collision validation includes:

- Required column checks.
- Missing and duplicate collision identifiers.
- Invalid dates.
- Invalid categorical codes.
- Invalid vehicle and casualty counts.
- Missing descriptive labels.
- Missing geographical coordinate values.

Cross-dataset relationship validation compares:

- Actual vehicle counts against declared vehicle counts.
- Actual casualty counts against declared casualty counts.

### Loading

The loading module creates and populates three relational SQLite tables.

It includes:

- Automatic SQLite column type selection.
- Primary key and foreign key constraints.
- Primary key validation before loading.
- Foreign key enforcement.
- Foreign key integrity checks.
- Database record-count verification.
- Temporary database creation followed by replacement of the existing database only after successful loading and integrity checks.

## 2. PySpark Pipeline

The integrated Spark implementation is located in:

`spark/pipelines/road_safety_spark_pipeline.py`

The pipeline uses Spark DataFrames and runs locally using:

```python
.master("local[*]")
```

### Extraction

Reads the three source CSV datasets into Spark DataFrames.

Schema inference is disabled during extraction so that source values can be explicitly cast and processed.

### Transformation

The collision dataset is prepared with selected fields and converted numeric columns.

Additional derived columns include:

- `collision_date`
- `collision_time`
- `severity_label`
- `day_name`

The vehicle and casualty datasets are prepared with selected analytical fields.

### Joins

The pipeline combines the datasets using:

- An inner join between casualties and vehicles using `collision_index` and `vehicle_reference`.
- An inner join between the resulting dataset and collision details using `collision_index`.

This produces a casualty-level analytical dataset containing information from all three source datasets.

### Cross-Dataset Validation

Five checks are performed:

1. Vehicle count mismatches.
2. Casualty count mismatches.
3. Orphan vehicle records.
4. Orphan casualty records.
5. Casualties without matching vehicles.

The pipeline stops if validation issues are detected.

### Parquet Storage

The pipeline writes five outputs using Snappy compression.

| Dataset                  | Output                              |
| ------------------------ | ----------------------------------- |
| Collisions               | `parquet/collisions/`               |
| Vehicles                 | `parquet/vehicles/`                 |
| Casualties               | `parquet/casualties/`               |
| Casualty-level analytics | `parquet/casualty_level_analytics/` |
| Partitioned collisions   | `partitioned/collisions/`           |

The collision dataset is partitioned by `collision_severity`.

After writing, the pipeline reads the Parquet datasets back and compares their record counts against the original DataFrames.

These checks verify record-count consistency rather than full row-by-row equality.

## Data Quality Results

The following results were obtained during local pipeline execution.

### Source Dataset Profile

| Dataset    |     Records |
| ---------- | ----------: |
| Collisions |     101,525 |
| Vehicles   |     183,948 |
| Casualties |     127,883 |
| **Total**  | **413,356** |

The collision dataset contained eight missing geographical coordinate values:

- Two missing easting values.
- Two missing northing values.
- Two missing longitude values.
- Two missing latitude values.

These values were retained and reported rather than automatically replaced or removed.

### Pandas Relationship Validation

The declared vehicle and casualty counts matched the actual records in the corresponding datasets.

No relationship count mismatches were detected.

### PySpark Validation

All five cross-dataset validation checks passed, with zero mismatches or orphan records.

### Parquet Verification

All five Parquet outputs passed their record-count comparisons.

| Dataset                  | Original Records | Parquet Records |
| ------------------------ | ---------------: | --------------: |
| Collisions               |          101,525 |         101,525 |
| Vehicles                 |          183,948 |         183,948 |
| Casualties               |          127,883 |         127,883 |
| Casualty-level analytics |          127,883 |         127,883 |
| Partitioned collisions   |          101,525 |         101,525 |

## Database Design

The pandas pipeline stores the three datasets in separate relational SQLite tables.

| Table        | Primary Key                             |
| ------------ | --------------------------------------- |
| `collisions` | `collision_index`                       |
| `vehicles`   | `collision_index`, `vehicle_reference`  |
| `casualties` | `collision_index`, `casualty_reference` |

Relationships:

- Each vehicle record references a collision.
- Each casualty record references a collision.
- Each casualty record references a vehicle through the composite vehicle key.

These relationships are enforced using SQLite foreign key constraints.

The generated database is stored at:

`data/processed/road_safety.db`

## SQL Analysis

SQL queries are used to explore the processed data.

Examples include:

- Identifying fatal collisions.
- Filtering collisions by speed limit.
- Analysing collisions by day of the week.
- Counting total casualties.
- Grouping collisions by speed limit.
- Joining collision, vehicle and casualty tables.
- Calculating average casualties per collision.

SQL exploration is documented in:

`notebooks/sql_exploration.py`

## PySpark Learning Exercises

The `spark/lessons/` directory contains standalone learning scripts developed while building the integrated Spark pipeline.

The exercises cover:

| Lesson | Topic                              |
| ------ | ---------------------------------- |
| 01     | Spark fundamentals and DataFrames  |
| 02     | Reading CSV datasets               |
| 03     | DataFrame operations               |
| 04     | Explicit schemas and data cleaning |
| 05     | Advanced transformations           |
| 06     | Data quality checks                |
| 06     | Spark joins                        |
| 07     | Cross-dataset validation           |
| 08     | Parquet storage                    |
| 09     | Partitioning and performance       |

The standalone exercises are kept separate from the integrated implementation in `spark/pipelines/` so that individual learning stages remain accessible and independently runnable.

## Automated Testing and Continuous Integration

The pandas source modules are tested using pytest.

The current test suite contains **38 passing automated tests**, achieving **100% statement coverage** across the `src/` modules.

Coverage includes:

- CSV extraction and file handling.
- Data transformations and mapping.
- Data validation and error handling.
- SQLite database creation and loading.
- Primary key and foreign key integrity.
- Database error handling.
- Failed database reload protection.

Run the tests:

```bash
python -m pytest -v
```

Run tests with coverage:

```bash
python -m pytest --cov=src --cov-report=term-missing
```

Generate an HTML coverage report:

```bash
python -m pytest --cov=src --cov-report=html
```

Open `htmlcov/index.html` to inspect the report.

### GitHub Actions

GitHub Actions runs the automated test suite when changes are pushed to `main` or when a pull request targets `main`.

The workflow:

- Sets up Python 3.14.
- Installs the project dependencies.
- Runs pytest with coverage reporting.
- Requires at least 100% statement coverage across the `src/` modules.

The current CI workflow tests the pandas source modules. The integrated PySpark pipeline has been validated through local end-to-end execution rather than automated Spark tests.

## Project Structure

```text
uk-road-safety-pipeline/
│
├── .github/
│   └── workflows/
│       └── tests.yml
│
├── data/
│   ├── raw/                         # Downloaded source CSV files
│   └── processed/                   # Generated database and Spark outputs
│
├── notebooks/
│   ├── day1_exploration.py
│   └── sql_exploration.py
│
├── spark/
│   ├── lessons/
│   │   ├── lesson_01_spark_basics.py
│   │   ├── lesson_02_reading_data.py
│   │   ├── lesson_03_dataframe_operations.py
│   │   ├── lesson_04_schema_cleaning.py
│   │   ├── lesson_05_transformations.py
│   │   ├── lesson_06_data_quality.py
│   │   ├── lesson_06_spark_joins.py
│   │   ├── lesson_07_cross_dataset_validation.py
│   │   ├── lesson_08_parquet_storage.py
│   │   └── lesson_09_partitioning.py
│   │
│   └── pipelines/
│       └── road_safety_spark_pipeline.py
│
├── src/
│   ├── extract.py
│   ├── transform.py
│   ├── validate.py
│   └── load.py
│
├── tests/
│   ├── test_extract.py
│   ├── test_transform.py
│   ├── test_validate.py
│   └── test_load.py
│
├── run_pipeline.py
├── run_full_pipeline.py
├── requirements.txt
├── .gitignore
└── README.md
```

## Installation and Setup

### Prerequisites

- Python 3.14.
- Java 17 for the local PySpark environment.
- Git.
- A working Hadoop/winutils configuration for local Spark operations on Windows.

### 1. Clone the repository

```bash
git clone https://github.com/mabdalla-dev/uk-road-safety-pipeline.git
cd uk-road-safety-pipeline
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it on Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
python -m pip install -r requirements.txt
```

The project dependencies are:

```text
pandas==3.1.0
pytest==9.2.0
pytest-cov==7.1.0
pyspark==4.3.0
```

### 4. Configure Java and Hadoop

Ensure Java 17 is installed and `JAVA_HOME` points to the JDK installation.

For local Spark operations on Windows, configure `HADOOP_HOME` to point to the Hadoop directory containing:

`bin/winutils.exe`

Ensure the environment variables are available in the terminal before starting Spark.

### 5. Download the datasets

Download the 2025 collision, vehicle and casualty CSV files from the Department for Transport's [Road Safety Open Data page](https://www.gov.uk/government/statistical-data-sets/road-safety-open-data).

Place the three files in:

```text
data/raw/
```

Use the following filenames:

```text
dft-road-casualty-statistics-collision-2025.csv
dft-road-casualty-statistics-vehicle-2025.csv
dft-road-casualty-statistics-casualty-2025.csv
```

### 6. Run the pipelines

Run the pandas pipeline:

```powershell
python run_pipeline.py
```

Run the integrated PySpark pipeline:

```powershell
python spark/pipelines/road_safety_spark_pipeline.py
```

Run both pipelines sequentially:

```powershell
python run_full_pipeline.py
```

The complete pipeline runs the pandas ETL first, followed by the PySpark pipeline. If either process fails, the overall execution exits with a failure status.

### 7. Run individual PySpark lessons

For example:

```powershell
python spark/lessons/lesson_01_spark_basics.py
python spark/lessons/lesson_02_reading_data.py
```

The remaining lesson scripts can be run in the same way.

### 8. Run automated tests

```powershell
python -m pytest -v
```

Run tests with coverage:

```powershell
python -m pytest --cov=src --cov-report=term-missing
```

## Data Limitations

The STATS19 dataset records personal injury collisions on public roads that are reported to the police.

It does not represent every road collision or incident. Results should therefore be interpreted within the limitations of the underlying data collection process.

## Future Improvements

Potential extensions to the project include:

- Adding automated unit and integration tests for the PySpark pipeline.
- Introducing workflow orchestration using Prefect.
- Implementing incremental data processing.
- Expanding SQL analysis with CTEs and window functions.
- Exploring cloud-based storage and processing.
- Benchmarking partitioning and Spark execution performance.

## Data Source

Department for Transport – [Road Safety Open Data](https://www.gov.uk/government/statistical-data-sets/road-safety-open-data).
