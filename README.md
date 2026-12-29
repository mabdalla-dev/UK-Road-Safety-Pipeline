# UK Road Safety Data Engineering Pipeline

![Docker build and test](https://github.com/mabdalla-dev/UK-Road-Safety-Pipeline/actions/workflows/docker-build-push.yml/badge.svg)

An end-to-end data engineering project built around the UK Department for Transport's 2025 STATS19 road safety datasets. The project combines Python, pandas, SQLite, PySpark and Azure services to ingest, transform, validate and store related collision, vehicle and casualty data.

The source datasets contain **413,356 records** in total:

| Dataset    |     Records |
| ---------- | ----------: |
| Collisions |     101,525 |
| Vehicles   |     183,948 |
| Casualties |     127,883 |
| **Total**  | **413,356** |

The repository contains local development pipelines as well as an Azure-hosted processing workflow. The cloud workflow stores source data in Azure Data Lake Storage Gen2, creates Silver Parquet datasets with a Python/pandas ETL step, and uses a PySpark job running in Azure Container Apps Jobs to produce and verify Gold datasets.

## Project highlights

- Built Python/pandas ETL workflows for extraction, transformation, validation and SQLite loading.
- Processed three related STATS19 datasets and checked their record relationships.
- Orchestrated the local pandas ETL pipeline using Prefect 3, with task dependencies, retries, structured logging and failure handling.
- Developed local PySpark processing using DataFrames, joins, Parquet and partitioning.
- Implemented an Azure Data Lake Storage Gen2 Bronze/Silver/Gold layout.
- Built an Azure PySpark pipeline that reads Silver data, performs five cross-dataset checks and writes five Gold outputs.
- Ran the cloud PySpark job in Azure Container Apps Jobs using a system-assigned managed identity.
- Built a custom Hadoop token provider for Azure Container Apps managed-identity authentication.
- Defined Azure infrastructure using Bicep.
- Used GitHub Actions for automated tests, Docker image publishing and OIDC-based Azure deployment.
- Added Azure Monitor / Log Analytics diagnostics and a failed-storage-request alert.

## Architecture

### End-to-end cloud workflow

```mermaid
flowchart TD
    A[DfT STATS19 2025 CSV files] --> B[Azure Data Lake Storage Gen2 - Bronze]
    B --> C[Python and pandas Azure ETL]
    C --> D[Silver - Parquet datasets]
    D --> E[Azure Container Apps Job]
    E --> F[PySpark transformations and joins]
    F --> G[Five cross-dataset validation checks]
    G --> H[Gold - analytical Parquet datasets]
    H --> I[Read-back record-count verification]

    J[GitHub Actions] --> K[Build and test Docker image]
    K --> L[GitHub Container Registry]
    J --> M[OIDC authentication to Azure]
    M --> N[Bicep infrastructure deployment]
    L --> E
```

### Data lake layout

The ADLS Gen2 filesystem uses a medallion-style layout:

```text
road-safety/
├── Bronze/
│   ├── accidents/
│   │   └── collisions_2025.csv
│   ├── vehicles/
│   │   └── vehicles_2025.csv
│   └── casualties/
│       └── casualties_2025.csv
├── Silver/
│   ├── accidents/
│   ├── vehicles/
│   └── casualties/
├── Gold/
│   ├── collisions/
│   ├── vehicles/
│   ├── casualties/
│   ├── analytics/
│   └── partitioned_collisions/
└── reference/
    └── road_safety_data_guide.xlsx
```

- **Bronze** stores the source CSV files and reference data.
- **Silver** stores Parquet datasets produced by the Azure pandas ETL step.
- **Gold** stores the analytical datasets produced by the Azure PySpark job.

## Processing pipelines

### 1. Local pandas ETL and SQLite

The local pandas pipeline is implemented in `src/` and orchestrated by `run_pipeline.py`.

It extracts the collision, vehicle and casualty CSV files, applies the existing collision transformation and validation logic, checks relationships between the datasets, and loads the data into relational SQLite tables. The vehicle and casualty source fields retain their original coded values in this pipeline.

The SQLite load includes primary-key and foreign-key constraints, integrity checks and record-count verification. The database is written to `data/processed/road_safety.db`.

Run it with:

```powershell
python run_pipeline.py
```

#### Prefect workflow orchestration

The project includes a Prefect 3 orchestration layer for managing the Pandas ETL pipeline.

Rather than replacing the existing ETL functions, Prefect coordinates their execution through individual tasks and a central flow.

### Workflow architecture

The workflow consists of seven tasks:

1. Extract collisions.
2. Extract vehicles.
3. Extract casualties.
4. Transform collision data.
5. Validate collision data quality.
6. Validate relationships between collisions, vehicles and casualties.
7. Load validated datasets into SQLite.

### Features

- Task-based orchestration using Prefect flows and tasks.
- Explicit dependencies between extraction, transformation, validation and loading stages.
- Configurable task retries, demonstrated using a simulated temporary failure.
- Structured execution logging with record counts and validation results.
- Automatic failure propagation when critical data-quality checks fail.
- Prefect dashboard for inspecting flow runs, task states, logs and execution durations.
- Reuse of existing ETL functions rather than duplicating transformation and validation logic.

### Running the orchestration

Install project dependencies:

```bash
pip install -r requirements.txt
```

Start the local Prefect server:

```bash
prefect server start
```

Configure the local Prefect API endpoint:

```bash
prefect config set PREFECT_API_URL="http://127.0.0.1:4200/api"
```

Run the pipeline from the project root:

```bash
python -m orchestration.prefect_local_pipeline
```

Open the dashboard:

```text
http://127.0.0.1:4200
```

### Failure and retry demonstrations

The repository also includes standalone demonstrations of Prefect's retry and failure-handling behaviour:

```bash
python -m orchestration.retry_demo
```

```bash
python -m orchestration.failure_demo
```

The failure demonstration introduces an invalid severity code and confirms that validation failure prevents downstream database loading.

### Testing

Run the unit tests:

```bash
python -m pytest --cov=src --cov-report=term-missing
```

The current test suite contains 39 passing tests, with 100% statement coverage across the core Pandas ETL modules.

### 2. Local PySpark pipeline

The local integrated Spark pipeline is located at:

`spark/pipelines/road_safety_spark_pipeline.py`

It reads the source CSV datasets into Spark DataFrames, prepares analytical fields, joins collision, vehicle and casualty data, runs cross-dataset validation, and writes Parquet outputs. The collision output is also partitioned by collision severity.

The local pipeline uses Spark local mode (`local[*]`). It is useful for development and validation, but it is not a multi-node Spark cluster.

Run it with:

```powershell
python spark/pipelines/road_safety_spark_pipeline.py
```

Run the local pandas and Spark pipelines sequentially with:

```powershell
python run_full_pipeline.py
```

### 3. Azure pandas ETL: Bronze to Silver

`run_azure_pipeline.py` runs the Azure ingestion and pandas ETL workflow. It authenticates locally through Azure CLI credentials, reads the three source datasets from ADLS Gen2 Bronze, applies the collision transformation and validation logic, checks vehicle and casualty relationships, and writes Parquet datasets to Silver.

The Azure pandas workflow currently applies the existing transformation logic to collisions. Vehicle and casualty datasets are extracted and written to Silver without claiming additional enrichment transformations for those two datasets; they are included in the relationship checks.

After signing in with the Azure CLI and ensuring the required data permissions are assigned, run:

```powershell
az login
python run_azure_pipeline.py
```

### 4. Azure PySpark: Silver to Gold

The cloud Spark entry point is:

`spark/pipelines/azure_road_safety_spark_pipeline.py`

The pipeline runs as an Azure Container Apps Job. It reads the Silver Parquet datasets from ADLS Gen2, transforms the datasets, creates casualty-level analytics, performs five cross-dataset checks, writes five Gold datasets and reads each output back to verify its record count.

The five validation checks are:

1. Vehicle count mismatches.
2. Casualty count mismatches.
3. Orphan vehicle records.
4. Orphan casualty records.
5. Casualties without matching vehicles.

The Azure job uses a **system-assigned managed identity** for storage authentication. The custom Hadoop token provider is implemented in `spark/java/` and packaged in `spark/jars/roadsafety-managed-identity-provider.jar`. Local development can use service-principal environment variables instead; credentials must not be committed to the repository.

The current Container Apps Job runs Spark in a single container using `local[*]`. This is a cloud-hosted Spark execution, not a distributed multi-node Spark cluster.

To start the deployed job manually (replace the example resource group if your deployment uses another one):

```powershell
az containerapp job start `
  --name job-road-safety-spark `
  --resource-group rg-road-safety-dev
```

The job execution status can be checked with:

```powershell
az containerapp job execution list `
  --name job-road-safety-spark `
  --resource-group rg-road-safety-dev `
  --output table
```

## Verified data quality and cloud execution

### Source data profile

The source data contains 413,356 records across the three datasets. The collision dataset includes eight missing geographical coordinate values: two each in easting, northing, longitude and latitude. These values were retained and reported rather than automatically imputed or removed.

### Azure PySpark validation

A successful Azure Container Apps Job execution read the following Silver data:

| Dataset    | Records read |
| ---------- | -----------: |
| Collisions |      101,525 |
| Vehicles   |      183,948 |
| Casualties |      127,883 |

All five relationship checks passed, with zero mismatches or orphan records.

### Gold output verification

The Azure Spark job wrote each Gold output, read it back from ADLS Gen2 and confirmed that the stored record count matched the input DataFrame count:

| Gold dataset           | Expected records | Verified records | Result |
| ---------------------- | ---------------: | ---------------: | ------ |
| Collisions             |          101,525 |          101,525 | PASS   |
| Vehicles               |          183,948 |          183,948 | PASS   |
| Casualties             |          127,883 |          127,883 | PASS   |
| Analytics              |          127,883 |          127,883 | PASS   |
| Partitioned collisions |          101,525 |          101,525 | PASS   |

These checks establish record-count consistency after writing; they are not a full row-by-row comparison or a formal proof of business correctness.

## Technology stack

| Technology / service                  | Role in the project                                                                |
| ------------------------------------- | ---------------------------------------------------------------------------------- | ---------- |
| Python                                | Pipeline development and orchestration                                             |
| pandas                                | Local and Azure ETL, tabular                                                       |
| Prefect 3                             | Python workflow orchestration, task dependencies, retries and execution monitoring | validation |
| PySpark                               | DataFrame transformations, joins and analytical processing                         |
| SQLite and SQL                        | Relational storage and querying in the local pipeline                              |
| Apache Parquet                        | Columnar storage for Silver and Gold datasets                                      |
| Azure Data Lake Storage Gen2          | Bronze, Silver and Gold data lake                                                  |
| Azure Container Apps Jobs             | Execution environment for the Azure PySpark job                                    |
| Microsoft Entra ID / managed identity | Passwordless authentication from the Container Apps Job to Azure Storage           |
| Java                                  | Runtime and custom Hadoop managed-identity token provider                          |
| Docker                                | Container packaging for the Spark workload                                         |
| GitHub Container Registry             | Storage for versioned container images                                             |
| Bicep                                 | Azure infrastructure as code                                                       |
| Azure Monitor / Log Analytics         | Storage diagnostics, container logs and alerting                                   |
| GitHub Actions                        | Automated tests, image build/push and Azure deployment workflows                   |
| pytest / pytest-cov                   | Automated testing and coverage reporting                                           |
| Git and GitHub                        | Source control and collaboration                                                   |

## Infrastructure as code and CI/CD

### Bicep

The main deployment template is `infrastructure/bicep/main.bicep`. It composes the managed core infrastructure and compute modules.

The Bicep templates define or configure:

- Azure Storage with hierarchical namespace enabled and a private data container.
- Bronze/Silver/Gold storage locations and the data lake filesystem.
- A Log Analytics workspace and Storage diagnostic settings.
- A scheduled query alert for failed Storage requests.
- An Azure Container Apps Job with a system-assigned identity and a GHCR image reference.

The Container Apps managed environment is referenced as an existing resource by the compute module. It must exist before the compute deployment can complete.

### GitHub Actions

The repository uses GitHub Actions for the build and deployment workflow:

- `docker-build-push.yml` runs the automated test suite before building and publishing the Docker image to GitHub Container Registry. It publishes a `latest` tag and a commit-specific tag.
- `azure-infrastructure-deploy.yml` supports an infrastructure preview and a confirmed deployment using Bicep and Azure OIDC authentication. It can deploy a selected image tag to the Container Apps Job.
- `azure-oidc-test.yml` verifies GitHub-to-Azure OIDC authentication and the deployment permissions using an Azure deployment preview.

The Azure deployment workflow uses GitHub repository secrets for the Azure application, tenant and subscription identifiers, plus a GHCR pull token. Do not store client secrets, registry tokens or other credentials in source control. The Container Apps workload uses managed identity for runtime access to ADLS Gen2 rather than embedding Azure credentials in the image.

## Local development setup

### Prerequisites

- Python 3.14 (or the version pinned by the project environment).
- Git.
- A compatible Java runtime for local PySpark execution.
- Hadoop/Winutils configuration may also be required for local Spark on Windows, depending on the local environment.
- Azure CLI for running the Azure pandas pipeline locally.

The Docker image installs its own Java runtime for the containerised Spark workload.

### 1. Clone the repository

```powershell
git clone https://github.com/mabdalla-dev/UK-Road-Safety-Pipeline.git
cd UK-Road-Safety-Pipeline
```

### 2. Create and activate a virtual environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python -m pip install -r requirements.txt
```

### 4. Download the STATS19 datasets

Download the 2025 collision, vehicle and casualty CSV files from the Department for Transport's [Road Safety Open Data page](https://www.gov.uk/government/statistical-data-sets/road-safety-open-data).

Place the files in `data/raw/` using these filenames:

```text
dft-road-casualty-statistics-collision-2025.csv
dft-road-casualty-statistics-vehicle-2025.csv
dft-road-casualty-statistics-casualty-2025.csv
```

### 5. Run tests

```powershell
python -m pytest -v
```

Run coverage reporting with:

```powershell
python -m pytest --cov=src --cov-report=term-missing
```

### 6. Run the local pipelines

```powershell
# pandas ETL and SQLite
python run_pipeline.py

# local PySpark pipeline
python spark/pipelines/road_safety_spark_pipeline.py

# both local pipelines in sequence
python run_full_pipeline.py
```

## Repository structure

```text
UK-Road-Safety-Pipeline/
├── .github/
│   └── workflows/
│       ├── docker-build-push.yml
│       ├── azure-infrastructure-deploy.yml
│       └── azure-oidc-test.yml
├── infrastructure/
│   └── bicep/
│       ├── main.bicep
│       ├── main-managed.bicep
│       ├── main-protected.bicep
│       └── compute.bicep
├── notebooks/
│   ├── day1_exploration.py
│   └── sql_exploration.py
├── orchestration/
│   ├── lesson_01_first_flow.py
│   ├── prefect_local_pipeline.py
│   ├── retry_demo.py
│   └── failure_demo.py
├── spark/
│   ├── java/
│   │   └── com/mabdalla/roadsafety/auth/
│   │       └── ContainerAppsManagedIdentityTokenProvider.java
│   ├── jars/
│   │   └── roadsafety-managed-identity-provider.jar
│   ├── lessons/
│   └── pipelines/
│       ├── road_safety_spark_pipeline.py
│       └── azure_road_safety_spark_pipeline.py
├── src/
│   ├── extract.py
│   ├── transform.py
│   ├── validate.py
│   ├── load.py
│   └── adls.py
├── tests/
├── data/
├── Dockerfile
├── .dockerignore
├── run_pipeline.py
├── run_full_pipeline.py
├── run_azure_pipeline.py
├── requirements.txt
└── README.md
```

Generated datasets, local databases, virtual environments, secrets and other runtime files should not be committed to source control.

## Data limitations

The STATS19 dataset records personal-injury road collisions on public roads that are reported to the police. It does not represent every road collision or incident. Findings should therefore be interpreted within the limitations of the underlying data collection process.

## Future improvements

Potential extensions include:

- Add automated unit and integration tests for the Azure PySpark pipeline.
- Add incremental processing and repeatable handling of new annual STATS19 releases.
- Extend the Gold layer with additional analytical aggregates and documented business definitions.
- Benchmark Spark transformations, output partitioning and container resource settings.
- Add a dashboard or reporting layer over the Gold datasets.

## Data source

Department for Transport – [Road Safety Open Data](https://www.gov.uk/government/statistical-data-sets/road-safety-open-data).
