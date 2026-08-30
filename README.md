# Daily Sales Data Pipeline

A containerized Airflow + Spark pipeline that ingests sales data from multiple ecommerce sources, standardizes it into a common schema, loads it into MySQL, and exports a final daily sales dataset for downstream analysis.

## Overview

This project consolidates daily sales files from Blinkit, Zepto, Nykaa, and Myntra into one normalized dataset. The pipeline uses Apache Airflow to orchestrate Spark jobs that read raw CSV files, stage the data in MySQL, apply vendor-specific cleaning rules, and produce a unified `daily_sales` table for reporting and analysis.

The repository is designed for local development and demonstration. It runs the full stack through Docker Compose, with Airflow managing the workflow and Spark handling the data transformations.

## Architecture / Data Flow

```mermaid
flowchart LR
    A["Input CSV files<br/>input_files/*.csv"] --> B["Airflow DAG<br/>daily_sales_pipeline"]
    B --> C["Extract Job<br/>raw vendor tables"]
    C --> D["Vendor Transform Jobs<br/>blinkit / zepto / nykaa / myntra"]
    D --> E["Aggregate tables<br/>agg_vendor"]
    E --> F["Load Job<br/>daily_sales table"]
    F --> G["CSV export<br/>stage/daily_sales.csv"]

    H["MySQL<br/>ecommerce database"] --> C
    H --> D
    H --> E
    H --> F
```

### Pipeline stages

1. Ingestion: raw CSV files from the `input_files/` directory are loaded into MySQL as raw tables with names such as `raw_blinkit` and `raw_zepto`.
2. Transformation: per-vendor Spark jobs normalize field names, convert units/revenue to a common schema, and aggregate daily totals by product.
3. Consolidation: the load job unions all vendor aggregates into a single `daily_sales` table.
4. Export: Airflow executes a Python task that exports the final MySQL table to a CSV file written to `stage/daily_sales.csv`.

## Tech Stack

- Python 3.11
- Apache Airflow 2.8.1
- Apache Spark 3.5.0
- PySpark
- MySQL 8
- PostgreSQL 13 (for Airflow metadata DB)
- Docker and Docker Compose
- Java 17 (required by Spark)
- Linux-based container runtime via Docker

## Project Structure

```text
DailySalesPipeline/
├── airflow/
│   └── Dockerfile                 # Airflow image with Java and Spark installed
├── dags/
│   └── airflow_pipeline.py        # DAG definition for the daily_sales_pipeline workflow
├── input_files/                   # Raw vendor CSV sources for each marketplace
│   ├── 01-31-Jan-2026-Blinkit-Sales.csv
│   ├── 01-31-Jan-2026-Zepto.csv
│   ├── 1-31-Jan-Nykaa-online.csv
│   └── myntra-jan26.csv
├── jobs/
│   ├── common.py                  # Shared raw file paths and constants
│   ├── extract.py                 # Reads vendor CSVs into MySQL raw tables
│   ├── blinkit_trans.py           # Blinkit-specific cleaning and aggregation
│   ├── zepto_trans.py             # Zepto-specific cleaning and aggregation
│   ├── nykaa_trans.py             # Nykaa-specific cleaning and aggregation
│   ├── myntra_trans.py            # Myntra-specific cleaning and aggregation
│   ├── load.py                    # Combines vendor aggregates into daily_sales
│   ├── utils.py                   # PySpark helpers for reading/writing MySQL
│   └── ...
├── spark/
│   └── Dockerfile                 # Spark image with MySQL connector and Java
├── stage/
│   ├── README.md                  # Notes from the project stage/analysis workflow
│   └── daily_sales.csv            # Exported final dataset after workflow execution
├── airflowstartup.sh              # Convenience script to initialize Airflow and bring services up
├── docker-compose.yaml            # Multi-service container orchestration setup
├── spark-defaults.conf            # Spark config used by the cluster
├── DataAnalysisObservation.txt    # Notes from the data analysis phase
├── DatabricksDataAnalysisNotebook.ipynb  # Notebook used for exploratory analysis
├── logs/                          # Runtime logs for Airflow/Spark containers
└── .gitignore                     # Git ignores
```

## Setup & Installation

### Prerequisites

- Docker Desktop or Docker Engine
- Docker Compose
- Git

### Start the stack

From the project root:

```bash
sh airflowstartup.sh
```

The startup script performs the following:

```bash
docker compose down
docker compose up -d postgres
docker compose run --rm airflow-webserver airflow db migrate
docker compose run --rm airflow-webserver airflow users create --username admin --password admin --firstname suyog --lastname mahajan --role Admin --email suyogmahajan2111@gmail.com
docker compose up --build
```

### Access the services

- Airflow UI: http://localhost:8080
- Spark master UI: http://localhost:8081
- Spark history server: http://localhost:18080
- MySQL: localhost:3308

## Usage

### Trigger the pipeline

1. Open the Airflow UI at http://localhost:8080.
2. Log in with the admin user created by the startup script.
3. Find the DAG named `daily_sales_pipeline`.
4. Trigger it manually from the Airflow UI.

### Pipeline execution flow

The DAG defined in `dags/airflow_pipeline.py` runs the following task sequence:

```text
extract -> [transform_blinkit, transform_zepto, transform_nykaa, transform_myntra] -> load_daily_sales -> export_csv
```

### View the exported dataset

After the DAG completes, the export job writes the final table to a CSV in the project `stage/` folder:

```text
stage/daily_sales.csv
```

The MySQL database used by the workflow is `ecommerce`, and the exported table is `daily_sales`.

## Configuration

### Docker and service configuration

The stack is configured in `docker-compose.yaml` and defines the following runtime services:

- `postgres` for Airflow metadata
- `airflow-webserver` for the Airflow UI and scheduler API
- `airflow-scheduler` for DAG scheduling
- `spark-master`, `spark-worker`, and `spark-history-server`
- `mysql` for raw and cleaned warehouse tables

### Airflow connection

The DAG uses the Spark connection ID `spark_default` and expects the Spark cluster to be reachable in the Docker network. This is configured in the Airflow UI and is referenced by the `SparkSubmitOperator` tasks in `dags/airflow_pipeline.py`.

### MySQL

The database connection is configured in `jobs/utils.py` and points to:

- Host: `mysql-db`
- Database: `ecommerce`
- User: `root`
- Password: `root`

For local access from the host machine, Docker exposes MySQL on port `3308` and uses the same credentials:

- Host: `localhost`
- Port: `3308`
- User: `root`
- Password: `root`
- Database: `ecommerce`

> Credentials are hardcoded in the current repo and should be moved to environment variables or a secrets manager before this project is treated as production-grade infrastructure.

## Known Limitations / Roadmap

This project is functional for local orchestration and experimentation, but there are a few areas that would need improvement before broader use:

1. Secrets and credentials are embedded directly in the code and Docker configuration rather than managed with environment variables or a secret store.
2. Schema handling is minimal; the project writes tables with overwrite semantics and does not include a schema migration or data quality framework.
3. There is no automated testing pipeline or CI validation for Spark job correctness, making regression detection more manual.
4. The repo includes analysis materials and a notebook, but no formal production deployment or monitoring strategy is defined yet.

These are good candidates for a next iteration focused on operational reliability, configuration management, and data quality validation.

## Notes from the repository

The repository includes analysis artifacts and operational notes that help explain the intended project flow:

- `DataAnalysisObservation.txt` documents observations from the data analysis phase.
- `DatabricksDataAnalysisNotebook.ipynb` contains exploratory analysis for the sales data.
- `stage/README.md` includes setup guidance and notes about the output table and CSV export.

These files help explain the project intent, but the source-of-truth implementation remains the Docker, Airflow, and Spark job configuration in this repo.
