# IoT Device Telemetry Analytics

An end-to-end data engineering project built using **Python, PySpark and Spark SQL** to process and analyse IoT device telemetry data.

The project takes raw device readings, cleans and validates them, handles duplicate records, identifies abnormal readings and generates datasets that can be used to monitor device health and site-level operations.

I built the pipeline using a Bronze, Silver and Gold architecture, with automated tests to check data quality and verify the generated reports.

## Tech Stack

- **Python 3.15** – Pipeline development
- **PySpark 4.3.0** – Data processing and transformations
- **Spark SQL** – Analytical queries and reporting
- **Pytest 9.2.0** – Pipeline testing
- **Parquet / CSV** – Data storage
- **Java 17** – Runtime for Spark

## Project Structure

```text
iot_device_telemetry_project/
│
├── data/
│   └── raw/
│       └── telemetry.csv
│
├── src/
│   ├── __init__.py
│   ├── pipeline.py
│   ├── gold.py
│   ├── quality.py
│   └── utils.py
│
├── sql/
│   └── analytics_queries.sql
│
├── tests/
│   └── test_rules.py
│
├── output/
│   ├── bronze/
│   ├── silver/
│   │   ├── valid/
│   │   ├── rejected/
│   │   └── duplicates/
│   │
│   ├── gold/
│   │   ├── hourly_device_metrics/
│   │   ├── site_summary/
│   │   ├── anomaly_events/
│   │   └── device_health/
│   │
│   └── reports/
│       ├── devices_needing_review/
│       ├── anomalies_by_site/
│       ├── hourly_temperature/
│       └── site_daily_summary/
│
├── README.md
├── requirements.txt
└── .gitignore
```

## How the pipeline works

The pipeline is divided into three stages.

### 1. Bronze – Data Ingestion

The pipeline starts by reading the raw telemetry CSV file using PySpark.

An ingestion timestamp (`_ingested_at`) is added to track when the records enter the pipeline. The ingested data is then stored in Parquet format.

Output: `output/bronze/`

### 2. Silver – Cleaning and Validation

This stage prepares the raw data for further processing.

The main transformations include:

- Converting columns into appropriate data types.
- Removing unnecessary whitespace from string fields.
- Standardising device status values.
- Validating required fields and numerical ranges.
- Separating valid and rejected records.
- Identifying duplicate event IDs using `row_number()` and window functions.

The validation rules cover missing IDs, invalid timestamps, temperature, battery percentage, signal strength, site and device status.

For duplicate records, the earliest event timestamp is retained and the remaining records are stored separately.

The Silver layer produces three datasets:

- `valid/`
- `rejected/`
- `duplicates/`

All three are stored under `output/silver/`.

### 3. Data Quality Checks

After cleaning, the pipeline performs a record-count reconciliation to ensure that records are accounted for correctly.

The expected relationship is:

```text
Raw Records = Valid Records + Rejected Records + Duplicate Records
```

If the counts do not match, the pipeline raises an error instead of continuing silently.

### 4. Gold – Analytical Datasets

Once the data is cleaned and validated, the Gold layer generates four datasets.

**Hourly Device Metrics**

Aggregates device readings by date, hour, site and device.

Includes event count, average and maximum temperature, battery statistics, signal strength and anomaly count.

**Site Summary**

Provides daily metrics for each site, including total events, active devices, anomalies, average temperature and average battery percentage.

**Anomaly Events**

Stores individual telemetry records that cross the defined thresholds:

- Temperature >= 80°C
- Battery percentage <= 15%
- Signal strength <= -100

Each detected anomaly also has a reason associated with it.

**Device Health**

Calculates device-level metrics and assigns a health status.

The classification follows these rules:

| Status | Conditions |
|---|---|
| Critical | Minimum battery <= 10%, maximum temperature >= 90°C, or average signal strength <= -110 |
| Warning | Minimum battery <= 20%, maximum temperature >= 80°C, average signal strength <= -100, or at least one anomaly |
| Healthy | Does not meet either condition |

Critical conditions take priority over Warning conditions.

All four datasets are stored under `output/gold/`.

## Spark SQL Reports

I also added a separate SQL file (`sql/analytics_queries.sql`) to perform analysis on the Gold datasets.

The pipeline registers the Gold DataFrames as temporary SQL views and executes the queries using `spark.sql()`.

Four reports are generated:

| Report | What it shows |
|---|---|
| Devices Needing Review | Devices classified as Warning or Critical |
| Anomalies by Site | Number of anomaly events at each site |
| Hourly Temperature | Average temperature by hour and site |
| Site Daily Summary | Daily operational metrics for each site |

The hourly temperature report uses an event-weighted average rather than simply averaging the device-level averages.

The reports are saved as CSV files under `output/reports/`.

## Running the Project

The project was developed and tested on Windows using PowerShell.

### Prerequisites

- Python 3.15
- Java 17
- Windows PowerShell

### 1. Navigate to the project directory

```powershell
cd D:\CODE\spark\iot_device_telemetry_project
```

### 2. Create a virtual environment

```powershell
python -m venv .venv
```

### 3. Activate the environment

```powershell
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks script execution:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
```

### 4. Install dependencies

```powershell
python -m pip install -r requirements.txt
```

### 5. Check Java installation

```powershell
java -version
```

Make sure Java 17 is installed and `JAVA_HOME` is configured correctly.

### 6. Run the pipeline

From the project root:

```powershell
python src/pipeline.py
```

This runs the complete pipeline, from raw data ingestion to the generation of analytical reports.

### 7. Run automated tests

```powershell
python -m pytest -v
```

Run the pipeline before running the tests, as the tests validate the generated datasets and reports.

## Results

The pipeline was successfully executed on the supplied telemetry dataset.

**Data processing results:**

| Metric | Records |
|---|---:|
| Raw records | 220 |
| Valid records | 202 |
| Rejected records | 17 |
| Duplicate records | 1 |

All records were accounted for:

```text
220 = 202 + 17 + 1
```

**Testing results:**

- Total test cases: 9
- Passed: 9
- Failed: 0

The tests cover data reconciliation, duplicate handling, validation rules, anomaly detection, Gold datasets and all four SQL reports.

## What I Worked With

Through this project, I worked on:

- Building a complete batch data processing pipeline.
- Implementing Bronze, Silver and Gold layers.
- Working with PySpark DataFrames and window functions.
- Handling missing, invalid and duplicate records.
- Implementing data quality checks and record reconciliation.
- Creating analytical datasets and anomaly detection logic.
- Using Spark SQL for reporting.
- Writing automated tests using Pytest.
- Working with Parquet and CSV storage.

## Future Scope

Some improvements that could be added later include incremental ingestion, pipeline scheduling, logging and monitoring, and cloud deployment.

These are not currently part of the project.

---

**Project:** IoT Device Telemetry Analytics  
**Built with:** Python, PySpark, Spark SQL and Pytest