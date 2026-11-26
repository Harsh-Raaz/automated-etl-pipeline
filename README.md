# Automated ETL Pipeline

An automated ETL (Extract, Transform, Load) pipeline built using Python, Pandas, PostgreSQL, and Apache Airflow. The project extracts data from CSV files and REST APIs, cleans and transforms the data, and loads sales records into a PostgreSQL database.

## Features

- Extract data from CSV files and REST APIs.
- Transform and clean data using Pandas.
- Handle missing values, duplicates, invalid records, and date formats.
- Load cleaned sales data into PostgreSQL.
- Use SQL upsert operations to prevent duplicate order records.
- Implement logging and exception handling.
- Automate pipeline execution using Apache Airflow.
- Configure daily scheduling and automatic retries.

## Architecture

```text
CSV File + REST API
        |
        v
   Extract Data
        |
        v
 data/intermediate/
        |
        v
  Transform Data
        |
        v
  data/processed/
        |
        v
    Load Data
        |
        v
   PostgreSQL
```

Apache Airflow orchestrates the three stages:

`Extract → Transform → Load`

## Technologies Used

- Python 3.12
- Pandas
- PostgreSQL
- SQLAlchemy
- Apache Airflow 3.4
- REST API
- Requests
- Python Logging

## Project Structure

```text
automated-etl-pipeline/
├── data/
│   ├── raw/
│   ├── intermediate/
│   └── processed/
├── src/
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   └── main.py
├── config/
├── logs/
├── .env
├── .gitignore
├── README.md
└── requirements.txt
```

## Installation and Setup

### 1. Clone the repository

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd automated-etl-pipeline
```

### 2. Create a virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

Create a `.env` file in the project root:

```env
DB_HOST=localhost
DB_PORT=5432
DB_NAME=etl_database
DB_USER=etl_user
DB_PASSWORD=your_password

RAW_CSV_PATH=data/raw/sales.csv
PROCESSED_CSV_PATH=data/processed/sales_cleaned.csv

SALES_API_URL=https://jsonplaceholder.typicode.com/posts

LOG_FILE_PATH=logs/etl_pipeline.log
```

Use your own PostgreSQL credentials.

### 5. Create PostgreSQL database

Create the database and user configured in `.env` before running the pipeline.

## Running the Pipeline

### Run the complete pipeline manually

```bash
python -m src.main
```

### Run individual stages

```bash
python -c "from src.extract import run_extraction, save_extracted_data; data = run_extraction(); save_extracted_data(data)"
```

```bash
python -c "from src.transform import transform_intermediate_data; transform_intermediate_data()"
```

```bash
python -c "from src.load import load_intermediate_data; load_intermediate_data()"
```

## Apache Airflow Automation

The project uses Apache Airflow to orchestrate the ETL workflow.

The DAG contains three sequential tasks:

1. `extract_data`
2. `transform_data`
3. `load_data`

Configuration:

- Schedule: Daily
- Retries: 2
- Retry delay: 2 minutes
- Catchup: Disabled

Start Airflow using its configured environment and trigger the DAG from the Airflow UI or CLI.

## Logging and Error Handling

The pipeline maintains logs for extraction, transformation, and loading operations.

Logs are stored in:

```text
logs/etl_pipeline.log
```

Exceptions are logged and raised so Airflow can detect task failures and retry them.

## Database

Sales records are loaded into the PostgreSQL `sales` table.

The table uses `order_id` as its primary key. Existing records are updated using an SQL `ON CONFLICT` operation.

## Data Sources

- Local CSV sales dataset.
- JSONPlaceholder Posts API (sample API data).

Note: API records are extracted and transformed separately. The current PostgreSQL loading stage loads sales records only.

## Future Improvements

- Load API records into a separate PostgreSQL table.
- Add data quality validation reports.
- Add pipeline monitoring and notifications.
- Deploy the pipeline on a cloud-based Airflow environment.

## Author

Harsh Raj
