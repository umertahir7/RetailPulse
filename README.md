# RetailPulse

RetailPulse is a data engineering project built around the Brazilian E-Commerce Public Dataset by Olist.

I used Databricks and PySpark to process the raw data through Bronze, Silver, and Gold layers. The Gold datasets were then transferred to Snowflake, where I built the transformation layer using dbt. Apache Airflow was added to orchestrate the downstream dbt workflow.

## What I built

### Databricks and PySpark

The Databricks notebook handles the initial data processing.

- Loaded 9 CSV files from the Olist dataset.
- Created Bronze Delta tables with ingestion metadata.
- Cleaned and validated the data in Silver.
- Built four Gold datasets: Sales, Delivery, Products, and Customers.

### Snowflake and dbt

The Gold datasets were manually transferred to Snowflake.

In dbt, I created four staging models and four analytical marts:

- `monthly_sales`
- `category_performance`
- `delivery_performance`
- `customer_segments`

The project includes source definitions, schema tests, and a custom SQL test.

All 26 dbt data tests passed.

### Airflow

I set up Apache Airflow 3.4.1 using Docker and LocalExecutor.

The `retailpulse_dbt_pipeline` DAG has two tasks:

1. Validate the Snowflake connection using `dbt debug`.
2. Run `dbt build` after validation succeeds.

Both tasks completed successfully in a manual DAG run.

## Some numbers

- Raw CSV files: 9
- Sales records: 112,650
- Delivery records: 99,441
- Product records: 32,951
- Customer records: 96,096
- dbt models: 8
- dbt data tests passed: 26

Sales metrics:

- Product revenue: 13,591,643.70
- Freight: 2,251,909.54
- Combined value: 15,843,553.24

## How the pieces fit together

```text
Olist CSV Files
      |
      v
Databricks / PySpark
      |
      v
Bronze -> Silver -> Gold
      |
      | Manual transfer
      v
Snowflake
      |
      v
dbt Staging Models
      |
      v
dbt Analytical Marts

Airflow DAG
      |
      v
dbt debug
      |
      v
dbt build
```

The Databricks processing and Gold-to-Snowflake transfer are separate from the Airflow workflow. Airflow orchestrates Snowflake connection validation and the downstream dbt build.

## Project structure

```text
RetailPulse-Portfolio/
|
|-- databricks/
|   |-- notebooks/
|       |-- retailpulse_exploration.py
|
|-- dbt/
|   |-- models/
|   |   |-- staging/
|   |   |-- marts/
|   |-- tests/
|   |-- dbt_project.yml
|
|-- airflow/
|   |-- dags/
|   |-- dbt-profiles/
|   |-- Dockerfile
|   |-- docker-compose.yaml
|   |-- dbt-requirements.txt
|
|-- .gitignore
|-- README.md
```

## Running it

### Databricks

- Import the notebook into a Databricks workspace.
- Upload the Olist CSV files to the expected raw volume.
- Update catalog and volume references if using a different workspace.

### dbt

- Install dbt Core and the Snowflake adapter.
- Configure your Snowflake connection using the example profile in `airflow/dbt-profiles/`.
- Run `dbt debug` and `dbt build` from the dbt project directory.

### Airflow

- Install Docker Desktop and Docker Compose.
- Copy `airflow/dbt-profiles/profiles.yml.example` to `airflow/dbt-profiles/profiles.yml`.
- Update the Snowflake account, username, and role in the copied profile.
- Create `airflow/.env` with the following variables:

```env
SNOWFLAKE_PASSWORD=your_snowflake_password
FERNET_KEY=your_fernet_key
_AIRFLOW_WWW_USER_USERNAME=airflow
_AIRFLOW_WWW_USER_PASSWORD=your_airflow_password
AIRFLOW__API_AUTH__JWT_SECRET=your_random_secret
```

Generate your own Fernet key and random JWT secret. Do not commit the `.env` file.

From the `airflow` directory, run:

```bash
docker compose up -d --build
```

Open `http://localhost:8080` and trigger the `retailpulse_dbt_pipeline` DAG.

This local setup orchestrates Snowflake connection validation and the dbt build. Databricks processing and the Gold-to-Snowflake transfer are separate steps.

Use your own Databricks and Snowflake configurations. Do not commit credentials or local environment files.

## Dataset

Brazilian E-Commerce Public Dataset by Olist.

https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce