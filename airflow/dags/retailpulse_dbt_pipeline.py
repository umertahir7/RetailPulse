
from datetime import datetime, timedelta
import subprocess

from airflow.sdk import dag, task


DBT_PROJECT_DIR = "/opt/airflow/dbt/retailpulse"
DBT_PROFILES_DIR = "/opt/airflow/dbt-profiles"
DBT_EXECUTABLE = "/opt/dbt-venv/bin/dbt"


def run_dbt_command(command):
    subprocess.run(
        [
            DBT_EXECUTABLE,
            command,
            "--project-dir",
            DBT_PROJECT_DIR,
            "--profiles-dir",
            DBT_PROFILES_DIR,
        ],
        cwd=DBT_PROJECT_DIR,
        check=True,
    )


@dag(
    dag_id="retailpulse_dbt_pipeline",
    description="Validate Snowflake and build RetailPulse dbt models",
    start_date=datetime(2026, 12, 16),
    schedule=None,
    catchup=False,
    tags=["retailpulse", "dbt", "snowflake"],
)
def retailpulse_dbt_pipeline():

    @task(
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=30),
    )
    def validate_snowflake_connection():
        print("Validating dbt and Snowflake connection...")
        run_dbt_command("debug")
        print("Snowflake connection validation successful.")

    @task(
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(minutes=30),
    )
    def build_retailpulse_models():
        print("Starting RetailPulse dbt build...")
        run_dbt_command("build")
        print("RetailPulse dbt build completed successfully.")

    connection_check = validate_snowflake_connection()
    dbt_build = build_retailpulse_models()

    connection_check >> dbt_build


retailpulse_dbt_pipeline()
