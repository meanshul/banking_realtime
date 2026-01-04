from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "airflow",
    "depends_on_past": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="SCD2_snapshots",
    default_args=default_args,
    description="Run dbt snapshots for SCD2",
    schedule_interval="@daily",     # or "@hourly" depending on your needs
    start_date=datetime(2025, 9, 1),
    catchup=False,
    tags=["dbt", "snapshots"],
) as dag:

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="cd /opt/airflow/banking_dbt && dbt snapshot --profiles-dir /home/airflow/.dbt"
        )
    dbt_run_dimensions = BashOperator(
        task_id="dbt_run_dimensions",
        bash_command="cd /opt/airflow/banking_dbt && dbt run --select dimensions --profiles-dir /home/airflow/.dbt"
    )
    dbt_run_facts = BashOperator(
        task_id="dbt_run_facts",
        bash_command="cd /opt/airflow/banking_dbt && dbt run --select facts --profiles-dir /home/airflow/.dbt"
    )


    dbt_snapshot >> [dbt_run_dimensions, dbt_run_facts]