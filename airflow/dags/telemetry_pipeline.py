from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


SPARK_SUBMIT = (
    "/opt/spark/bin/spark-submit --master 'local[2]' "
    "--packages io.delta:delta-spark_2.12:3.3.2 "
    "--repositories https://repo.maven.apache.org/maven2 "
    "--conf spark.jars.ivy=/opt/spark/work-dir/ivy "
    "--conf spark.sql.shuffle.partitions=4"
)


with DAG(
    dag_id="telemetry_pipeline",
    description="Import historical telemetry and publish freeze metrics to PostgreSQL.",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=20)},
) as dag:
    bronze = BashOperator(
        task_id="bronze_parquet",
        bash_command=f"{SPARK_SUBMIT} /opt/project/lakehouse/bronze.py --parquet",
    )
    silver = BashOperator(
        task_id="validate_silver",
        bash_command=f"{SPARK_SUBMIT} /opt/project/lakehouse/silver.py",
        env={"PYTHONPATH": "/opt/silver-python", "GX_ANALYTICS_ENABLED": "false"},
        append_env=True,
    )
    gold = BashOperator(
        task_id="calculate_gold",
        bash_command=f"{SPARK_SUBMIT} /opt/project/lakehouse/gold.py",
    )
    publish = BashOperator(
        task_id="publish_postgres",
        bash_command=f"{SPARK_SUBMIT} /opt/project/reporting/publish.py",
        env={"PYTHONPATH": "/opt/reporting-python"},
        append_env=True,
    )

    bronze >> silver >> gold >> publish
