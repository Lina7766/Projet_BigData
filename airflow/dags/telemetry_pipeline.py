from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


SPARK_SUBMIT = (
    "/opt/spark/bin/spark-submit --master 'local[2]' "
    "--conf spark.sql.shuffle.partitions=4"
)
DELTA_PACKAGE = "io.delta:delta-spark_2.12:3.3.2"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"
DELTA_SUBMIT = (
    f"{SPARK_SUBMIT} "
    "--repositories https://repo.maven.apache.org/maven2 "
    "--conf spark.jars.ivy=/opt/spark/work-dir/ivy"
)
START_DATE = datetime(2025, 1, 1, tzinfo=timezone.utc)
DEFAULT_ARGS = {"retries": 1, "retry_delay": timedelta(seconds=20)}


with DAG(
    dag_id="telemetry_pipeline",
    description="Import Parquet and available Kafka telemetry and publish freeze metrics.",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
) as dag:
    parquet = BashOperator(
        task_id="bronze_parquet",
        bash_command=f"{DELTA_SUBMIT} --packages {DELTA_PACKAGE} /opt/project/lakehouse/bronze.py --parquet",
    )
    kafka = BashOperator(
        task_id="bronze_kafka",
        bash_command=(
            f"{DELTA_SUBMIT} --packages {DELTA_PACKAGE},{KAFKA_PACKAGE} "
            "/opt/project/lakehouse/bronze.py --available-now"
        ),
    )
    silver = BashOperator(
        task_id="validate_silver",
        bash_command=f"{DELTA_SUBMIT} --packages {DELTA_PACKAGE} /opt/project/lakehouse/silver.py",
        env={"PYTHONPATH": "/opt/silver-python", "GX_ANALYTICS_ENABLED": "false"},
        append_env=True,
    )
    gold = BashOperator(
        task_id="calculate_gold",
        bash_command=f"{DELTA_SUBMIT} --packages {DELTA_PACKAGE} /opt/project/lakehouse/gold.py",
    )
    publish = BashOperator(
        task_id="publish_postgres",
        bash_command=f"{DELTA_SUBMIT} --packages {DELTA_PACKAGE} /opt/project/reporting/publish.py",
        env={"PYTHONPATH": "/opt/reporting-python"},
        append_env=True,
    )

    parquet >> kafka >> silver >> gold >> publish


with DAG(
    dag_id="telemetry_model_training",
    description="Train and evaluate the freeze model on historical broadcasts and log to MLflow.",
    start_date=START_DATE,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
) as training_dag:
    BashOperator(
        task_id="train_evaluate_mlflow",
        bash_command=f"{SPARK_SUBMIT} /opt/model/train_freeze.py --no-live-export",
        env={
            "PYTHONPATH": "/opt/model-python",
            "MLFLOW_TRACKING_URI": "file:///opt/spark/work-dir/mlflow",
        },
        append_env=True,
    )
