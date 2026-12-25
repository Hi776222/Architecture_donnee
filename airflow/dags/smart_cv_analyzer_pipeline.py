from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "/opt/smart_cv_analyzer"
PYTHON = "/usr/local/bin/python"

ENV = {
    "PYSPARK_PYTHON": PYTHON,
    "PYSPARK_DRIVER_PYTHON": PYTHON,
    "SPARK_LOCAL_IP": "127.0.0.1",
    "MLFLOW_TRACKING_URI": "http://smart-cv-mlflow:5000",
}


def run_script(path):
    return f"set -e; cd {PROJECT}; {PYTHON} {PROJECT}/{path}"


with DAG(
    dag_id="smart_cv_analyzer_pipeline",
    description="Lambda Architecture: Batch + Streaming + Quality + Analytics + MLflow",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["smart-cv", "lambda", "nifi", "kafka", "spark", "delta", "mlflow"],
) as dag:

    # BATCH INGESTION AND PROCESSING

    check_batch_input = BashOperator(
        task_id="check_batch_ingestion",
        bash_command=(
            "set -e; "
            f"test -s {PROJECT}/data/staging/batch/jobs/jobs_clean.csv; "
            "echo 'Batch input available.'"
        ),
        env=ENV,
        append_env=True,
    )

    batch_bronze = BashOperator(
        task_id="batch_ingestion_to_bronze",
        bash_command=run_script("bigdata/spark/jobs_batch_to_bronze.py"),
        env=ENV,
        append_env=True,
    )

    batch_silver = BashOperator(
        task_id="batch_bronze_to_silver",
        bash_command=run_script("bigdata/spark/jobs_batch_bronze_to_silver.py"),
        env=ENV,
        append_env=True,
    )

    batch_gold = BashOperator(
        task_id="batch_silver_to_gold",
        bash_command=run_script("bigdata/spark/jobs_batch_silver_to_gold.py"),
        env=ENV,
        append_env=True,
    )

    batch_quality = BashOperator(
        task_id="validate_batch_gold",
        bash_command=run_script("bigdata/quality/validate_batch_gold.py"),
        env=ENV,
        append_env=True,
    )

    batch_analytics = BashOperator(
        task_id="batch_spark_sql_analytics",
        bash_command=run_script("bigdata/spark/jobs_batch_analytics_cube.py"),
        env=ENV,
        append_env=True,
    )

    # STREAMING: KAFKA CONSUMER REMAINS A SEPARATE SERVICE

    check_kafka = BashOperator(
        task_id="check_kafka_broker",
        bash_command=(
            "python -c \"import socket; "
            "s=socket.create_connection(('kafka',29092),timeout=5); "
            "s.close(); print('Kafka reachable.')\""
        ),
        env=ENV,
        append_env=True,
    )

    check_streaming_bronze = BashOperator(
        task_id="check_streaming_bronze",
        bash_command=(
            "set -e; "
            f"test -d {PROJECT}/data/lake/bronze/job_postings_streaming/_delta_log; "
            "echo 'Streaming Bronze available.'"
        ),
        env=ENV,
        append_env=True,
    )

    streaming_silver = BashOperator(
        task_id="streaming_bronze_to_silver",
        bash_command=run_script("bigdata/spark/streaming_bronze_to_silver.py"),
        env=ENV,
        append_env=True,
    )

    streaming_gold = BashOperator(
        task_id="streaming_silver_to_gold",
        bash_command=run_script("bigdata/spark/streaming_silver_to_gold.py"),
        env=ENV,
        append_env=True,
    )

    streaming_quality = BashOperator(
        task_id="validate_streaming_gold",
        bash_command=run_script("bigdata/spark/validate_streaming_gold.py"),
        env=ENV,
        append_env=True,
    )

    # MLFLOW

    mlflow_tracking = BashOperator(
        task_id="mllib_mlflow_tracking",
        bash_command=run_script("bigdata/spark/log_offer_classifier_mlflow.py"),
        env=ENV,
        append_env=True,
    )

    # DEPENDENCIES

    (
        check_batch_input
        >> batch_bronze
        >> batch_silver
        >> batch_gold
        >> batch_quality
        >> batch_analytics
    )

    (
        check_kafka
        >> check_streaming_bronze
        >> streaming_silver
        >> streaming_gold
        >> streaming_quality
    )

    [batch_analytics, streaming_quality] >> mlflow_tracking
