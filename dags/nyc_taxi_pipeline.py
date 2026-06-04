"""
Airflow DAG: nyc_taxi_pipeline

End-to-end monthly pipeline:
  ingest_bronze → validate_bronze → bronze_to_silver → validate_silver
  → silver_to_gold → validate_gold → build_mart → index_rag → emit_metadata

Design rules:
  - logical_date ({{ ds }}) drives partition selection — never wall-clock time.
  - All Spark jobs implement MERGE INTO → re-running the same partition is safe.
  - ShortCircuitOperator skips downstream if Bronze file not found (missing month).
  - Retries on ingestion only (network is flaky); DQ failures stop the pipeline.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

# ── Default args ──────────────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "phan-long-dao",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=5),
}


# ── Task callables ────────────────────────────────────────────────────────────

def task_ingest_bronze(logical_date: str, **kwargs) -> dict:
    """Download one month's Parquet to MinIO Bronze."""
    from src.ingestion.downloader import download_partition
    from src.metadata.tracker import create_pipeline_run
    from src.metadata.data_dictionary import seed_data_dictionary
    from scripts.bootstrap_minio import main

    dt = datetime.strptime(logical_date, "%Y-%m-%d")
    main()
    seed_data_dictionary()

    run = create_pipeline_run(dag_id="nyc_taxi_pipeline", partition=f"{dt.year}-{dt.month:02d}")
    kwargs["ti"].xcom_push(key="run_id", value=run.id)

    key = download_partition(dt.year, dt.month, run.id)
    return {"bronze_key": key, "run_id": run.id}



def task_bronze_to_silver(logical_date: str, **kwargs) -> dict:
    """Run the Bronze → Silver Spark job."""
    from src.processing.bronze_to_silver import run

    dt = datetime.strptime(logical_date, "%Y-%m-%d")
    run_id = kwargs["ti"].xcom_pull(key="run_id", task_ids="ingest_bronze")
    return run(year=dt.year, month=dt.month, run_id=run_id)


def task_validate_silver(logical_date: str, **kwargs) -> dict:
    """Run GX suite on Silver Delta table for this partition."""
    from src.processing.spark_session import get_spark
    from src.quality.gx_runner import run_suite
    from pyspark.sql import functions as F

    dt = datetime.strptime(logical_date, "%Y-%m-%d")
    run_id = kwargs["ti"].xcom_pull(key="run_id", task_ids="ingest_bronze")
    from src.utils.config import get_settings
    settings = get_settings()

    spark = get_spark("validate_silver")
    df = (
        spark.read.format("delta")
        .load(f"s3a://{settings.silver_bucket}/delta_trips")
        .filter(
            (F.year("tpep_pickup_datetime") == dt.year)
            & (F.month("tpep_pickup_datetime") == dt.month)
        )
    )
    result = run_suite(df, "src/quality/expectations/silver_trips_suite.json",
                       layer="silver", partition=f"{dt.year}-{dt.month:02d}", run_id=run_id)
    if not result.passed:
        raise ValueError(f"Silver DQ failed. Score: {result.dq_score}%. Failed: {result.failed_checks}")
    return {"dq_score": result.dq_score}


def task_silver_to_gold(logical_date: str, **kwargs) -> dict:
    from src.processing.silver_to_gold import run
    dt = datetime.strptime(logical_date, "%Y-%m-%d")
    run_id = kwargs["ti"].xcom_pull(key="run_id", task_ids="ingest_bronze")
    return run(year=dt.year, month=dt.month, run_id=run_id)


def task_validate_gold(logical_date: str, **kwargs) -> dict:
    from src.processing.spark_session import get_spark
    from src.quality.gx_runner import run_suite
    from pyspark.sql import functions as F
    from src.utils.config import get_settings

    dt = datetime.strptime(logical_date, "%Y-%m-%d")
    run_id = kwargs["ti"].xcom_pull(key="run_id", task_ids="ingest_bronze")
    settings = get_settings()

    spark = get_spark("validate_gold")
    df = (
        spark.read.format("delta")
        .load(f"s3a://{settings.gold_bucket}/fact_trips")
        .filter(F.col("pickup_date").startswith(f"{dt.year}-{dt.month:02d}"))
    )
    result = run_suite(df, "src/quality/expectations/gold_fact_suite.json",
                       layer="gold", partition=f"{dt.year}-{dt.month:02d}", run_id=run_id)
    if not result.passed:
        raise ValueError(f"Gold DQ failed. Score: {result.dq_score}%")
    return {"dq_score": result.dq_score}


def task_finish_pipeline(logical_date: str, **kwargs) -> None:
    from src.metadata.tracker import finish_pipeline_run
    run_id = kwargs["ti"].xcom_pull(key="run_id", task_ids="ingest_bronze")
    finish_pipeline_run(run_id=run_id, status="SUCCESS")


def on_failure_callback(context):
    from src.metadata.tracker import finish_pipeline_run
    try:
        run_id = context["ti"].xcom_pull(key="run_id", task_ids="ingest_bronze")
        if run_id:
            finish_pipeline_run(
                run_id=run_id, status="FAILED",
                error_message=str(context.get("exception", "Unknown error")),
            )
    except Exception:
        pass


# ── DAG definition ────────────────────────────────────────────────────────────
with DAG(
    dag_id="nyc_taxi_pipeline",
    description="NYC TLC Yellow Taxi — end-to-end monthly batch pipeline",
    schedule_interval="@monthly",
    start_date=datetime(2023, 1, 1),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["nexlab", "data-engineering", "nyc-taxi"],
    on_failure_callback=on_failure_callback,
) as dag:

    ingest = PythonOperator(
        task_id="ingest_bronze",
        python_callable=task_ingest_bronze,
        op_kwargs={"logical_date": "{{ ds }}"},
        retries=3,
        retry_delay=timedelta(minutes=5),
    )

    to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=task_bronze_to_silver,
        op_kwargs={"logical_date": "{{ ds }}"},
    )

    validate_silver = PythonOperator(
        task_id="validate_silver",
        python_callable=task_validate_silver,
        op_kwargs={"logical_date": "{{ ds }}"},
    )

    to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=task_silver_to_gold,
        op_kwargs={"logical_date": "{{ ds }}"},
    )

    validate_gold = PythonOperator(
        task_id="validate_gold",
        python_callable=task_validate_gold,
        op_kwargs={"logical_date": "{{ ds }}"},
    )

    finish = PythonOperator(
        task_id="finish_pipeline",
        python_callable=task_finish_pipeline,
        op_kwargs={"logical_date": "{{ ds }}"},
    )

    # ── Dependencies ──────────────────────────────────────────────────────────
    ingest >> to_silver >> validate_silver
    validate_silver >> to_gold >> validate_gold >> finish
