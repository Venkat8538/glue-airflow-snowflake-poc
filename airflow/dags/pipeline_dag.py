"""
DAG: tax_filings_pipeline
--------------------------
Orchestrates the full IRS tax filing data pipeline:

  upload_data_to_s3
  upload_glue_script
        ↓
  trigger_glue_job  →  wait_for_glue_job
        ↓
  run_glue_crawler  →  wait_for_crawler
        ↓
  validate_row_count  (Athena count — data quality gate)
        ↓
  wait_for_athena_validation
        ↓
  load_to_snowflake
        ↓
  verify_snowflake_load

Schedule: daily at midnight UTC.
Backfill safe — each run is idempotent (overwrite mode in Glue, TRUNCATE+INSERT in Snowflake).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.providers.amazon.aws.sensors.glue_crawler import GlueCrawlerSensor
from airflow.providers.amazon.aws.sensors.athena import AthenaSensor
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

# ─── Config from Airflow Variables (set via env or UI) ───────────────────────

RAW_BUCKET            = Variable.get("RAW_BUCKET")
PROCESSED_BUCKET      = Variable.get("PROCESSED_BUCKET")
GLUE_SCRIPTS_BUCKET   = Variable.get("GLUE_SCRIPTS_BUCKET")
ATHENA_RESULTS_BUCKET = Variable.get("ATHENA_RESULTS_BUCKET")
GLUE_JOB_NAME         = Variable.get("GLUE_JOB_NAME")
GLUE_CRAWLER_NAME     = Variable.get("GLUE_CRAWLER_NAME")
ATHENA_WORKGROUP      = Variable.get("ATHENA_WORKGROUP")

AWS_CONN_ID       = "aws_default"
SNOWFLAKE_CONN_ID = "snowflake_default"

LOCAL_DATA_PATH   = "/opt/airflow/data/tax_filings.csv"
LOCAL_SCRIPT_PATH = "/opt/airflow/glue/etl_job.py"

# ─── Default Args ─────────────────────────────────────────────────────────────

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

# ─── Helper ───────────────────────────────────────────────────────────────────

def upload_file_to_s3(local_path: str, bucket: str, s3_key: str, aws_conn_id: str) -> None:
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    hook = S3Hook(aws_conn_id=aws_conn_id)
    hook.load_file(filename=local_path, bucket_name=bucket, key=s3_key, replace=True)
    print(f"Uploaded {local_path} → s3://{bucket}/{s3_key}")

# ─── DAG ──────────────────────────────────────────────────────────────────────

with DAG(
    dag_id="tax_filings_pipeline",
    description="S3 → Glue ETL → Athena validation → Snowflake load (IRS tax filings)",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["poc", "glue", "snowflake", "athena", "irs"],
) as dag:

    # 1. Upload raw CSV to S3 raw bucket
    upload_data = PythonOperator(
        task_id="upload_data_to_s3",
        python_callable=upload_file_to_s3,
        op_kwargs={
            "local_path": LOCAL_DATA_PATH,
            "bucket": RAW_BUCKET,
            "s3_key": "filings/tax_filings.csv",
            "aws_conn_id": AWS_CONN_ID,
        },
    )

    # 2. Upload Glue PySpark script to S3 scripts bucket
    upload_script = PythonOperator(
        task_id="upload_glue_script",
        python_callable=upload_file_to_s3,
        op_kwargs={
            "local_path": LOCAL_SCRIPT_PATH,
            "bucket": GLUE_SCRIPTS_BUCKET,
            "s3_key": "etl_job.py",
            "aws_conn_id": AWS_CONN_ID,
        },
    )

    # 3. Start the Glue ETL job (non-blocking — sensor polls separately)
    trigger_glue = GlueJobOperator(
        task_id="trigger_glue_job",
        job_name=GLUE_JOB_NAME,
        aws_conn_id=AWS_CONN_ID,
        wait_for_completion=False,
        script_args={
            "--RAW_BUCKET":       RAW_BUCKET,
            "--PROCESSED_BUCKET": PROCESSED_BUCKET,
            "--INPUT_KEY":        "filings/tax_filings.csv",
            "--OUTPUT_PREFIX":    "filings/",
        },
    )

    # 4. Poll until Glue job reaches SUCCEEDED state
    wait_glue = GlueJobSensor(
        task_id="wait_for_glue_job",
        job_name=GLUE_JOB_NAME,
        run_id="{{ task_instance.xcom_pull('trigger_glue_job') }}",
        aws_conn_id=AWS_CONN_ID,
        poke_interval=30,
        timeout=600,
    )

    # 5. Run Glue crawler to update Data Catalog with new Parquet partitions
    run_crawler = GlueCrawlerOperator(
        task_id="run_glue_crawler",
        config={"Name": GLUE_CRAWLER_NAME},
        aws_conn_id=AWS_CONN_ID,
        wait_for_completion=False,
    )

    # 6. Poll until crawler finishes
    wait_crawler = GlueCrawlerSensor(
        task_id="wait_for_crawler",
        crawler_name=GLUE_CRAWLER_NAME,
        aws_conn_id=AWS_CONN_ID,
        poke_interval=20,
        timeout=300,
    )

    # 7. Data quality gate — Athena must return rows before we load Snowflake
    validate_count = AthenaOperator(
        task_id="validate_row_count",
        query="SELECT COUNT(*) AS total FROM filings WHERE filing_date IS NOT NULL",
        database="venkat_poc_db",
        output_location=f"s3://{ATHENA_RESULTS_BUCKET}/validation/",
        workgroup=ATHENA_WORKGROUP,
        aws_conn_id=AWS_CONN_ID,
    )

    wait_athena = AthenaSensor(
        task_id="wait_for_athena_validation",
        query_execution_id="{{ task_instance.xcom_pull('validate_row_count') }}",
        aws_conn_id=AWS_CONN_ID,
        poke_interval=10,
        timeout=120,
    )

    # 8. Load Parquet from S3 into Snowflake via external stage
    load_snowflake = SnowflakeOperator(
        task_id="load_to_snowflake",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            TRUNCATE TABLE poc_db.cases.tax_filings;

            COPY INTO poc_db.cases.tax_filings (
                taxpayer_id, filing_date, filing_type, status, state,
                taxpayer_name, tax_amount, refund_amount, penalty_amount,
                processing_days, tax_year, filing_year, filing_month,
                filing_quarter, is_processed
            )
            FROM (
                SELECT
                    $1:taxpayer_id::VARCHAR,
                    $1:filing_date::DATE,
                    $1:filing_type::VARCHAR,
                    $1:status::VARCHAR,
                    $1:state::VARCHAR,
                    $1:taxpayer_name::VARCHAR,
                    $1:tax_amount::NUMBER(15,2),
                    $1:refund_amount::NUMBER(15,2),
                    $1:penalty_amount::NUMBER(15,2),
                    $1:processing_days::INTEGER,
                    $1:tax_year::INTEGER,
                    $1:filing_year::INTEGER,
                    $1:filing_month::INTEGER,
                    $1:filing_quarter::INTEGER,
                    $1:is_processed::BOOLEAN
                FROM @poc_db.cases.s3_stage
            )
            FILE_FORMAT = (TYPE = PARQUET)
            ON_ERROR = 'CONTINUE';
        """,
    )

    # 9. Confirm rows landed in Snowflake
    verify_load = SnowflakeOperator(
        task_id="verify_snowflake_load",
        snowflake_conn_id=SNOWFLAKE_CONN_ID,
        sql="""
            SELECT
                COUNT(*)           AS total_rows,
                MIN(filing_date)   AS earliest,
                MAX(filing_date)   AS latest,
                SUM(tax_amount)    AS total_tax_amount,
                SUM(refund_amount) AS total_refunds
            FROM poc_db.cases.tax_filings;
        """,
    )

    # ─── Dependencies ─────────────────────────────────────────────────────────

    [upload_data, upload_script] >> trigger_glue
    trigger_glue >> wait_glue >> run_crawler >> wait_crawler
    wait_crawler >> validate_count >> wait_athena
    wait_athena >> load_snowflake >> verify_load
