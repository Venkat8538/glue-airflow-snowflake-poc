-- Run once in your Snowflake trial account to set up the destination schema.
-- Uses least-privilege roles aligned with the JD requirements.

-- ─── Warehouse & Database ────────────────────────────────────────────────────

CREATE WAREHOUSE IF NOT EXISTS poc_wh
  WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND = 60          -- suspend after 60s idle (cost control)
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS poc_db;
CREATE SCHEMA IF NOT EXISTS poc_db.cases;

-- ─── Destination Table ───────────────────────────────────────────────────────

CREATE OR REPLACE TABLE poc_db.cases.federal_cases (
    case_id          VARCHAR(20)   NOT NULL,
    filed_date       DATE,
    case_type        VARCHAR(50),
    status           VARCHAR(20),
    district         VARCHAR(50),
    filing_party     VARCHAR(100),
    amount_claimed   NUMBER(15, 2),
    resolution_days  INTEGER,
    filed_year       INTEGER,
    filed_month      INTEGER,
    filed_quarter    INTEGER,
    is_resolved      BOOLEAN,
    loaded_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ─── Roles & Least-Privilege Access ──────────────────────────────────────────

CREATE ROLE IF NOT EXISTS pipeline_writer;
CREATE ROLE IF NOT EXISTS analyst_reader;

-- pipeline_writer: insert/update only (used by Airflow/Glue load step)
GRANT USAGE ON WAREHOUSE poc_wh          TO ROLE pipeline_writer;
GRANT USAGE ON DATABASE poc_db           TO ROLE pipeline_writer;
GRANT USAGE ON SCHEMA poc_db.cases       TO ROLE pipeline_writer;
GRANT INSERT, UPDATE ON TABLE poc_db.cases.federal_cases TO ROLE pipeline_writer;

-- analyst_reader: SELECT only
GRANT USAGE ON WAREHOUSE poc_wh          TO ROLE analyst_reader;
GRANT USAGE ON DATABASE poc_db           TO ROLE analyst_reader;
GRANT USAGE ON SCHEMA poc_db.cases       TO ROLE analyst_reader;
GRANT SELECT ON TABLE poc_db.cases.federal_cases TO ROLE analyst_reader;

-- ─── External Stage (S3 → Snowflake via COPY INTO) ───────────────────────────
-- Replace <your_account>, <your_role_arn>, and bucket name before running.

CREATE OR REPLACE STAGE poc_db.cases.s3_stage
  URL = 's3://<project_prefix>-processed-data/cases/'
  CREDENTIALS = (AWS_ROLE = '<your_glue_role_arn>')
  FILE_FORMAT = (TYPE = PARQUET);

-- ─── Load Command (run after Glue job completes) ─────────────────────────────

COPY INTO poc_db.cases.federal_cases (
    case_id, filed_date, case_type, status, district,
    filing_party, amount_claimed, resolution_days,
    filed_year, filed_month, filed_quarter, is_resolved
)
FROM (
    SELECT
        $1:case_id::VARCHAR,
        $1:filed_date::DATE,
        $1:case_type::VARCHAR,
        $1:status::VARCHAR,
        $1:district::VARCHAR,
        $1:filing_party::VARCHAR,
        $1:amount_claimed::NUMBER(15,2),
        $1:resolution_days::INTEGER,
        $1:filed_year::INTEGER,
        $1:filed_month::INTEGER,
        $1:filed_quarter::INTEGER,
        $1:is_resolved::BOOLEAN
    FROM @poc_db.cases.s3_stage
)
FILE_FORMAT = (TYPE = PARQUET)
ON_ERROR = 'CONTINUE';

-- ─── Verification ────────────────────────────────────────────────────────────

SELECT COUNT(*), MIN(filed_date), MAX(filed_date) FROM poc_db.cases.federal_cases;
