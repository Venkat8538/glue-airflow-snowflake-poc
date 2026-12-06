-- ════════════════════════════════════════════════════════════════════════════
-- Run these blocks ONE AT A TIME in a Snowflake SQL worksheet.
-- Your account: mrfmymc-pw99934   Your AWS account: 027419661856
-- ════════════════════════════════════════════════════════════════════════════

-- ── BLOCK 1: Warehouse, Database, Schema ────────────────────────────────────

CREATE WAREHOUSE IF NOT EXISTS poc_wh
  WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND   = 60
  AUTO_RESUME    = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS poc_db;
CREATE SCHEMA  IF NOT EXISTS poc_db.cases;

-- ── BLOCK 2: Destination Table ───────────────────────────────────────────────

CREATE OR REPLACE TABLE poc_db.cases.tax_filings (
    taxpayer_id      VARCHAR(20)  NOT NULL,
    filing_date      DATE,
    filing_type      VARCHAR(50),
    status           VARCHAR(20),
    state            VARCHAR(5),
    taxpayer_name    VARCHAR(100),
    tax_amount       NUMBER(15, 2),
    refund_amount    NUMBER(15, 2),
    penalty_amount   NUMBER(15, 2),
    processing_days  INTEGER,
    tax_year         INTEGER,
    filing_year      INTEGER,
    filing_month     INTEGER,
    filing_quarter   INTEGER,
    is_processed     BOOLEAN,
    loaded_at        TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ── BLOCK 3: Roles (least-privilege) ─────────────────────────────────────────

CREATE ROLE IF NOT EXISTS pipeline_writer;
CREATE ROLE IF NOT EXISTS analyst_reader;

GRANT USAGE  ON WAREHOUSE poc_wh                        TO ROLE pipeline_writer;
GRANT USAGE  ON DATABASE  poc_db                        TO ROLE pipeline_writer;
GRANT USAGE  ON SCHEMA    poc_db.cases                  TO ROLE pipeline_writer;
GRANT INSERT, UPDATE ON TABLE poc_db.cases.tax_filings  TO ROLE pipeline_writer;

GRANT USAGE  ON WAREHOUSE poc_wh                        TO ROLE analyst_reader;
GRANT USAGE  ON DATABASE  poc_db                        TO ROLE analyst_reader;
GRANT USAGE  ON SCHEMA    poc_db.cases                  TO ROLE analyst_reader;
GRANT SELECT ON TABLE     poc_db.cases.tax_filings      TO ROLE analyst_reader;

-- ── BLOCK 4: Storage Integration ─────────────────────────────────────────────

CREATE OR REPLACE STORAGE INTEGRATION s3_int
  TYPE                      = EXTERNAL_STAGE
  STORAGE_PROVIDER          = 'S3'
  ENABLED                   = TRUE
  STORAGE_AWS_ROLE_ARN      = 'arn:aws:iam::027419661856:role/venkat-poc-snowflake-s3-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://venkat-poc-processed-data/');

-- ── BLOCK 5: Get Snowflake's IAM values ──────────────────────────────────────
-- Run this and COPY the two values:
--   STORAGE_AWS_IAM_USER_ARN  → goes into .env as TF_VAR_snowflake_iam_user_arn
--   STORAGE_AWS_EXTERNAL_ID   → goes into .env as TF_VAR_snowflake_external_id

DESC INTEGRATION s3_int;

-- ── BLOCK 6: Create External Stage (run AFTER Terraform apply step B) ────────

CREATE OR REPLACE STAGE poc_db.cases.s3_stage
  URL                 = 's3://venkat-poc-processed-data/filings/'
  STORAGE_INTEGRATION = s3_int
  FILE_FORMAT         = (TYPE = PARQUET);

-- Test the stage — should list the Parquet partition folders
LIST @poc_db.cases.s3_stage;

-- ── BLOCK 7: Load data ───────────────────────────────────────────────────────

COPY INTO poc_db.cases.tax_filings (
    taxpayer_id, filing_date, filing_type, status, state,
    taxpayer_name, tax_amount, refund_amount, penalty_amount,
    processing_days, tax_year, filing_year, filing_month, filing_quarter,
    is_processed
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
ON_ERROR    = 'CONTINUE';

-- ── BLOCK 8: Verify ──────────────────────────────────────────────────────────

SELECT
    COUNT(*)          AS total_rows,
    MIN(filing_date)  AS earliest,
    MAX(filing_date)  AS latest,
    SUM(tax_amount)   AS total_tax_amount,
    SUM(refund_amount) AS total_refunds
FROM poc_db.cases.tax_filings;
