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

CREATE OR REPLACE TABLE poc_db.cases.federal_cases (
    case_id          VARCHAR(20)  NOT NULL,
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

-- ── BLOCK 3: Roles (least-privilege) ─────────────────────────────────────────

CREATE ROLE IF NOT EXISTS pipeline_writer;
CREATE ROLE IF NOT EXISTS analyst_reader;

GRANT USAGE  ON WAREHOUSE poc_wh                           TO ROLE pipeline_writer;
GRANT USAGE  ON DATABASE  poc_db                           TO ROLE pipeline_writer;
GRANT USAGE  ON SCHEMA    poc_db.cases                     TO ROLE pipeline_writer;
GRANT INSERT, UPDATE ON TABLE poc_db.cases.federal_cases   TO ROLE pipeline_writer;

GRANT USAGE  ON WAREHOUSE poc_wh                           TO ROLE analyst_reader;
GRANT USAGE  ON DATABASE  poc_db                           TO ROLE analyst_reader;
GRANT USAGE  ON SCHEMA    poc_db.cases                     TO ROLE analyst_reader;
GRANT SELECT ON TABLE     poc_db.cases.federal_cases       TO ROLE analyst_reader;

-- ── BLOCK 4: Storage Integration ─────────────────────────────────────────────
-- This tells Snowflake WHICH IAM role it will assume to read S3.
-- The role doesn't exist yet — Terraform will create it in the next step.

CREATE OR REPLACE STORAGE INTEGRATION s3_int
  TYPE                      = EXTERNAL_STAGE
  STORAGE_PROVIDER          = 'S3'
  ENABLED                   = TRUE
  STORAGE_AWS_ROLE_ARN      = 'arn:aws:iam::027419661856:role/venkat-poc-snowflake-s3-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://venkat-poc-processed-data/');

-- ── BLOCK 5: Get Snowflake's IAM values ──────────────────────────────────────
-- Run this and COPY the two values:
--   STORAGE_AWS_IAM_USER_ARN  → goes into .env as SNOWFLAKE_IAM_USER_ARN
--   STORAGE_AWS_EXTERNAL_ID   → goes into .env as SNOWFLAKE_EXTERNAL_ID

DESC INTEGRATION s3_int;

-- ── BLOCK 6: Create External Stage (run AFTER Terraform apply step B) ────────
-- Only run this after `make tf-apply` succeeds with the real Snowflake values.

CREATE OR REPLACE STAGE poc_db.cases.s3_stage
  URL             = 's3://venkat-poc-processed-data/cases/'
  STORAGE_INTEGRATION = s3_int
  FILE_FORMAT     = (TYPE = PARQUET);

-- Test the stage — should list the Parquet partition folders
LIST @poc_db.cases.s3_stage;

-- ── BLOCK 7: Load data ───────────────────────────────────────────────────────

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
ON_ERROR    = 'CONTINUE';

-- ── BLOCK 8: Verify ──────────────────────────────────────────────────────────

SELECT
    COUNT(*)            AS total_rows,
    MIN(filed_date)     AS earliest,
    MAX(filed_date)     AS latest,
    SUM(amount_claimed) AS total_amount
FROM poc_db.cases.federal_cases;
