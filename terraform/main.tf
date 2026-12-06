terraform {
  required_version = ">= 1.3"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

locals {
  tags = {
    Project     = "glue-airflow-snowflake-poc"
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# ─── S3 Buckets ───────────────────────────────────────────────────────────────

resource "aws_s3_bucket" "raw" {
  bucket = "${var.project_prefix}-raw-data"
  tags   = local.tags
}

resource "aws_s3_bucket" "processed" {
  bucket = "${var.project_prefix}-processed-data"
  tags   = local.tags
}

resource "aws_s3_bucket" "glue_scripts" {
  bucket = "${var.project_prefix}-glue-scripts"
  tags   = local.tags
}

resource "aws_s3_bucket" "athena_results" {
  bucket = "${var.project_prefix}-athena-results"
  tags   = local.tags
}

# Block all public access on every bucket
resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "processed" {
  bucket                  = aws_s3_bucket.processed.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "glue_scripts" {
  bucket                  = aws_s3_bucket.glue_scripts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "athena_results" {
  bucket                  = aws_s3_bucket.athena_results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ─── IAM Role for Glue ────────────────────────────────────────────────────────

resource "aws_iam_role" "glue" {
  name = "${var.project_prefix}-glue-role"
  tags = local.tags

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Least-privilege S3 policy: read raw + scripts, write processed
resource "aws_iam_role_policy" "glue_s3" {
  name = "${var.project_prefix}-glue-s3-policy"
  role = aws_iam_role.glue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:ListBucket"]
        Resource = [
          aws_s3_bucket.raw.arn,
          "${aws_s3_bucket.raw.arn}/*",
          aws_s3_bucket.glue_scripts.arn,
          "${aws_s3_bucket.glue_scripts.arn}/*",
        ]
      },
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          aws_s3_bucket.processed.arn,
          "${aws_s3_bucket.processed.arn}/*",
        ]
      }
    ]
  })
}

# ─── Glue Data Catalog ────────────────────────────────────────────────────────

resource "aws_glue_catalog_database" "this" {
  name = "${replace(var.project_prefix, "-", "_")}_db"
}

resource "aws_glue_crawler" "processed" {
  name          = "${var.project_prefix}-crawler"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.this.name
  tags          = local.tags

  s3_target {
    path = "s3://${aws_s3_bucket.processed.bucket}/cases/"
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }
}

# ─── Glue ETL Job ─────────────────────────────────────────────────────────────

resource "aws_glue_job" "cases_etl" {
  name         = "${var.project_prefix}-cases-etl"
  role_arn     = aws_iam_role.glue.arn
  glue_version = "4.0"
  tags         = local.tags

  command {
    name            = "glueetl"
    script_location = "s3://${aws_s3_bucket.glue_scripts.bucket}/etl_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--enable-continuous-cloudwatch-log" = "true"
    "--enable-job-insights"              = "true"
    "--RAW_BUCKET"                       = aws_s3_bucket.raw.bucket
    "--PROCESSED_BUCKET"                 = aws_s3_bucket.processed.bucket
    "--INPUT_KEY"                        = "cases/federal_cases.csv"
    "--OUTPUT_PREFIX"                    = "cases/"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  number_of_workers = 2
  worker_type       = "G.1X"
}

# ─── IAM Role for Snowflake → S3 ─────────────────────────────────────────────
# TWO-STEP PROCESS:
#   Step A: Run sql/snowflake_setup.sql up to and including DESC INTEGRATION
#   Step B: Fill in the two variables below, then re-run terraform apply

variable "snowflake_iam_user_arn" {
  description = "From: DESC INTEGRATION s3_int; → STORAGE_AWS_IAM_USER_ARN"
  type        = string
  default     = ""   # fill in after DESC INTEGRATION
}

variable "snowflake_external_id" {
  description = "From: DESC INTEGRATION s3_int; → STORAGE_AWS_EXTERNAL_ID"
  type        = string
  default     = ""   # fill in after DESC INTEGRATION
}

resource "aws_iam_role" "snowflake_s3" {
  count = var.snowflake_iam_user_arn != "" ? 1 : 0
  name  = "${var.project_prefix}-snowflake-s3-role"
  tags  = local.tags

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = var.snowflake_iam_user_arn }
      Action    = "sts:AssumeRole"
      Condition = {
        StringEquals = { "sts:ExternalId" = var.snowflake_external_id }
      }
    }]
  })
}

resource "aws_iam_role_policy" "snowflake_s3" {
  count = var.snowflake_iam_user_arn != "" ? 1 : 0
  name  = "${var.project_prefix}-snowflake-s3-policy"
  role  = aws_iam_role.snowflake_s3[0].id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:ListBucket"]
      Resource = [
        aws_s3_bucket.processed.arn,
        "${aws_s3_bucket.processed.arn}/*"
      ]
    }]
  })
}

# ─── Athena Workgroup ─────────────────────────────────────────────────────────

resource "aws_athena_workgroup" "this" {
  name = "${var.project_prefix}-workgroup"
  tags = local.tags

  configuration {
    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/results/"
    }
  }
}
