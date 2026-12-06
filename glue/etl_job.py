"""
AWS Glue ETL Job — tax_filings CSV → Parquet
Reads raw CSV from S3, cleans and enriches, writes partitioned Parquet.
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "RAW_BUCKET",
    "PROCESSED_BUCKET",
    "INPUT_KEY",
    "OUTPUT_PREFIX",
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# ─── Extract ──────────────────────────────────────────────────────────────────

raw_path = f"s3://{args['RAW_BUCKET']}/{args['INPUT_KEY']}"

df = spark.read.option("header", "true").csv(raw_path)

# ─── Transform ────────────────────────────────────────────────────────────────

df = (
    df
    # Cast numeric columns
    .withColumn("tax_amount",      F.col("tax_amount").cast(DoubleType()))
    .withColumn("refund_amount",   F.col("refund_amount").cast(DoubleType()))
    .withColumn("penalty_amount",  F.col("penalty_amount").cast(DoubleType()))
    .withColumn("processing_days", F.col("processing_days").cast(IntegerType()))
    .withColumn("tax_year",        F.col("tax_year").cast(IntegerType()))

    # Parse and enrich filing date
    .withColumn("filing_date",    F.to_date("filing_date", "yyyy-MM-dd"))
    .withColumn("filing_year",    F.year("filing_date"))
    .withColumn("filing_month",   F.month("filing_date"))
    .withColumn("filing_quarter", F.quarter("filing_date"))

    # Derive processing flag: Accepted = fully processed
    .withColumn("is_processed", F.col("status").isin("Accepted").cast("boolean"))

    # Null-safe amounts: default 0.0 when not applicable
    .withColumn(
        "refund_amount",
        F.when(F.col("refund_amount").isNull(), F.lit(0.0))
         .otherwise(F.col("refund_amount"))
    )
    .withColumn(
        "penalty_amount",
        F.when(F.col("penalty_amount").isNull(), F.lit(0.0))
         .otherwise(F.col("penalty_amount"))
    )

    # Normalize state to uppercase
    .withColumn("state", F.upper(F.col("state")))

    # Drop rows missing taxpayer_id or filing_date (data quality gate)
    .filter(F.col("taxpayer_id").isNotNull() & F.col("filing_date").isNotNull())
)

# ─── Load ─────────────────────────────────────────────────────────────────────

output_path = f"s3://{args['PROCESSED_BUCKET']}/{args['OUTPUT_PREFIX']}"

(
    df.write
    .mode("overwrite")
    .partitionBy("tax_year", "filing_type")
    .parquet(output_path)
)

print(f"Written {df.count()} records to {output_path}")

job.commit()
