"""
AWS Glue ETL Job — federal_cases CSV → Parquet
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
    .withColumn("amount_claimed", F.col("amount_claimed").cast(DoubleType()))
    .withColumn("resolution_days", F.col("resolution_days").cast(IntegerType()))

    # Parse and enrich dates
    .withColumn("filed_date", F.to_date("filed_date", "yyyy-MM-dd"))
    .withColumn("filed_year", F.year("filed_date"))
    .withColumn("filed_month", F.month("filed_date"))
    .withColumn("filed_quarter", F.quarter("filed_date"))

    # Derive case resolution flag
    .withColumn("is_resolved", F.col("status").isin("Closed").cast("boolean"))

    # Null-safe amount: default 0 for criminal cases with no claim
    .withColumn(
        "amount_claimed",
        F.when(F.col("amount_claimed").isNull(), F.lit(0.0))
         .otherwise(F.col("amount_claimed"))
    )

    # Normalize district to upper
    .withColumn("district", F.upper(F.col("district")))

    # Drop rows missing case_id or filed_date (data quality gate)
    .filter(F.col("case_id").isNotNull() & F.col("filed_date").isNotNull())
)

# ─── Load ─────────────────────────────────────────────────────────────────────

output_path = f"s3://{args['PROCESSED_BUCKET']}/{args['OUTPUT_PREFIX']}"

(
    df.write
    .mode("overwrite")
    .partitionBy("filed_year", "case_type")
    .parquet(output_path)
)

print(f"Written {df.count()} records to {output_path}")

job.commit()
