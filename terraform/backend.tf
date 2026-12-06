# Remote state in S3 so both local and CI/CD share the same state file.
#
# One-time bootstrap (run manually before anything else):
#   aws s3 mb s3://venkat-poc-tf-state --region us-east-1
#   aws dynamodb create-table \
#     --table-name venkat-poc-tf-locks \
#     --attribute-definitions AttributeName=LockID,AttributeType=S \
#     --key-schema AttributeName=LockID,KeyType=HASH \
#     --billing-mode PAY_PER_REQUEST \
#     --region us-east-1

terraform {
  backend "s3" {
    bucket         = "venkat-poc-tf-state"
    key            = "glue-airflow-snowflake-poc/terraform.tfstate"
    region         = "us-east-1"
    use_lockfile   = true
    encrypt        = true
  }
}
