output "raw_bucket" {
  value = aws_s3_bucket.raw.bucket
}

output "processed_bucket" {
  value = aws_s3_bucket.processed.bucket
}

output "glue_scripts_bucket" {
  value = aws_s3_bucket.glue_scripts.bucket
}

output "athena_results_bucket" {
  value = aws_s3_bucket.athena_results.bucket
}

output "glue_job_name" {
  value = aws_glue_job.cases_etl.name
}

output "glue_database_name" {
  value = aws_glue_catalog_database.this.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.this.name
}

output "glue_role_arn" {
  value = aws_iam_role.glue.arn
}

output "github_actions_role_arn" {
  value       = aws_iam_role.github_actions.arn
  description = "Paste this into GitHub → Settings → Secrets as AWS_ROLE_ARN"
}

output "snowflake_role_arn" {
  value       = var.snowflake_iam_user_arn != "" ? aws_iam_role.snowflake_s3[0].arn : "run terraform apply after filling in snowflake variables"
  description = "Paste this into Snowflake CREATE STORAGE INTEGRATION"
}
