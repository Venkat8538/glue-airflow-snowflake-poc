.DEFAULT_GOAL := help
SHELL := /bin/bash

# Load .env if it exists
-include .env
export

TF_DIR     := terraform
AWS_REGION ?= us-east-1
PREFIX     ?= $(TF_VAR_project_prefix)

# ─── Help ─────────────────────────────────────────────────────────────────────

.PHONY: help
help:
	@echo ""
	@echo "  glue-airflow-snowflake-poc"
	@echo "  ─────────────────────────────────────────────────────────────"
	@echo ""
	@echo "  SETUP"
	@echo "    make env              Copy .env.example → .env (edit before use)"
	@echo ""
	@echo "  TERRAFORM"
	@echo "    make tf-init          terraform init"
	@echo "    make tf-plan          terraform plan"
	@echo "    make tf-apply         terraform apply (auto-approve)"
	@echo "    make tf-output        Print all Terraform outputs"
	@echo "    make tf-destroy       Destroy all AWS resources"
	@echo ""
	@echo "  DATA / GLUE"
	@echo "    make upload-data      Upload CSV to S3 raw bucket"
	@echo "    make upload-script    Upload Glue ETL script to S3"
	@echo "    make run-glue         Trigger the Glue ETL job"
	@echo "    make glue-status      Check the latest Glue job run status"
	@echo "    make run-crawler      Start the Glue crawler"
	@echo ""
	@echo "  AIRFLOW (local Docker)"
	@echo "    make airflow-init     Initialize Airflow DB + create admin user"
	@echo "    make airflow-up       Start Airflow (webserver + scheduler)"
	@echo "    make airflow-down     Stop Airflow containers"
	@echo "    make airflow-logs     Tail scheduler logs"
	@echo "    make airflow-open     Open Airflow UI in browser"
	@echo ""
	@echo "  PIPELINE"
	@echo "    make pipeline         Full run: tf-apply → upload → run-glue → crawler"
	@echo "    make teardown         Stop Airflow + destroy AWS resources"
	@echo ""
	@echo "  ─────────────────────────────────────────────────────────────"
	@echo ""

# ─── Setup ────────────────────────────────────────────────────────────────────

.PHONY: env
env:
	@if [ -f .env ]; then \
		echo ".env already exists — edit it directly."; \
	else \
		cp .env.example .env; \
		echo "Created .env — open it and fill in your values before continuing."; \
	fi

# ─── Terraform ────────────────────────────────────────────────────────────────

.PHONY: tf-init
tf-init:
	terraform -chdir=$(TF_DIR) init

.PHONY: tf-plan
tf-plan:
	terraform -chdir=$(TF_DIR) plan \
	  -var="project_prefix=$(PREFIX)" \
	  -var="aws_region=$(AWS_REGION)"

.PHONY: tf-apply
tf-apply:
	terraform -chdir=$(TF_DIR) apply -auto-approve \
	  -var="project_prefix=$(PREFIX)" \
	  -var="aws_region=$(AWS_REGION)"

.PHONY: tf-output
tf-output:
	terraform -chdir=$(TF_DIR) output

.PHONY: tf-destroy
tf-destroy:
	@echo "⚠️  This will delete all AWS resources. Ctrl-C to cancel."
	@sleep 3
	terraform -chdir=$(TF_DIR) destroy -auto-approve \
	  -var="project_prefix=$(PREFIX)" \
	  -var="aws_region=$(AWS_REGION)"

# ─── Data + Glue ──────────────────────────────────────────────────────────────

.PHONY: upload-data
upload-data:
	aws s3 cp data/federal_cases.csv \
	  s3://$(PREFIX)-raw-data/cases/federal_cases.csv \
	  --region $(AWS_REGION)
	@echo "Uploaded → s3://$(PREFIX)-raw-data/cases/federal_cases.csv"

.PHONY: upload-script
upload-script:
	aws s3 cp glue/etl_job.py \
	  s3://$(PREFIX)-glue-scripts/etl_job.py \
	  --region $(AWS_REGION)
	@echo "Uploaded → s3://$(PREFIX)-glue-scripts/etl_job.py"

.PHONY: run-glue
run-glue:
	@RUN_ID=$$(aws glue start-job-run \
	  --job-name $(PREFIX)-cases-etl \
	  --region $(AWS_REGION) \
	  --query 'JobRunId' \
	  --output text); \
	echo "Glue job started — RunId: $$RUN_ID"; \
	echo "Watch: make glue-status"

.PHONY: glue-status
glue-status:
	@aws glue get-job-runs \
	  --job-name $(PREFIX)-cases-etl \
	  --region $(AWS_REGION) \
	  --max-results 1 \
	  --query 'JobRuns[0].{RunId:Id,Status:JobRunState,Started:StartedOn,Duration:ExecutionTime}' \
	  --output table

.PHONY: run-crawler
run-crawler:
	aws glue start-crawler \
	  --name $(PREFIX)-crawler \
	  --region $(AWS_REGION)
	@echo "Crawler started — check AWS Glue console for status."

# ─── Airflow ──────────────────────────────────────────────────────────────────

.PHONY: airflow-init
airflow-init:
	docker compose up airflow-init --no-deps

.PHONY: airflow-up
airflow-up:
	docker compose up -d airflow-webserver airflow-scheduler
	@echo "Airflow starting... wait ~30s then: make airflow-open"

.PHONY: airflow-down
airflow-down:
	docker compose down

.PHONY: airflow-logs
airflow-logs:
	docker compose logs -f airflow-scheduler

.PHONY: airflow-open
airflow-open:
	open http://localhost:8080

# ─── Combined ─────────────────────────────────────────────────────────────────

.PHONY: pipeline
pipeline: tf-apply upload-data upload-script run-glue
	@echo ""
	@echo "Pipeline triggered. Next steps:"
	@echo "  1. make glue-status         (wait for SUCCEEDED)"
	@echo "  2. make run-crawler         (update Data Catalog)"
	@echo "  3. Run Athena queries in sql/athena_queries.sql"
	@echo "  4. Run sql/snowflake_setup.sql in Snowflake console"
	@echo "  5. make airflow-init && make airflow-up  (then trigger DAG via UI)"

.PHONY: teardown
teardown: airflow-down tf-destroy
	@echo "All resources cleaned up."
