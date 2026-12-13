# Project progress

Last updated: 13 December 2026

## Status

The portfolio implementation is complete. Infrastructure, ingestion, orchestration,
transformation, data quality, historical loading, continuous integration, and reporting have
all been validated end to end in the dedicated Google Cloud project.

## Completed work

- Provisioned the Google Cloud foundation with Terraform, including remote state, APIs, Cloud
  Storage, BigQuery datasets and tables, service accounts, IAM, Secret Manager, and Dataform.
- Connected Dataform to the private GitHub repository through a narrowly scoped token stored in
  Secret Manager.
- Implemented the Riksbank API client with retry handling, bank-day awareness, and idempotent raw
  file generation.
- Implemented the Airflow DAG for Cloud Storage ingestion, partition-scoped BigQuery loads,
  Dataform compilation and execution, and final mart validation.
- Disabled automatic catch-up and added a controlled historical backfill workflow with at most
  three active runs.
- Loaded and validated history from 2 January 2025 through 11 December 2026.
- Reconciled 4,890 raw and mart rows across 489 bank days and 10 currencies.
- Completed 507 historical Airflow runs and a full Dataform refresh successfully.
- Passed all 11 Dataform assertions.
- Added GitHub Actions checks for Python, Terraform, Dataform, and Airflow DAG integrity.
- Built a two-page Looker Studio report with trend and record-detail views.
- Added project documentation, architecture, operating instructions, cost notes, design
  decisions, and dashboard screenshots.

## Cost and safety controls

- The workload uses a dedicated Google Cloud project.
- Billing alerts are configured at both billing-account and project scope.
- Cloud Composer is intentionally excluded; Airflow runs locally in Docker.
- Credentials, local environment files, Terraform state, plans, and variable files are excluded
  from Git.
- Service accounts use short-lived impersonated credentials instead of downloaded key files.

## Optional future enhancements

- Deploy Airflow to a low-cost always-on runtime if unattended daily scheduling becomes a
  requirement.
- Add alert delivery for failed scheduled runs.
- Add more currencies or longer history after confirming the reporting requirement.
- Run a documented destroy-and-rebuild recovery exercise.

These enhancements are optional and are not required for the current portfolio release.
