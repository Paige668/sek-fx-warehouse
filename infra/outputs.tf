output "raw_bucket" {
  description = "Bucket for the raw NDJSON files."
  value       = google_storage_bucket.raw.name
}

output "airflow_service_account" {
  description = "Service account the local Airflow impersonates."
  value       = google_service_account.airflow.email
}

output "dataform_service_account" {
  description = "Service account Dataform workflows run as."
  value       = google_service_account.dataform.email
}

output "dataform_repository" {
  description = "Dataform repository id."
  value       = google_dataform_repository.this.name
}

output "airflow_env" {
  description = "Lines for airflow/.env: terraform output -raw airflow_env"
  value       = <<-EOT
    GCP_PROJECT_ID=${var.project_id}
    GCP_REGION=${var.region}
    FX_RAW_BUCKET=${google_storage_bucket.raw.name}
    AIRFLOW_SA_EMAIL=${google_service_account.airflow.email}
    DATAFORM_REPOSITORY_ID=${google_dataform_repository.this.name}
  EOT
}
