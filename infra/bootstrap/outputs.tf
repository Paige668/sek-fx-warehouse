output "state_bucket" {
  description = "Bucket that stores the main stack's Terraform state."
  value       = google_storage_bucket.tfstate.name
}

output "backend_config" {
  description = "Contents for infra/backend.hcl (used by `terraform init -backend-config=backend.hcl`)."
  value       = <<-EOT
    bucket = "${google_storage_bucket.tfstate.name}"
    prefix = "sek-fx-warehouse/main"
  EOT
}
