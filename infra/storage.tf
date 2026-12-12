# Landing zone for the raw files: gs://<project>-fx-raw/raw/fx/date=YYYY-MM-DD/fx.ndjson
resource "google_storage_bucket" "raw" {
  name          = "${var.project_id}-fx-raw"
  location      = upper(var.region)
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  # Every raw file can be fetched again from the Riksbank, so `terraform destroy` may delete
  # the files together with the bucket.
  force_destroy = true

  # Re-runs overwrite the same object. With the default 7-day soft delete, every overwritten
  # copy would be kept (and billed) for a week; the data is re-fetchable, so switch it off.
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  depends_on = [google_project_service.apis]
}
