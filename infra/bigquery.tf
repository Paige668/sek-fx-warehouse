locals {
  datasets = {
    raw        = "Raw Riksbank observations, loaded by Airflow. One partition per bank day, overwritten on re-runs. Source: Sveriges Riksbank."
    staging    = "Dataform staging views: typed, renamed, de-duplicated."
    marts      = "Dataform dimensional model (facts and dimensions) for BI."
    assertions = "Dataform data quality assertions: views that must return zero rows."
  }
}

resource "google_bigquery_dataset" "this" {
  for_each = local.datasets

  dataset_id  = each.key
  description = each.value
  location    = var.region # same region as everything else: no cross-region copies or costs

  # Lets `terraform destroy` remove datasets that still contain tables (Dataform creates
  # tables in staging/marts/assertions that Terraform doesn't know about).
  delete_contents_on_destroy = true

  depends_on = [google_project_service.apis]
}

# Terraform owns the raw table and its schema; Airflow only loads data into it
# (create_disposition=CREATE_NEVER), so a bad file can never change the schema.
resource "google_bigquery_table" "fx_observations" {
  dataset_id  = google_bigquery_dataset.this["raw"].dataset_id
  table_id    = "fx_observations"
  description = "Daily SEK exchange rates as published by the Riksbank (API group 130). Source: Sveriges Riksbank."

  # One partition per day. Airflow overwrites exactly one partition per run
  # (fx_observations$YYYYMMDD with WRITE_TRUNCATE), which makes re-runs idempotent.
  time_partitioning {
    type  = "DAY"
    field = "rate_date"
  }
  clustering = ["series_id"]

  schema = jsonencode([
    {
      name        = "rate_date"
      type        = "DATE"
      mode        = "REQUIRED"
      description = "Date of the published rate (a Swedish bank day)."
    },
    {
      name        = "series_id"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "Riksbank series id, e.g. SEKEURPMI."
    },
    {
      name        = "value"
      type        = "STRING"
      mode        = "REQUIRED"
      description = "SEK per 1 unit of the foreign currency, exactly as published. Kept as text so no decimal is lost; staging casts it to NUMERIC."
    },
    {
      name        = "fetched_at"
      type        = "TIMESTAMP"
      mode        = "REQUIRED"
      description = "When Airflow fetched the rate (UTC)."
    },
  ])

  # Demo project: allow `terraform destroy` to delete the table.
  deletion_protection = false
}
