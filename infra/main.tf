locals {
  labels = {
    project    = "sek-fx-warehouse"
    managed_by = "terraform"
  }

  apis = toset([
    "bigquery.googleapis.com",
    "cloudresourcemanager.googleapis.com", # project-level IAM bindings
    "dataform.googleapis.com",
    "iam.googleapis.com",            # service accounts
    "iamcredentials.googleapis.com", # short-lived tokens for impersonation (instead of key files)
    "secretmanager.googleapis.com",
    "storage.googleapis.com",
  ])

  # The Dataform repository is connected to GitHub only once a repo URL is configured.
  git_enabled = var.github_repo_url != ""
}

resource "google_project_service" "apis" {
  for_each = local.apis
  service  = each.value

  # Keep APIs enabled on `terraform destroy`: disabling them can break other resources in the
  # project and slows down destroy -> apply rebuilds. An enabled but unused API costs nothing.
  disable_on_destroy = false
}
