# GitHub token that lets Dataform read the repository.
resource "google_secret_manager_secret" "github_token" {
  secret_id = "dataform-github-token"

  replication {
    user_managed {
      replicas {
        location = var.region # keep the secret in the same region as everything else
      }
    }
  }

  depends_on = [google_project_service.apis]
}

# The token itself. `secret_data_wo` is a *write-only* argument and var.github_token is an
# *ephemeral* variable: Terraform sends the value to Secret Manager but never writes it to the
# state file or the saved plan. (A plain `secret_data` would sit in the state in clear text.)
#
# Create or rotate:  TF_VAR_github_token=github_pat_... terraform apply
# For rotation also increase github_token_version, because Terraform can't compare a value it
# never stored.
resource "google_secret_manager_secret_version" "github_token" {
  count = local.git_enabled ? 1 : 0

  secret                 = google_secret_manager_secret.github_token.id
  secret_data_wo         = var.github_token
  secret_data_wo_version = var.github_token_version
}
