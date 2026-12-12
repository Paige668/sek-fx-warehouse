resource "google_dataform_repository" "this" {
  name         = var.dataform_repository_id
  region       = var.region
  display_name = "SEK FX warehouse"

  # Workflows run as our own least-privilege account instead of the broad default identity.
  service_account = google_service_account.dataform.email

  # workflow_settings.yaml in Git only has a placeholder project, so the same code can be
  # deployed to any project. Compilations started from the Dataform UI get the real project id
  # from here; Airflow passes it in its own compilation request.
  workspace_compilation_overrides {
    default_database = var.project_id
  }

  dynamic "git_remote_settings" {
    for_each = local.git_enabled ? [1] : []
    content {
      url                                 = var.github_repo_url
      default_branch                      = var.github_default_branch
      authentication_token_secret_version = google_secret_manager_secret_version.github_token[0].name
    }
  }

  # Also delete workspaces and other child resources, so `terraform destroy` works in one go.
  deletion_policy = "FORCE"

  depends_on = [
    google_project_service.apis,
    # Strict act-as mode checks these when a repository with a service account is created.
    google_service_account_iam_member.dataform_agent_on_dataform_sa,
    google_secret_manager_secret_iam_member.dataform_agent_reads_github_token,
  ]
}
