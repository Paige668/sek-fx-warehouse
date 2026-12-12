# Least privilege: two service accounts, each with only the roles its job needs, granted on
# the narrowest resource possible (bucket, dataset, repository) rather than the whole project.
# No service account keys are created anywhere: people and tools *impersonate* the accounts and
# get short-lived tokens instead, so there is no long-lived secret file to leak.

# ---------------------------------------------------------------------------------------
# Service accounts
# ---------------------------------------------------------------------------------------

resource "google_service_account" "airflow" {
  account_id   = "airflow"
  display_name = "Airflow: fx_daily DAG"
  description  = "Fetches Riksbank rates into the raw bucket, loads BigQuery raw, starts Dataform. Used through impersonation only."

  depends_on = [google_project_service.apis]
}

resource "google_service_account" "dataform" {
  account_id   = "dataform"
  display_name = "Dataform workflows"
  description  = "Runs the Dataform SQL in BigQuery: reads raw, writes staging, marts and assertions."

  depends_on = [google_project_service.apis]
}

# The Google-managed Dataform service agent: service-<project number>@gcp-sa-dataform.iam...
# Dataform uses it to reach GitHub and to impersonate our dataform service account. This
# resource makes sure it exists before we grant it roles (it is created lazily otherwise).
resource "google_project_service_identity" "dataform_agent" {
  provider = google-beta
  service  = "dataform.googleapis.com"

  depends_on = [google_project_service.apis]
}

# ---------------------------------------------------------------------------------------
# airflow: write raw files, load raw table, trigger Dataform, read marts for the final check
# ---------------------------------------------------------------------------------------

resource "google_project_iam_member" "airflow_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser" # run load and query jobs in this project
  member  = google_service_account.airflow.member
}

resource "google_storage_bucket_iam_member" "airflow_raw_objects" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectUser" # create, overwrite and read objects; no bucket admin
  member = google_service_account.airflow.member
}

resource "google_bigquery_dataset_iam_member" "airflow_raw_editor" {
  dataset_id = google_bigquery_dataset.this["raw"].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.airflow.member
}

resource "google_bigquery_dataset_iam_member" "airflow_marts_viewer" {
  dataset_id = google_bigquery_dataset.this["marts"].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = google_service_account.airflow.member
}

resource "google_dataform_repository_iam_member" "airflow_dataform_editor" {
  project    = var.project_id
  region     = var.region
  repository = google_dataform_repository.this.name
  role       = "roles/dataform.editor" # create compilation results and workflow invocations
  member     = google_service_account.airflow.member
}

# Dataform enforces "strict act-as mode": whoever starts a workflow must be allowed to act as
# the service account the workflow runs as. Otherwise anyone who can start a workflow could
# borrow the permissions of a more powerful account.
resource "google_service_account_iam_member" "airflow_acts_as_dataform" {
  service_account_id = google_service_account.dataform.name
  role               = "roles/iam.serviceAccountUser"
  member             = google_service_account.airflow.member
}

# ---------------------------------------------------------------------------------------
# dataform: read raw, write staging / marts / assertions
# ---------------------------------------------------------------------------------------

resource "google_project_iam_member" "dataform_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.dataform.member
}

resource "google_bigquery_dataset_iam_member" "dataform_raw_viewer" {
  dataset_id = google_bigquery_dataset.this["raw"].dataset_id
  role       = "roles/bigquery.dataViewer" # read-only: Dataform can never change raw data
  member     = google_service_account.dataform.member
}

resource "google_bigquery_dataset_iam_member" "dataform_editor" {
  for_each = toset(["staging", "marts", "assertions"])

  dataset_id = google_bigquery_dataset.this[each.key].dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.dataform.member
}

# ---------------------------------------------------------------------------------------
# Dataform service agent: impersonate the dataform account, read the GitHub token
# ---------------------------------------------------------------------------------------

# Both roles are required by strict act-as mode (Dataform docs, "Required roles").
resource "google_service_account_iam_member" "dataform_agent_on_dataform_sa" {
  for_each = toset([
    "roles/iam.serviceAccountUser",
    "roles/iam.serviceAccountTokenCreator",
  ])

  service_account_id = google_service_account.dataform.name
  role               = each.value
  member             = google_project_service_identity.dataform_agent.member
}

resource "google_secret_manager_secret_iam_member" "dataform_agent_reads_github_token" {
  secret_id = google_secret_manager_secret.github_token.id
  role      = "roles/secretmanager.secretAccessor" # this one secret only, not all secrets
  member    = google_project_service_identity.dataform_agent.member
}

# ---------------------------------------------------------------------------------------
# You: the local Airflow uses your gcloud login to impersonate the airflow account
# ---------------------------------------------------------------------------------------

# Even a project Owner needs this role explicitly to mint tokens for a service account.
resource "google_service_account_iam_member" "operator_impersonates_airflow" {
  service_account_id = google_service_account.airflow.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = var.operator_member
}
