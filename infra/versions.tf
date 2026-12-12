terraform {
  # 1.11+ is needed for ephemeral variables and write-only arguments (see secrets.tf).
  required_version = ">= 1.11"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
    # Only for google_project_service_identity (iam.tf), which is still a beta resource.
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "~> 8.12"
    }
  }

  # State lives in the bucket created by bootstrap/, not on a laptop: it survives a lost
  # machine, is versioned, and the GCS backend takes a lock object while a command runs, so
  # two applies can't corrupt the state by writing at the same time.
  # The bucket name isn't known in advance, so it is passed in at init time ("partial config"):
  #   terraform init -backend-config=backend.hcl
  backend "gcs" {}
}

provider "google" {
  project = var.project_id
  region  = var.region

  # Bill API quota to this project, not to whatever project gcloud defaults to.
  user_project_override = true
  billing_project       = var.project_id

  default_labels = local.labels
}

provider "google-beta" {
  project = var.project_id
  region  = var.region

  user_project_override = true
  billing_project       = var.project_id

  default_labels = local.labels
}
