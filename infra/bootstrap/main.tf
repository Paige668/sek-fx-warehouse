# One-time bootstrap: the Cloud Storage bucket that holds the Terraform state of ../ (the main
# stack).
#
# Chicken-and-egg: a bucket can't hold its own state before it exists, so this tiny stack keeps
# a *local* state file (terraform.tfstate in this folder, git-ignored). It manages exactly one
# bucket, so losing that local file is harmless: `terraform import` brings the bucket back.

terraform {
  required_version = ">= 1.11"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.12"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region

  # Bill API quota to this project instead of whatever project gcloud happens to default to.
  user_project_override = true
  billing_project       = var.project_id

  default_labels = {
    project    = "sek-fx-warehouse"
    managed_by = "terraform"
  }
}

resource "google_project_service" "storage" {
  service = "storage.googleapis.com"

  # Never switch the API off on destroy; other things in the project may use it.
  disable_on_destroy = false
}

resource "google_storage_bucket" "tfstate" {
  name          = "${var.project_id}-tfstate"
  location      = upper(var.region)
  storage_class = "STANDARD"

  uniform_bucket_level_access = true       # IAM only, no per-object ACLs
  public_access_prevention    = "enforced" # state can contain sensitive values: never public

  # Every state write creates a new object version, so a bad apply can be rolled back by
  # restoring an older version. Old versions are pruned to keep the bucket small.
  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      with_state         = "ARCHIVED"
      num_newer_versions = 20
    }
    action {
      type = "Delete"
    }
  }

  # The state bucket must outlive everything else: refuse to destroy it by accident.
  # (To really remove it, delete this block first, then run `terraform destroy` here.)
  lifecycle {
    prevent_destroy = true
  }

  depends_on = [google_project_service.storage]
}
