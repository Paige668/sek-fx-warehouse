variable "project_id" {
  description = "The GCP project ID (not the project name or number)."
  type        = string
}

variable "region" {
  description = "Region for every resource, including the BigQuery datasets. europe-north1 (Finland) is the closest region to Sweden that offers all services used here."
  type        = string
  default     = "europe-north1"
}

variable "operator_member" {
  description = "The person who runs the local Airflow and may impersonate its service account, e.g. \"user:you@example.com\"."
  type        = string

  validation {
    condition     = can(regex("^(user|group):", var.operator_member))
    error_message = "operator_member must look like \"user:you@example.com\" or \"group:team@example.com\"."
  }
}

variable "dataform_repository_id" {
  description = "Name of the Dataform repository in GCP."
  type        = string
  default     = "sek-fx-warehouse"
}

variable "github_repo_url" {
  description = "HTTPS URL of the GitHub repository Dataform reads from, e.g. https://github.com/you/sek-fx-warehouse.git. Leave empty to create the Dataform repository without a Git connection."
  type        = string
  default     = ""
}

variable "github_default_branch" {
  description = "Branch Dataform compiles from."
  type        = string
  default     = "main"
}

variable "github_token" {
  description = "GitHub fine-grained personal access token for Dataform. Needed only on the apply that creates the secret version, or when rotating it (then also bump github_token_version). Pass it as TF_VAR_github_token; it is never written to the state or plan."
  type        = string
  default     = null
  sensitive   = true
  ephemeral   = true
}

variable "github_token_version" {
  description = "Increase by one to push a new github_token into Secret Manager."
  type        = number
  default     = 1
}
