variable "project_id" {
  description = "The GCP project ID (not the project name or number)."
  type        = string
}

variable "region" {
  description = "Region for every resource. europe-north1 (Finland) is the closest region to Sweden that offers all services used here."
  type        = string
  default     = "europe-north1"
}
