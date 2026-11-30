variable "project_id" {
  description = "Existing Google Cloud project with active billing."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "Provide a Google Cloud project ID."
  }
}

variable "region" {
  description = "Single Google Cloud region for both Cloud Storage and BigQuery."
  type        = string
  default     = "us-central1"
}

variable "operator_email" {
  description = "Google identity permitted to impersonate the lab runtime service account."
  type        = string

  validation {
    condition     = can(regex("^[^@ ]+@[^@ ]+$", var.operator_email))
    error_message = "Provide the Google identity email address."
  }
}
