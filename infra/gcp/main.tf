locals {
  services = toset([
    "bigquery.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "logging.googleapis.com",
    "storage.googleapis.com",
  ])
  datasets = toset(["taxi_staging", "taxi_predictions"])
  labels   = { application = "nyc-taxi-gcp-lab" }
}

resource "google_project_service" "lab" {
  for_each           = local.services
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

resource "google_storage_bucket" "raw" {
  name                        = "${var.project_id}-taxi-raw"
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  labels                      = local.labels

  # The small lab input can be reproduced from the public source.
  soft_delete_policy {
    retention_duration_seconds = 0
  }

  lifecycle_rule {
    condition {
      age = 14
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.lab["storage.googleapis.com"]]
}

resource "google_bigquery_dataset" "lab" {
  for_each                    = local.datasets
  dataset_id                  = each.key
  location                    = var.region
  default_table_expiration_ms = 1209600000
  delete_contents_on_destroy  = false
  labels                      = local.labels

  depends_on = [google_project_service.lab["bigquery.googleapis.com"]]
}

resource "google_service_account" "runtime" {
  account_id   = "taxi-batch-runtime"
  display_name = "NYC Taxi batch runtime"

  depends_on = [google_project_service.lab["iam.googleapis.com"]]
}

resource "google_service_account_iam_member" "operator" {
  service_account_id = google_service_account.runtime.name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "user:${var.operator_email}"

  depends_on = [google_project_service.lab["iamcredentials.googleapis.com"]]
}

resource "google_project_iam_member" "jobs" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = google_service_account.runtime.member
}

resource "google_storage_bucket_iam_member" "runtime" {
  for_each = toset(["roles/storage.objectCreator", "roles/storage.objectViewer"])
  bucket   = google_storage_bucket.raw.name
  role     = each.key
  member   = google_service_account.runtime.member
}

resource "google_bigquery_dataset_iam_member" "runtime" {
  for_each   = google_bigquery_dataset.lab
  project    = var.project_id
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = google_service_account.runtime.member
}
