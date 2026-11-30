output "project_id" {
  value = var.project_id
}

output "region" {
  value = var.region
}

output "raw_bucket" {
  value = google_storage_bucket.raw.name
}

output "datasets" {
  value = { for key, dataset in google_bigquery_dataset.lab : key => dataset.dataset_id }
}

output "runtime_service_account" {
  value = google_service_account.runtime.email
}
