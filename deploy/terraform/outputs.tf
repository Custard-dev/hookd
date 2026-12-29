output "service_url" {
  description = "Cloud Run service URL."
  value       = google_cloud_run_v2_service.hookd.uri
}

output "service_account_email" {
  description = "Runtime service account email."
  value       = google_service_account.hookd.email
}
