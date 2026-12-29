locals {
  secret_env = merge(
    {
      DATABASE_URL = var.database_url_secret_id
    },
    var.api_key_secret_id != "" ? { API_KEY = var.api_key_secret_id } : {},
    var.signing_secret_id != "" ? { SIGNING_SECRET = var.signing_secret_id } : {},
  )
}

resource "google_service_account" "hookd" {
  account_id   = var.service_name
  display_name = "hookd Cloud Run runtime"
}

resource "google_secret_manager_secret_iam_member" "hookd_secrets" {
  for_each = local.secret_env

  secret_id = each.value
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.hookd.email}"
}

resource "google_cloud_run_v2_service" "hookd" {
  name     = var.service_name
  location = var.region
  ingress  = "INGRESS_TRAFFIC_ALL"

  template {
    service_account = google_service_account.hookd.email
    timeout         = "60s"

    scaling {
      min_instance_count = var.min_instances
      max_instance_count = var.max_instances
    }

    containers {
      image = var.image

      ports {
        container_port = 8080
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "256Mi"
        }
        # Keep CPU allocated so the background worker continues polling between requests.
        cpu_idle = false
      }

      env {
        name  = "ALLOW_PRIVATE_TARGETS"
        value = tostring(var.allow_private_targets)
      }

      dynamic "env" {
        for_each = local.secret_env
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = env.value
              version = "latest"
            }
          }
        }
      }

      startup_probe {
        http_get {
          path = "/healthz"
          port = 8080
        }
        period_seconds    = 5
        failure_threshold = 6
      }

      liveness_probe {
        http_get {
          path = "/healthz"
          port = 8080
        }
        period_seconds = 15
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.hookd_secrets]
}
