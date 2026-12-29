variable "project_id" {
  description = "GCP project ID."
  type        = string
}

variable "region" {
  description = "GCP region for the Cloud Run service."
  type        = string
  default     = "asia-northeast1"
}

variable "service_name" {
  description = "Cloud Run service name."
  type        = string
  default     = "hookd"
}

variable "image" {
  description = "Container image URI (for example, Artifact Registry)."
  type        = string
}

variable "database_url_secret_id" {
  description = "Existing Secret Manager secret ID holding DATABASE_URL."
  type        = string
}

variable "api_key_secret_id" {
  description = "Optional Secret Manager secret ID holding API_KEY."
  type        = string
  default     = ""
}

variable "signing_secret_id" {
  description = "Optional Secret Manager secret ID holding SIGNING_SECRET."
  type        = string
  default     = ""
}

variable "allow_private_targets" {
  description = "Set true only when private or loopback webhook targets are intentional."
  type        = bool
  default     = false
}

variable "min_instances" {
  description = "Minimum Cloud Run instance count. Keep 0 for scale-to-zero, or 1+ for continuous background polling."
  type        = number
  default     = 0
}

variable "max_instances" {
  description = "Maximum Cloud Run instance count."
  type        = number
  default     = 2
}
