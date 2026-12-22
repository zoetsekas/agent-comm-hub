variable "project_id" {
  description = "GCP Project ID"
  type        = string
}

variable "region" {
  description = "GCP Region (e.g. us-central1)"
  type        = string
  default     = "us-central1"
}

variable "service_name" {
  description = "Cloud Run service and resource name prefix"
  type        = string
  default     = "agent-comm-hub"
}

variable "container_image" {
  description = "Full Artifact Registry container image URI"
  type        = string
}

variable "hub_api_key" {
  description = "Optional HUB_API_KEY; auto-generated in Secret Manager if empty"
  type        = string
  default     = ""
  sensitive   = true
}

variable "ingress" {
  description = "Cloud Run ingress setting (INGRESS_TRAFFIC_ALL or INGRESS_TRAFFIC_INTERNAL_ONLY)"
  type        = string
  default     = "INGRESS_TRAFFIC_ALL"
}

variable "allow_unauthenticated" {
  description = "Allow unauthenticated HTTPS requests (protected by HUB_API_KEY)"
  type        = bool
  default     = true
}

variable "min_instances" {
  description = "Minimum Cloud Run instances (1 keeps in-memory broker warm)"
  type        = number
  default     = 1
}

variable "max_instances" {
  description = "Maximum Cloud Run instances"
  type        = number
  default     = 1
}

variable "cpu" {
  description = "CPU limit for the hub container"
  type        = string
  default     = "1"
}

variable "memory" {
  description = "Memory limit for the hub container"
  type        = string
  default     = "512Mi"
}

variable "force_destroy_data" {
  description = "Allow Terraform destroy to delete the GCS data bucket"
  type        = bool
  default     = false
}

variable "enable_redis" {
  description = "Provision Memorystore Redis for multi-instance horizontal scaling"
  type        = bool
  default     = false
}

variable "enable_google_oauth" {
  description = "Enable multi-user Google OAuth + Personal Access Tokens"
  type        = bool
  default     = false
}

variable "google_client_id" {
  description = "Google OAuth 2.0 Client ID"
  type        = string
  default     = ""
}

variable "google_client_secret" {
  description = "Google OAuth 2.0 Client Secret"
  type        = string
  default     = ""
  sensitive   = true
}
