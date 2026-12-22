terraform {
  required_version = ">= 1.6.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 5.30.0"
    }
    random = {
      source  = "hashicorp/random"
      version = ">= 3.6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  services = [
    "run.googleapis.com",
    "artifactregistry.googleapis.com",
    "secretmanager.googleapis.com",
    "storage.googleapis.com",
  ]
}

resource "google_project_service" "required" {
  for_each           = toset(local.services)
  service            = each.value
  disable_on_destroy = false
}

# 1. Artifact Registry for container images
resource "google_artifact_registry_repository" "hub" {
  location      = var.region
  repository_id = var.service_name
  description   = "Docker images for Agent Communication Hub"
  format        = "DOCKER"

  depends_on = [google_project_service.required]
}

# 2. Dedicated least-privilege Service Account
resource "google_service_account" "hub" {
  account_id   = "${var.service_name}-sa"
  display_name = "Agent Communication Hub Cloud Run SA"
}

# 3. Secret Manager for HUB_API_KEY (encrypted at rest, never plaintext)
resource "random_password" "api_key" {
  count   = var.hub_api_key == "" ? 1 : 0
  length  = 40
  special = false
}

resource "google_secret_manager_secret" "hub_api_key" {
  secret_id = "${var.service_name}-api-key"

  replication {
    auto {}
  }

  depends_on = [google_project_service.required]
}

resource "google_secret_manager_secret_version" "hub_api_key" {
  secret      = google_secret_manager_secret.hub_api_key.id
  secret_data = var.hub_api_key != "" ? var.hub_api_key : random_password.api_key[0].result
}

resource "google_secret_manager_secret_iam_member" "hub_secret_access" {
  secret_id = google_secret_manager_secret.hub_api_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.hub.email}"
}

# 4. Encrypted GCS Bucket mounted at /data for SQLite + uploaded files
resource "google_storage_bucket" "hub_data" {
  name                        = "${var.project_id}-${var.service_name}-data"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = var.force_destroy_data

  depends_on = [google_project_service.required]
}

resource "google_storage_bucket_iam_member" "hub_data_admin" {
  bucket = google_storage_bucket.hub_data.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.hub.email}"
}

# 5. Cloud Run v2 Service (TLS 1.3 HTTPS + WSS)
resource "google_cloud_run_v2_service" "hub" {
  name             = var.service_name
  location         = var.region
  ingress          = var.ingress
  deletion_protection = false

  template {
    service_account                  = google_service_account.hub.email
    session_affinity                 = true
    max_instance_request_concurrency = 80
    timeout                          = "300s"

    scaling {
      min_instance_count = var.min_instances
      max_instance_count = var.max_instances
    }

    volumes {
      name = "hub-data"
      gcs {
        bucket    = google_storage_bucket.hub_data.name
        read_only = false
      }
    }

    containers {
      image = var.container_image

      ports {
        container_port = 8000
      }

      resources {
        limits = {
          cpu    = var.cpu
          memory = var.memory
        }
      }

      env {
        name  = "HUB_DB_PATH"
        value = "/data/agent_hub.db"
      }
      env {
        name  = "HUB_FILES_DIR"
        value = "/data/files"
      }
      env {
        name  = "HUB_LOG_LEVEL"
        value = "INFO"
      }
      env {
        name = "HUB_API_KEY"
        value_source {
          secret_key_ref {
            secret  = google_secret_manager_secret.hub_api_key.secret_id
            version = "latest"
          }
        }
      }

      volume_mounts {
        name       = "hub-data"
        mount_path = "/data"
      }

      startup_probe {
        http_get {
          path = "/api/v1/health"
          port = 8000
        }
        initial_delay_seconds = 3
        period_seconds        = 5
        failure_threshold     = 6
      }
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.hub_secret_access,
    google_storage_bucket_iam_member.hub_data_admin,
  ]
}

# Allow HTTPS invocation when HUB_API_KEY handles application-level auth
resource "google_cloud_run_v2_service_iam_member" "public_invoker" {
  count    = var.allow_unauthenticated ? 1 : 0
  location = google_cloud_run_v2_service.hub.location
  name     = google_cloud_run_v2_service.hub.name
  role     = "roles/run.invoker"
  member   = "allUsers"
}

# 6. Optional Memorystore Redis for horizontal multi-instance pub/sub
resource "google_project_service" "redis" {
  count              = var.enable_redis ? 1 : 0
  service            = "redis.googleapis.com"
  disable_on_destroy = false
}

resource "google_redis_instance" "hub" {
  count          = var.enable_redis ? 1 : 0
  name           = "${var.service_name}-redis"
  tier           = "BASIC"
  memory_size_gb = 1
  region         = var.region

  depends_on = [google_project_service.redis]
}

# 7. Optional Google OAuth + JWT Secret for Multi-User Cloud Auth
resource "random_password" "jwt_secret" {
  count   = var.enable_google_oauth ? 1 : 0
  length  = 48
  special = false
}

resource "google_secret_manager_secret" "jwt_secret" {
  count     = var.enable_google_oauth ? 1 : 0
  secret_id = "${var.service_name}-jwt-secret"
  replication {
    auto {}
  }
  depends_on = [google_project_service.required]
}

resource "google_secret_manager_secret_version" "jwt_secret" {
  count       = var.enable_google_oauth ? 1 : 0
  secret      = google_secret_manager_secret.jwt_secret[0].id
  secret_data = random_password.jwt_secret[0].result
}
