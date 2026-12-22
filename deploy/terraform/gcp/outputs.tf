output "service_url" {
  description = "HTTPS URL for Mission Control Web UI and REST API"
  value       = google_cloud_run_v2_service.hub.uri
}

output "mcp_endpoint" {
  description = "Encrypted Streamable HTTP MCP endpoint"
  value       = "${google_cloud_run_v2_service.hub.uri}/mcp"
}

output "websocket_url" {
  description = "Encrypted WSS WebSocket endpoint"
  value       = replace(google_cloud_run_v2_service.hub.uri, "https://", "wss://")
}

output "api_key_secret_id" {
  description = "Secret Manager ID storing HUB_API_KEY"
  value       = google_secret_manager_secret.hub_api_key.secret_id
}

output "data_bucket" {
  description = "Encrypted GCS bucket mounted at /data"
  value       = google_storage_bucket.hub_data.name
}
