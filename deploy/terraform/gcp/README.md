# Google Cloud Run Deployment (Terraform)

Deploys **Agent Communication Hub** to **Google Cloud Run** with:
- **TLS 1.3 Encryption in Transit** (`https://.../mcp`, `wss://.../ws`)
- **Secret Manager** for `HUB_API_KEY` (auto-generated if omitted)
- **Encrypted GCS Bucket** mounted at `/data` for SQLite + uploaded files (`public_access_prevention = "enforced"`)
- **Least-Privilege Service Account** with only `secretAccessor` and `objectAdmin` on the hub bucket

## Deploy Steps

```bash
export PROJECT_ID="your-gcp-project-id"
export REGION="us-central1"
export IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/agent-comm-hub/agent-comm-hub:v1.0.0"

# 1. Build & push container image with Cloud Build
gcloud builds submit --tag "${IMAGE}" ../../..

# 2. Deploy infrastructure with Terraform
terraform init
terraform apply \
  -var="project_id=${PROJECT_ID}" \
  -var="region=${REGION}" \
  -var="container_image=${IMAGE}"

# 3. Retrieve your generated HUB_API_KEY
gcloud secrets versions access latest --secret="agent-comm-hub-api-key"
```
