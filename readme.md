# 1. Set your project (if not already)
gcloud config set project YOUR_PROJECT_ID

# 2. Deploy directly from source
gcloud run deploy cloud-socket-test \
  --source . \
  --region us-central1 \
  --max-instances=1 \
  --timeout=3600 \
  --session-affinity \
  --allow-unauthenticated
