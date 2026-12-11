# Dashboard service (local or Cloud Run)

Read-only. Serves `static/index.html` and `GET /api/status`. Rebuild the page with
`python3 dashboard/build_dashboard.py` (copies it to `docs/` and `service/static/`).

## Run locally against the real data

```bash
pip install flask pymongo google-cloud-storage
gcloud auth application-default login        # project owner account
read -rs "MONGODB_URI?Paste the READ-ONLY connection string: "; export MONGODB_URI
python3 app.py                                # open http://127.0.0.1:8080
```

`FAKE_DATA=1 python3 app.py` serves synthetic data (layout test only).

## Deploy to Cloud Run

One-time Atlas setup: create a read-only database user (Database Access, role `read` on
database `radar`) and allow the Cloud Run egress addresses (Network Access). Cloud Run has no fixed
outbound IP, so this means 0.0.0.0/0 for the grading period. Use a strong password and remove the
entry afterward.

```bash
gcloud config set project supply-chain-radar-514505
gcloud services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com secretmanager.googleapis.com

read -rs "URI?Paste the READ-ONLY connection string: "; printf %s "$URI" | gcloud secrets create radar-mongo-ro --data-file=-; unset URI

PN=$(gcloud projects describe supply-chain-radar-514505 --format='value(projectNumber)')
SA="${PN}-compute@developer.gserviceaccount.com"
gcloud secrets add-iam-policy-binding radar-mongo-ro --member="serviceAccount:$SA" --role=roles/secretmanager.secretAccessor
gcloud storage buckets add-iam-policy-binding gs://scalable-gdelt-raw-1 --member="serviceAccount:$SA" --role=roles/storage.objectViewer

cd service
gcloud run deploy radar-dashboard --source . --region us-central1 --allow-unauthenticated \
  --max-instances 2 --memory 512Mi --set-secrets MONGODB_URI=radar-mongo-ro:latest
```

Cost controls: scale to zero (no idle charge), at most 2 instances, 30-second response cache, no
write endpoints. To take it offline: `gcloud run services delete radar-dashboard --region us-central1`.
