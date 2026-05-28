# kafka-bigquery-payment-processing

A real-time payment event streaming pipeline built with FastAPI, Confluent Kafka, and BigQuery. Events flow from a REST API through Kafka then are grabbed by a consumer, and land in BigQuery for analytics. This can be run locally via terminals, locally in docker using docker compose, or deployed to GCP using Google Cloud Run Architecture. This requires a Kafka Cluster being set up via Confluent's Cloud hosting.

## Architecture

```
POST /payment
     │
     ▼
Cloud Run (FastAPI)
     │  publishes event
     ▼
Confluent Kafka
  ├── payments.initiated
  └── payments.status
     │  consumes events
     ▼
Cloud Run (Python consumer)
     │  inserts rows
     ▼
BigQuery (kafka_payments.payments)
```

## Tech Stack

- **FastAPI** — REST API, payment event producer
- **Confluent Kafka** — hosted event streaming (Confluent Cloud, Basic tier)
- **Python** — Kafka consumer, BigQuery writer
- **BigQuery** — cloud data warehouse, analytics layer
- **Docker** — containerized services
- **GCP Cloud Run** — serverless container hosting
- **GCP Artifact Registry** — Docker image registry

## Project Structure

```
kafka-bigquery-payment-processing/
├── api/
│   ├── main.py               # FastAPI app, REST endpoints
│   ├── producer.py           # Confluent Kafka producer
│   ├── models.py             # Pydantic models
│   ├── requirements.txt
│   └── Dockerfile
├── consumer/
│   ├── consumer.py           # Kafka consumer, polling loop
│   ├── bigquery_writer.py    # BigQuery insert logic
│   ├── requirements.txt
│   └── Dockerfile
├── docker-compose.yml
└── .env.example
```

## Local Development

### Prerequisites

- Python 3.11+
- Docker Desktop
- gcloud CLI authenticated (`gcloud auth application-default login`)
- Confluent Cloud account (free tier)
- GCP project with BigQuery API enabled

### Setup

1. Clone this repo

2. Copy the example env file and fill in your credentials:

```bash
cp .env.example .env
```

3. Create virtual environments and install dependencies:

```bash
# API
cd api
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Consumer
cd ../consumer
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

4. Set up Kafka Cluster and Topics on www.confluent.io

Topics: 'payments.initiated', 'payments.status'

### Run Without Docker

```bash
# Terminal 1 — API
cd api
source venv/bin/activate
uvicorn main:app --reload

# Terminal 2 — Consumer
cd consumer
source venv/bin/activate
python consumer.py
```

### Run With Docker Compose

```bash
docker-compose up --build
```

## BigQuery Schema

```sql
CREATE TABLE kafka_payments.payments (
  payment_id   STRING    NOT NULL,
  user_id      STRING    NOT NULL,
  amount       FLOAT64,
  currency     STRING,
  status       STRING,
  event_time   TIMESTAMP NOT NULL,
  inserted_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
PARTITION BY DATE(event_time);
```

### Test It

```bash
# Publish a payment event
curl -X POST http://localhost:8000/payment \
  -H "Content-Type: application/json" \
  -d '{"user_id": "usr_001", "amount": 49.99, "currency": "usd"}'

# Update payment status
curl -X POST http://localhost:8000/payment/{payment_id}/status \
  -H "Content-Type: application/json" \
  -d '{"status": "processed", "user_id": "usr_001"}'
```

## Cloud Deployment

### Prerequisites

- GCP project with Cloud Run and Artifact Registry APIs enabled
- Docker authenticated with GCP (`gcloud auth configure-docker us-central1-docker.pkg.dev`)

### Build and Push Images

```bash
# API
docker build --platform linux/amd64 \
  -t us-central1-docker.pkg.dev/YOUR_PROJECT_ID/kafka-bigquery-payment-processing/api:latest ./api
docker push us-central1-docker.pkg.dev/YOUR_PROJECT_ID/kafka-bigquery-payment-processing/api:latest

# Consumer
docker build --platform linux/amd64 \
  -t us-central1-docker.pkg.dev/YOUR_PROJECT_ID/kafka-bigquery-payment-processing/consumer:latest ./consumer
docker push us-central1-docker.pkg.dev/YOUR_PROJECT_ID/kafka-bigquery-payment-processing/consumer:latest
```

### Deploy to Cloud Run

```bash
# API
gcloud run deploy kafka-bigquery-payment-process-api \
  --image us-central1-docker.pkg.dev/YOUR_PROJECT_ID/kafka-bigquery-payment-processing/api:latest \
  --platform managed \
  --region us-central1 \
  --allow-unauthenticated \
  --service-account YOUR_SERVICE_ACCOUNT \
  --set-env-vars CONFLUENT_BOOTSTRAP_SERVERS=...,CONFLUENT_API_KEY=...,CONFLUENT_API_SECRET=...,GCP_PROJECT_ID=...,BQ_DATASET=kafka_payments,BQ_TABLE=payments

# Consumer
gcloud run deploy kafka-bigquery-payment-process-consumer \
  --image us-central1-docker.pkg.dev/YOUR_PROJECT_ID/kafka-bigquery-payment-processing/consumer:latest \
  --platform managed \
  --region us-central1 \
  --no-cpu-throttling \
  --service-account YOUR_SERVICE_ACCOUNT \
  --set-env-vars CONFLUENT_BOOTSTRAP_SERVERS=...,CONFLUENT_API_KEY=...,CONFLUENT_API_SECRET=...,GCP_PROJECT_ID=...,BQ_DATASET=kafka_payments,BQ_TABLE=payments
```

### Authentication

| Environment | Auth method |
|---|---|
| Local terminal | gcloud ADC (`gcloud auth application-default login`) |
| Local Docker | gcloud credentials mounted as volume |
| Cloud Run | Workload identity via service account — no files needed |

## Environment Variables

```bash
# .env.example
CONFLUENT_BOOTSTRAP_SERVERS=your-cluster.confluent.cloud:9092
CONFLUENT_API_KEY=your_api_key
CONFLUENT_API_SECRET=your_api_secret
GCP_PROJECT_ID=your_gcp_project_id
BQ_DATASET=kafka_payments
BQ_TABLE=payments
```

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Health check |
| POST | `/payment` | Publish a new payment event |
| POST | `/payment/{payment_id}/status` | Update payment status |

## Cleanup
To avoid ongoing charges, tear down resources when not in use.

### Delete the GCP Project
The fastest way to stop all GCP billing is to delete the entire project:

```bash
gcloud projects delete kafka-bigquery-payment-process
```

This permanently deletes all Cloud Run services, Artifact Registry images, BigQuery datasets, and service accounts in one command. You will be prompted to confirm. This cannot be undone.

Alternatively, to keep the project but stop individual services:

```bash
# Delete Cloud Run services
gcloud run services delete kafka-bigquery-payment-process-api --region us-central1
gcloud run services delete kafka-bigquery-payment-process-consumer --region us-central1

# Delete Artifact Registry images
gcloud artifacts repositories delete kafka-bigquery-payment-processing \
  --location us-central1
```

### Close the Confluent Cloud Cluster
Log in to confluent.io
Select your cluster
Go to Cluster Settings → Delete Cluster
Confirm deletion

If you want to keep your Confluent account but pause spending, delete the cluster and recreate it when needed. Basic clusters are cheap but not free once the $400 credit expires.

## Notes

- The consumer runs as a Cloud Run service with a lightweight HTTP health endpoint on port 8080. This satisfies Cloud Run's requirement that all services listen on a port, while the Kafka polling loop runs on the main thread.
- Docker images are built for `linux/amd64` to ensure compatibility with Cloud Run's infrastructure, regardless of the build machine architecture.
- BigQuery table is partitioned by `DATE(event_time)` for efficient date-range query performance (optional).