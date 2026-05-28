import os
from datetime import datetime, timezone
from google.cloud import bigquery

client = bigquery.Client(project=os.getenv('GCP_PROJECT_ID'))
TABLE_ID = f"{os.getenv('GCP_PROJECT_ID')}.{os.getenv('BQ_DATASET')}.{os.getenv('BQ_TABLE')}"


def write_to_bigquery(event: dict):
  event['inserted_at'] = datetime.now(timezone.utc).isoformat()
  errors = client.insert_rows_json(TABLE_ID, [event])
  if errors:
    print(f'BigQuery insert errors: {errors}')
  else:
    print(f'Inserted: {event.get("payment_id")} | status: {event.get("status")}')