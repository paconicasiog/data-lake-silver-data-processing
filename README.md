# Data Lake Silver Data Processing

An event-driven Google Cloud Function / Cloud Run function designed for the **Silver layer** of a Medallion Architecture data lake.

Triggered by **Google Cloud Pub/Sub** messages, this service retrieves SQL query definitions from Google Cloud Storage, executes the query against Google BigQuery, streams the result as Apache Arrow batches, creates partition columns dynamically, and writes the partitioned Parquet dataset back to Cloud Storage, replacing the previous files.

---

## Architecture Overview

```
[Cloud Pub/Sub Message] 
           │
           ▼
[Cloud Event Trigger (functions-framework)]
           │
           ├── 1. Read parameters (dataset, bucket, partition_cols, schema_type, etc.)
           ├── 2. Fetch SQL query file from GCS: gs://<bucket>/<main_folder>/function_etl_sql_queries/<dataset>.sql
           ├── 3. Execute query on Google BigQuery
           ├── 4. Stream the result as Arrow batches (BigQuery Storage API) & cast types
           │      (Generates <column>_part date partition for DATETIME/TIMESTAMP columns)
           └── 5. Write each batch as it arrives, replacing the Parquet files in GCS:
                  gs://<bucket>/<main_folder>/<schema_type>/<dataset>/
```

---

## Features

- **Decoupled SQL Logic**: ETL query logic lives in `.sql` scripts stored in Cloud Storage (`function_etl_sql_queries/`), avoiding hard-coded business rules in code.
- **Dynamic Partitioning**: Automatically detects if partition columns are `DATETIME` or `TIMESTAMP`, creates corresponding date-level partition fields (`<col>_part`), and partitions the Parquet dataset accordingly.
- **Native Arrow Types**: Uses the Arrow types returned by BigQuery, including arrays and structs, without going through pandas.
- **Streaming**: Batches are written as they are downloaded, so the full result is never loaded at once. Memory depends mostly on the number of partitions written: up to `MIN_ROWS_PER_GROUP` rows are buffered for each one.
- **Replace on Every Run**: Uses PyArrow's `delete_matching` behavior. See below.

### How files are replaced

- Every partition present in the query result is emptied and rewritten, so the query must return **complete partitions**. Without partition columns, the whole dataset folder is replaced.
- Partitions that are not in the query result are kept.
- If the query returns no rows, nothing is written or deleted, and a warning is logged.
- The replacement is not atomic. If a run fails while writing, the affected partitions stay incomplete until the next successful run, so load the files into BigQuery only after the function succeeds.

---

## Quick Start

`examples/orders.sql` reads a BigQuery public dataset, so you can try the function in your own project. Use a bucket in the `US` location, or adapt the query to your own tables.

1. Create a topic and upload the query:
   ```bash
   gcloud pubsub topics create YOUR_PUBSUB_TOPIC_NAME
   gcloud storage cp examples/orders.sql gs://YOUR_BUCKET/silver_data/function_etl_sql_queries/orders.sql
   ```
2. Deploy the function (see [Deployment](#deployment-to-google-cloud-functions-2nd-gen)).
3. Publish a message:
   ```bash
   gcloud pubsub topics publish YOUR_PUBSUB_TOPIC_NAME \
     --attribute=dataset=orders,project_id=YOUR_PROJECT,gcs_bucket=YOUR_BUCKET,gcs_main_folder=silver_data,schema_type=data_facts,partition_cols=created_at
   ```

The Parquet files appear in `gs://YOUR_BUCKET/silver_data/data_facts/orders/created_at_part=YYYY-MM-DD/`.

To add a dataset, upload another `<dataset>.sql` and publish a message with its name. No code changes are needed.

---

## Configuration

Everything that depends on the environment arrives in the message attributes below. These optional environment variables adjust the function itself:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `SQL_FOLDER` | `function_etl_sql_queries` | Folder inside `gcs_main_folder` that holds the `.sql` files |
| `MIN_ROWS_PER_GROUP` | `10000` | Rows buffered per partition before writing. Lower it to use less memory, raise it for larger row groups |

---

## Pub/Sub Message Event Specification

The function triggers upon receiving a CloudEvent containing a Pub/Sub message. The message attributes dictionary must provide the following keys:

| Attribute | Type | Required | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `dataset` | String | Yes | Name of the dataset and SQL file (without `.sql`) | `orders` |
| `project_id` | String | Yes | Google Cloud Project ID hosting BigQuery / Storage | `my-gcp-project` |
| `gcs_bucket` | String | Yes | Target Cloud Storage bucket name | `my-data-lake-bucket` |
| `gcs_main_folder` | String | Yes | Root directory inside the GCS bucket | `silver_data` |
| `schema_type` | String | Yes | Classification/layer folder (e.g. `data_facts`, `dimensions`) | `data_facts` |
| `partition_cols` | String | Optional | Comma-separated list of columns to partition by, or empty / `*` | `created_at` |

### Sample Payload

```json
{
  "message": {
    "attributes": {
      "dataset": "orders",
      "gcs_bucket": "my-data-lake-bucket",
      "gcs_main_folder": "silver_data",
      "project_id": "my-gcp-project",
      "schema_type": "data_facts",
      "partition_cols": "created_at"
    },
    "messageId": "1234567890",
    "publishTime": "2026-01-01T12:00:00.000Z"
  }
}
```

---

## BigQuery to PyArrow Type Mapping

The function ensures strict type conversion between Google BigQuery types and PyArrow schema types:

| BigQuery Type | PyArrow Type |
| :--- | :--- |
| `BIGNUMERIC` / `NUMERIC` | `pa.decimal128(38, 9)` (fails if a `BIGNUMERIC` needs more than 9 decimals) |
| `BOOLEAN` | `pa.bool_()` |
| `BYTES` | `pa.binary()` |
| `DATE` | `pa.date32()` |
| `DATETIME` | `pa.timestamp('us')` |
| `FLOAT64` / `FLOAT` | `pa.float64()` |
| `GEOGRAPHY` / `JSON` / `STRING` | `pa.string()` |
| `INTEGER` | `pa.int64()` |
| `INTERVAL` | Not supported, cast it to `STRING` in the query |
| `ARRAY` | `pa.list_` |
| `STRUCT` | `pa.struct` |
| `TIME` | `pa.time64('us')` |
| `TIMESTAMP` | `pa.timestamp('us')` (UTC, without time zone) |

---

## Local Development & Testing

### Prerequisites

- Python 3.11+
- Google Cloud SDK (`gcloud`) installed and authenticated

### Setup

1. Clone repository:
   ```bash
   git clone https://github.com/<owner>/data-lake-silver-data-processing.git
   cd data-lake-silver-data-processing
   ```

2. Create virtual environment and install dependencies:
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

3. Authenticate with GCP:
   ```bash
   gcloud auth application-default login
   ```

### Running the Tests

The tests do not need access to GCP:
```bash
pip install -r requirements-dev.txt
pytest
```

### Running Locally with Functions Framework

Start the local server:
```bash
functions-framework --target=main --signature-type=cloudevent --port=8081
```

Trigger a test CloudEvent using `curl`:
```bash
curl -m 120 -X POST localhost:8081 \
  -H "Content-Type: application/json" \
  -H "ce-id: 1234567890" \
  -H "ce-specversion: 1.0" \
  -H "ce-type: google.cloud.pubsub.topic.v1.messagePublished" \
  -H "ce-time: 2026-01-01T12:00:00Z" \
  -H "ce-source: //pubsub.googleapis.com/projects/my-gcp-project/topics/silver-trigger" \
  -d @examples/event.json
```

---

## Deployment to Google Cloud Functions (2nd Gen)

Besides running queries and reading the source tables, the function's service account needs:

- `bigquery.readsessions.create` and `bigquery.readsessions.getData` (role *BigQuery Read Session User*) to download through the BigQuery Storage API.
- `storage.objects.delete` on the bucket, to replace the previous Parquet files.

```bash
gcloud functions deploy data-lake-silver-data-processing \
  --gen2 \
  --runtime=python311 \
  --region=YOUR_REGION \
  --source=. \
  --entry-point=main \
  --trigger-topic=YOUR_PUBSUB_TOPIC_NAME \
  --memory=2GiB \
  --timeout=540s
```

---

## License

This project is licensed under the [MIT License](LICENSE).
