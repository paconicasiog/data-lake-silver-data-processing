import functools
import os
import time
from typing import NamedTuple

import functions_framework
import google.auth
import pyarrow as pa
import pyarrow.dataset as ds
from google.cloud import bigquery, bigquery_storage, storage

SCOPES = (
    # Drive is needed by queries that read Google Sheets external tables.
    "https://www.googleapis.com/auth/drive",
    "https://www.googleapis.com/auth/cloud-platform",
)
REQUIRED_ATTRIBUTES = ("dataset", "project_id", "gcs_bucket", "gcs_main_folder", "schema_type")

# Folder inside gcs_main_folder that holds the .sql files.
SQL_FOLDER = os.environ.get("SQL_FOLDER", "function_etl_sql_queries")

MAX_PARTITIONS = 10_000
# Up to this many rows are buffered per open partition: higher values use more memory.
MIN_ROWS_PER_GROUP = int(os.environ.get("MIN_ROWS_PER_GROUP", "10000"))
MAX_ROWS_PER_GROUP = 1_000_000
# Caps parallel downloads, and with them the batches held in memory.
MAX_DOWNLOAD_STREAMS = 8


class Clients(NamedTuple):
    bigquery: bigquery.Client
    bigquery_storage: bigquery_storage.BigQueryReadClient
    storage: storage.Client


@functools.lru_cache(maxsize=None)
def get_clients(project_id):
    """Create the Google Cloud clients once per instance and project."""
    credentials, _ = google.auth.default(scopes=SCOPES)
    return Clients(
        bigquery=bigquery.Client(credentials=credentials, project=project_id),
        bigquery_storage=bigquery_storage.BigQueryReadClient(credentials=credentials),
        storage=storage.Client(credentials=credentials, project=project_id),
    )


def parse_partition_cols(raw):
    """Parse a comma-separated list. Empty or "*" means no partitioning."""
    cols = [col.strip() for col in (raw or "").split(",")]
    return [col for col in cols if col and col != "*"]


def validate_query_schema(bq_schema, partition_cols):
    """Reject unsupported results before downloading or replacing anything."""
    names = {field.name for field in bq_schema}
    missing = [col for col in partition_cols if col not in names]
    if missing:
        raise ValueError(f"Partition columns not found in the query result: {missing}")

    def interval_fields(fields, prefix=""):
        for field in fields:
            if field.field_type == "INTERVAL":
                yield prefix + field.name
            yield from interval_fields(field.fields, f"{prefix}{field.name}.")

    intervals = list(interval_fields(bq_schema))
    if intervals:
        raise ValueError(f"INTERVAL cannot be stored as Parquet, CAST these columns to STRING: {intervals}")


def build_target_schema(source_schema, partition_cols):
    """Return the Parquet schema and the names of the columns to partition by.

    Partition columns holding a DATETIME/TIMESTAMP get a "<name>_part" date column.
    """
    fields = []
    final_partition_cols = []
    for field in source_schema:
        arrow_type = field.type
        if pa.types.is_timestamp(arrow_type):
            arrow_type = pa.timestamp("us")
        elif pa.types.is_decimal256(arrow_type):
            arrow_type = pa.decimal128(38, 9)
        fields.append(pa.field(field.name, arrow_type))

        if field.name in partition_cols:
            if pa.types.is_timestamp(arrow_type):
                part_col = f"{field.name}_part"
                fields.append(pa.field(part_col, pa.date32()))
                final_partition_cols.append(part_col)
            else:
                final_partition_cols.append(field.name)
    return pa.schema(fields), final_partition_cols


def transform_batch(batch, target_schema):
    """Cast a batch to the target schema, deriving the "<name>_part" columns."""
    source_names = set(batch.schema.names)
    columns = []
    for field in target_schema:
        if field.name in source_names:
            column = batch.column(field.name)
        else:
            # safe=False drops the time of day, which a safe cast rejects.
            source = batch.column(field.name.removesuffix("_part")).cast(pa.timestamp("us"))
            column = source.cast(pa.date32(), safe=False)
        columns.append(column if column.type == field.type else column.cast(field.type))
    return pa.RecordBatch.from_arrays(columns, schema=target_schema)


def write_parquet(batches, destination_path, file_prefix, partition_cols):
    """Stream batches to Parquet, replacing every partition they touch.

    Returns the number of rows. An empty result writes and deletes nothing.
    """
    batches = (batch for batch in batches if batch.num_rows)
    first = next(batches, None)
    if first is None:
        return 0

    target_schema, final_partition_cols = build_target_schema(first.schema, partition_cols)
    rows = 0

    def transformed():
        nonlocal rows, first
        batch, first = first, None
        while batch is not None:
            rows += batch.num_rows
            yield transform_batch(batch, target_schema)
            batch = next(batches, None)

    partitioning = None
    if final_partition_cols:
        partitioning = ds.partitioning(
            pa.schema([target_schema.field(col) for col in final_partition_cols]), flavor="hive"
        )

    parquet_format = ds.ParquetFileFormat()
    ds.write_dataset(
        pa.RecordBatchReader.from_batches(target_schema, transformed()),
        destination_path,
        format=parquet_format,
        # Keeps TIME columns annotated as in the files written so far.
        file_options=parquet_format.make_write_options(write_time_adjusted_to_utc=True),
        partitioning=partitioning,
        basename_template=f"{file_prefix}_{{i}}.parquet",
        existing_data_behavior="delete_matching",
        max_partitions=MAX_PARTITIONS,
        min_rows_per_group=MIN_ROWS_PER_GROUP,
        max_rows_per_group=MAX_ROWS_PER_GROUP,
    )
    return rows


# Triggered from a message on a Cloud Pub/Sub topic.
@functions_framework.cloud_event
def main(cloud_event):
    message = cloud_event.data["message"]
    attributes = message["attributes"]
    dataset_id = attributes.get("dataset")

    def log(text):
        print(f"MessageId: {message['messageId']} | DatasetId: {dataset_id} - {text}")

    try:
        # An empty value would change the destination path, whose content is replaced.
        missing = [name for name in REQUIRED_ATTRIBUTES if not attributes.get(name)]
        if missing:
            raise ValueError(f"Missing message attributes: {missing}")

        bucket_name = attributes["gcs_bucket"]
        main_folder = attributes["gcs_main_folder"]
        partition_cols = parse_partition_cols(attributes.get("partition_cols"))
        destination_path = f"gs://{bucket_name}/{main_folder}/{attributes['schema_type']}/{dataset_id}"
        log(f"Starting processing | Destination: {destination_path} | Partition columns: {partition_cols}")

        clients = get_clients(attributes["project_id"])

        query_path = f"{main_folder}/{SQL_FOLDER}/{dataset_id}.sql"
        log(f"Loading SQL query from '{query_path}'")
        sql_query = clients.storage.bucket(bucket_name).blob(query_path).download_as_text()

        start_time = time.monotonic()
        result = clients.bigquery.query(sql_query).result()
        log(f"BigQuery query completed in {time.monotonic() - start_time:.2f}s")
        validate_query_schema(result.schema, partition_cols)

        start_time = time.monotonic()
        batches = result.to_arrow_iterable(
            bqstorage_client=clients.bigquery_storage,
            max_stream_count=MAX_DOWNLOAD_STREAMS,
        )
        rows = write_parquet(batches, destination_path, dataset_id, partition_cols)
        if rows:
            log(f"{rows} rows downloaded and written as Parquet in {time.monotonic() - start_time:.2f}s")
        else:
            log("WARNING: the query returned no rows, existing Parquet files were left untouched")
    except Exception as e:
        log(f"Error during processing: {e}")
        raise
