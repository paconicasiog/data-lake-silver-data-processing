import datetime as dt
import sys
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import pytest
from cloudevents.http import CloudEvent
from google.cloud.bigquery import SchemaField

sys.path.insert(0, str(Path(__file__).parents[1]))
import main  # noqa: E402

UTC = dt.timezone.utc


def files_in(path):
    return sorted(str(p.relative_to(path)) for p in Path(path).rglob("*.parquet"))


def id_batch(ids, days):
    return pa.record_batch({"id": pa.array(ids, pa.int64()), "day": pa.array(days, pa.string())})


@pytest.mark.parametrize(
    "raw, expected",
    [(None, []), ("", []), ("*", []), (" ", []), ("a", ["a"]), ("a, b", ["a", "b"])],
)
def test_parse_partition_cols(raw, expected):
    assert main.parse_partition_cols(raw) == expected


def test_types_and_nulls(tmp_path):
    batch = pa.record_batch(
        {
            "ts": pa.array([dt.datetime(2024, 1, 1, 23, 59, 59, 5, UTC), None], pa.timestamp("us", "UTC")),
            "num": pa.array([Decimal("1.500000000"), None], pa.decimal128(38, 9)),
            "bignum": pa.array([Decimal("2.25"), None], pa.decimal256(76, 38)),
            "t": pa.array([dt.time(1, 2, 3), None], pa.time64("us")),
            "tags": pa.array([["a", "b"], []], pa.list_(pa.string())),
            "info": pa.array([{"x": 1}, None], pa.struct([("x", pa.int64())])),
        }
    )
    assert main.write_parquet([batch], str(tmp_path), "t", []) == 2

    table = pq.ParquetFile(tmp_path / "t_0.parquet").read()
    assert table.schema.field("ts").type == pa.timestamp("us")
    assert table.schema.field("bignum").type == pa.decimal128(38, 9)
    parquet_schema = str(pq.ParquetFile(tmp_path / "t_0.parquet").schema)
    assert "t (Time(isAdjustedToUTC=true, timeUnit=microseconds))" in parquet_schema
    assert table.to_pylist() == [
        {
            "ts": dt.datetime(2024, 1, 1, 23, 59, 59, 5),
            "num": Decimal("1.5"),
            "bignum": Decimal("2.25"),
            "t": dt.time(1, 2, 3),
            "tags": ["a", "b"],
            "info": {"x": 1},
        },
        {"ts": None, "num": None, "bignum": None, "t": None, "tags": [], "info": None},
    ]


@pytest.mark.parametrize("tz", [None, "UTC"])
def test_date_partition_from_timestamp(tmp_path, tz):
    values = [
        dt.datetime(2024, 1, 1, 23, 59, 59, 999999),
        dt.datetime(1969, 12, 31, 12, 0),  # before the epoch
        dt.datetime(9999, 12, 31),  # out of range for nanoseconds
        None,
    ]
    batch = pa.record_batch({"created_at": pa.array(values, pa.timestamp("us")).cast(pa.timestamp("us", tz))})
    main.write_parquet([batch], str(tmp_path), "t", ["created_at"])
    assert files_in(tmp_path) == [
        "created_at_part=1969-12-31/t_0.parquet",
        "created_at_part=2024-01-01/t_0.parquet",
        "created_at_part=9999-12-31/t_0.parquet",
        "created_at_part=__HIVE_DEFAULT_PARTITION__/t_0.parquet",
    ]


def test_rerun_replaces_touched_partitions_only(tmp_path):
    main.write_parquet([id_batch([1, 2, 3], ["a", "a", "b"])], str(tmp_path), "t", ["day"])
    (tmp_path / "day=a" / "t_1.parquet").write_bytes(b"leftover")

    main.write_parquet([id_batch([9], ["a"])], str(tmp_path), "t", ["day"])
    assert files_in(tmp_path) == ["day=a/t_0.parquet", "day=b/t_0.parquet"]
    rows = ds.dataset(tmp_path, partitioning="hive").to_table().to_pylist()
    assert sorted((r["id"], r["day"]) for r in rows) == [(3, "b"), (9, "a")]


def test_rerun_replaces_unpartitioned_dataset(tmp_path):
    (tmp_path / "t_1.parquet").write_bytes(b"leftover")
    main.write_parquet([id_batch([1], ["a"]), id_batch([2], ["b"])], str(tmp_path), "t", [])
    assert files_in(tmp_path) == ["t_0.parquet"]


def test_more_partitions_than_open_files_keeps_every_row(tmp_path):
    days = [str(i) for i in range(1500)]
    batches = [id_batch([n * 1500 + i for i in range(1500)], days) for n in range(3)]
    for _ in range(2):
        assert main.write_parquet(iter(batches), str(tmp_path), "t", ["day"]) == 4500
        ids = ds.dataset(tmp_path, partitioning="hive").to_table()["id"].to_pylist()
        assert sorted(ids) == list(range(4500))


def test_empty_result_keeps_existing_files(tmp_path):
    main.write_parquet([id_batch([1], ["a"])], str(tmp_path), "t", [])
    assert main.write_parquet([id_batch([], [])], str(tmp_path), "t", []) == 0
    assert main.write_parquet([], str(tmp_path), "t", []) == 0
    assert files_in(tmp_path) == ["t_0.parquet"]


def test_validate_query_schema():
    schema = [
        SchemaField("id", "INTEGER"),
        SchemaField("r", "RECORD", fields=[SchemaField("span", "INTERVAL")]),
    ]
    main.validate_query_schema(schema[:1], ["id"])
    with pytest.raises(ValueError, match="nope"):
        main.validate_query_schema(schema[:1], ["nope"])
    with pytest.raises(ValueError, match="r.span"):
        main.validate_query_schema(schema, [])


def make_event(**overrides):
    attributes = {
        "dataset": "ft",
        "project_id": "p",
        "gcs_bucket": "b",
        "gcs_main_folder": "silver",
        "schema_type": "facts",
        "partition_cols": "day",
    }
    attributes.update(overrides)
    return CloudEvent(
        {"type": "t", "source": "s"}, {"message": {"messageId": "1", "attributes": attributes}}
    )


@pytest.mark.parametrize("sql_folder", ["function_etl_sql_queries", "custom/sql"])
def test_main_end_to_end(tmp_path, monkeypatch, sql_folder):
    seen = {}
    bqstorage = object()

    class Result:
        schema = [SchemaField("id", "INTEGER"), SchemaField("day", "STRING")]

        def to_arrow_iterable(self, bqstorage_client, max_stream_count):
            seen["bqstorage"] = bqstorage_client
            return iter([id_batch([1], ["a"])])

    def blob(path):
        seen["sql_path"] = path
        return SimpleNamespace(download_as_text=lambda: "SELECT 1")

    clients = main.Clients(
        bigquery=SimpleNamespace(query=lambda sql: SimpleNamespace(result=Result)),
        bigquery_storage=bqstorage,
        storage=SimpleNamespace(bucket=lambda name: SimpleNamespace(blob=blob)),
    )
    write_parquet = main.write_parquet

    def write_locally(batches, destination, *args):
        seen["destination"] = destination
        return write_parquet(batches, str(tmp_path), *args)

    monkeypatch.setattr(main, "SQL_FOLDER", sql_folder)
    monkeypatch.setattr(main, "get_clients", lambda project_id: clients)
    monkeypatch.setattr(main, "write_parquet", write_locally)

    main.main(make_event())
    assert seen == {
        "bqstorage": bqstorage,
        "sql_path": f"silver/{sql_folder}/ft.sql",
        "destination": "gs://b/silver/facts/ft",
    }
    assert files_in(tmp_path) == ["day=a/ft_0.parquet"]


def test_main_rejects_missing_attributes():
    with pytest.raises(ValueError, match="schema_type"):
        main.main(make_event(schema_type=""))
