"""The offline pipeline: made-up claims, DuckDB cleaning, the local query backend.

The test that matters most is the parity one: Spark and DuckDB are given the
same raw rows and must return the same cleaned claims.
"""

import gzip
import json
import sys
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient
from pyspark.sql import SparkSession

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "glue_jobs"))

import transforms  # noqa: E402
from api.main import QueryCache, app, get_cache  # noqa: E402
from offline import clean as cleaning  # noqa: E402
from offline import generate as generating  # noqa: E402
from offline import query as querying  # noqa: E402
from offline.run import reconcile  # noqa: E402

YEARS = [2016, 2017]


def raw_row(**overrides):
    row = {name: None for name in cleaning.COLUMNS}
    row.update(
        id=1,
        asOfDate="2026-09-08T00:00:00.000Z",
        dateOfLoss="2016-10-08T00:00:00.000Z",
        yearOfLoss=2016,
        state=" va ",
        amountPaidOnBuildingClaim=100.0,
        amountPaidOnContentsClaim=50.0,
    )
    row.update(overrides)
    return row


def write_raw(folder: Path, rows: list[dict], year: int = 2016) -> Path:
    raw = folder / "raw" / "nfip_claims"
    part = raw / f"year_of_loss={year}" / "part-00000.jsonl.gz"
    part.parent.mkdir(parents=True, exist_ok=True)
    part.write_bytes(generating.to_jsonl_gz(rows))
    return raw


def cleaned(tmp_path: Path, rows: list[dict]) -> list[dict]:
    raw = write_raw(tmp_path, rows)
    curated = tmp_path / "curated"
    cleaning.clean(raw, curated)
    glob = f"{cleaning.as_sql_path(curated)}/year_of_loss=*/*.parquet"
    cursor = duckdb.connect().execute(
        f"select * from read_parquet('{glob}', hive_partitioning = true) order by claim_id"
    )
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


@pytest.fixture(scope="module")
def generated(tmp_path_factory):
    """A small generated dataset, cleaned and catalogued once for the module."""
    out = tmp_path_factory.mktemp("offline")
    manifest = generating.generate(str(out), rows=6_000, seed=7, years=YEARS, workers=1)
    raw = out / "raw" / "nfip_claims"
    curated = out / "curated" / "nfip_claims"
    database = out / "lakehouse.duckdb"
    cleaning.clean(raw, curated)
    cleaning.build_catalog(database, curated)
    return {"out": out, "raw": raw, "database": database, "manifest": manifest}


# --- the two engines share one set of rules ---------------------------------


def test_column_mapping_matches_the_spark_job():
    assert cleaning.COLUMNS == transforms.COLUMNS
    assert cleaning.PAID_COLUMNS == transforms.PAID_COLUMNS
    assert cleaning.EARLIEST_VALID_DATE == transforms.EARLIEST_VALID_DATE


def test_duckdb_and_spark_clean_the_same_rows_the_same_way(generated):
    records = []
    for part in sorted(generated["raw"].rglob("part-*.jsonl.gz")):
        with gzip.open(part, "rt", encoding="utf-8") as lines:
            records += [json.loads(line) for line in lines]

    schema = ", ".join(
        f"{name} {'string' if dtype == 'date' else dtype}"
        for name, (_, dtype) in transforms.COLUMNS.items()
    )
    spark = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    frame = spark.createDataFrame([tuple(r[name] for name in transforms.COLUMNS) for r in records], schema)
    names = [name for name, _ in transforms.COLUMNS.values()] + ["total_paid"]
    from_spark = sorted(tuple(row[name] for name in names) for row in transforms.clean_claims(frame).collect())

    table = f"{cleaning.CURATED_SCHEMA}.{cleaning.TABLE}"
    connection = duckdb.connect(str(generated["database"]), read_only=True)
    from_duckdb = sorted(connection.execute(f"select {', '.join(names)} from {table}").fetchall())
    connection.close()

    assert len(from_spark) == generated["manifest"]["totals"]["clean_rows"]
    assert from_duckdb == from_spark


# --- the cleaning rules, one by one, as in test_transforms.py ----------------


def test_columns_are_renamed_and_typed(tmp_path):
    result = cleaned(tmp_path, [raw_row()])[0]
    assert result["claim_id"] == 1
    assert str(result["date_of_loss"]) == "2016-10-08"
    assert result["state"] == "VA"
    assert result["year_of_loss"] == 2016


def test_total_paid_treats_missing_as_zero(tmp_path):
    result = cleaned(tmp_path, [raw_row()])[0]
    assert result["paid_icc"] is None
    assert result["total_paid"] == 150.0


def test_duplicate_claim_keeps_latest_as_of_date(tmp_path):
    rows = [
        raw_row(asOfDate="2025-01-01T00:00:00.000Z", amountPaidOnBuildingClaim=1.0),
        raw_row(asOfDate="2026-09-08T00:00:00.000Z", amountPaidOnBuildingClaim=2.0),
    ]
    result = cleaned(tmp_path, rows)
    assert len(result) == 1
    assert result[0]["paid_building"] == 2.0


def test_rows_without_id_or_year_are_dropped(tmp_path):
    rows = [raw_row(), raw_row(id=None), raw_row(id=3, yearOfLoss=None)]
    assert len(cleaned(tmp_path, rows)) == 1


def test_placeholder_dates_become_null(tmp_path):
    row = raw_row(originalConstructionDate="0001-01-01T00:00:00.000Z")
    result = cleaned(tmp_path, [row])[0]
    assert result["original_construction_date"] is None
    assert str(result["date_of_loss"]) == "2016-10-08"


def test_missing_source_field_is_an_error(tmp_path):
    row = raw_row()
    del row["floodEvent"]
    raw = write_raw(tmp_path, [row])
    with pytest.raises(ValueError, match="floodEvent"):
        cleaning.clean(raw, tmp_path / "curated")


def test_reloading_one_year_leaves_the_others_alone(tmp_path):
    raw = write_raw(tmp_path, [raw_row(id=1)], year=2016)
    write_raw(tmp_path, [raw_row(id=2, yearOfLoss=2017)], year=2017)
    curated = tmp_path / "curated"
    assert cleaning.clean(raw, curated) == 2

    only_2017 = write_raw(tmp_path / "second", [raw_row(id=3, yearOfLoss=2017)], year=2017)
    assert cleaning.clean(only_2017, curated) == 1
    glob = f"{cleaning.as_sql_path(curated)}/year_of_loss=*/*.parquet"
    ids = duckdb.connect().execute(f"select claim_id from read_parquet('{glob}') order by 1").fetchall()
    assert ids == [(1,), (3,)]


# --- the generator -----------------------------------------------------------


def test_same_seed_writes_the_same_bytes(tmp_path):
    first = generating.generate(str(tmp_path / "a"), 2_000, seed=3, years=YEARS, workers=1)
    again = generating.generate(str(tmp_path / "b"), 2_000, seed=3, years=YEARS, workers=1)
    other = generating.generate(str(tmp_path / "c"), 2_000, seed=4, years=YEARS, workers=1)
    assert first == again
    assert first["years"] != other["years"]


def test_rows_are_shared_between_years_exactly():
    years = list(range(2009, 2027))
    for rows in (1, 17, 1_000, 999_983):
        assert sum(generating.split_rows(rows, years, seed=7).values()) == rows


def test_the_raw_files_carry_every_fault(generated):
    totals = generated["manifest"]["totals"]
    # Superseded versions and rows with no id or no year are extra raw rows.
    assert totals["raw_rows"] > totals["clean_rows"]
    assert totals["rows_with_state"] < totals["clean_rows"]


def test_pipeline_output_reconciles_with_the_manifest(generated):
    checks = reconcile(generated["database"], generated["manifest"], with_marts=False)
    assert [check for check in checks if not check["ok"]] == []


def test_reconcile_notices_a_lost_claim(generated):
    manifest = json.loads(json.dumps(generated["manifest"]))
    manifest["totals"]["clean_rows"] += 1
    checks = reconcile(generated["database"], manifest, with_marts=False)
    assert [check["check"] for check in checks if not check["ok"]] == [
        "claims after cleaning",
        "distinct claim ids",
    ]


# --- the local query backend and the API on top of it ------------------------


@pytest.fixture
def marts(tmp_path, monkeypatch):
    database = tmp_path / "marts.duckdb"
    connection = duckdb.connect(str(database))
    connection.execute("create schema flood_claims_lakehouse_marts")
    connection.execute(
        "create table flood_claims_lakehouse_marts.mart_loss_by_state_year as "
        "select * from (values ('TX', 2017, 3, 2, 300.5, 150.25), ('FL', 2017, 1, 0, 0.0, null)) "
        "as t(state, year_of_loss, claims, claims_paid, total_paid, avg_paid_per_paid_claim)"
    )
    connection.execute(
        "create table flood_claims_lakehouse_marts.mart_flood_events as "
        "select 'Storm Aldous 2017' as flood_event, date '2017-08-25' as first_loss_date, "
        "2 as states_affected, 4 as claims, 300.5 as total_paid"
    )
    connection.close()
    monkeypatch.setenv("DUCKDB_PATH", str(database))
    monkeypatch.setenv("API_KEY", "test-key")
    local_cache = QueryCache(querying.run_query)
    app.dependency_overrides[get_cache] = lambda: local_cache
    yield database
    app.dependency_overrides.clear()


def test_local_query_returns_text_cells_like_athena(marts):
    result = querying.run_query(
        "select flood_event, first_loss_date, claims, total_paid, null as missing, true as flag "
        "from flood_claims_lakehouse_marts.mart_flood_events"
    )
    assert result.columns == ["flood_event", "first_loss_date", "claims", "total_paid", "missing", "flag"]
    assert result.rows == [["Storm Aldous 2017", "2017-08-25", "4", "300.5", None, "true"]]


def test_local_query_failure_is_reported_as_query_failed(marts):
    with pytest.raises(querying.QueryFailed):
        querying.run_query("select * from no_such_table")


def test_api_serves_the_marts_from_duckdb(marts):
    client = TestClient(app)
    key = {"X-API-Key": "test-key"}
    by_state = client.get("/claims/by-state?year=2017", headers=key).json()
    assert by_state["states"][0] == {
        "state": "TX",
        "claims": 3,
        "claims_paid": 2,
        "total_paid": 300.5,
        "avg_paid_per_paid_claim": 150.25,
    }
    assert by_state["states"][1]["avg_paid_per_paid_claim"] is None
    events = client.get("/claims/events", headers=key).json()["events"]
    assert events == [
        {
            "flood_event": "Storm Aldous 2017",
            "first_loss_date": "2017-08-25",
            "states_affected": 2,
            "claims": 4,
            "total_paid": 300.5,
        }
    ]
