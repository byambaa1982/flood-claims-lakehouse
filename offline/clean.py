"""The cleaning rules of `glue_jobs/transforms.py`, run by DuckDB.

The Glue job needs Spark and S3. This module applies the same rules to the
same raw files with one embedded engine, so the pipeline runs on a laptop with
no cluster and no network. `tests/test_offline.py` feeds both engines the same
rows and fails if their output differs.

    python -m offline.clean --raw data/offline/raw/nfip_claims \
        --curated data/offline/curated/nfip_claims --database data/offline/lakehouse.duckdb
"""

from __future__ import annotations

import argparse
import gzip
import json
import shutil
import sys
from pathlib import Path

import duckdb

# raw API field -> (clean column name, type). Must match glue_jobs/transforms.py;
# a test compares the two.
COLUMNS: dict[str, tuple[str, str]] = {
    "id": ("claim_id", "bigint"),
    "asOfDate": ("as_of_date", "date"),
    "dateOfLoss": ("date_of_loss", "date"),
    "yearOfLoss": ("year_of_loss", "int"),
    "state": ("state", "string"),
    "countyCode": ("county_fips", "string"),
    "reportedZipCode": ("zip_code", "string"),
    "ratedFloodZone": ("rated_flood_zone", "string"),
    "floodEvent": ("flood_event", "string"),
    "causeOfDamage": ("cause_of_damage_code", "string"),
    "occupancyType": ("occupancy_type_code", "int"),
    "primaryResidenceIndicator": ("is_primary_residence", "boolean"),
    "originalConstructionDate": ("original_construction_date", "date"),
    "policyCount": ("policy_count", "int"),
    "buildingPropertyValue": ("building_property_value", "double"),
    "buildingDamageAmount": ("building_damage_amount", "double"),
    "contentsDamageAmount": ("contents_damage_amount", "double"),
    "totalBuildingInsuranceCoverage": ("building_coverage", "double"),
    "totalContentsInsuranceCoverage": ("contents_coverage", "double"),
    "amountPaidOnBuildingClaim": ("paid_building", "double"),
    "amountPaidOnContentsClaim": ("paid_contents", "double"),
    "amountPaidOnIncreasedCostOfComplianceClaim": ("paid_icc", "double"),
}
PAID_COLUMNS = ["paid_building", "paid_contents", "paid_icc"]
EARLIEST_VALID_DATE = "1800-01-01"
DUCKDB_TYPES = {"string": "varchar", "int": "integer"}

CURATED_SCHEMA = "flood_claims_lakehouse_curated"
TABLE = "nfip_claims"


def _typed(source: str, name: str, dtype: str) -> str:
    if dtype == "date":
        # The feed writes dates as 2016-10-08T00:00:00.000Z. A date before 1800
        # is a placeholder in the source and becomes null.
        day = f'try_cast(substr("{source}", 1, 10) as date)'
        return f"case when {day} >= date '{EARLIEST_VALID_DATE}' then {day} end as {name}"
    if dtype == "string":
        return f'"{source}" as {name}'
    return f'try_cast("{source}" as {DUCKDB_TYPES.get(dtype, dtype)}) as {name}'


def clean_sql(raw_glob: str) -> str:
    """One SELECT that reads the raw files and returns cleaned claims.

    Rules, the same four as the Spark job:
    - a row needs a claim id and a year of loss, otherwise it is dropped
    - when a claim id appears more than once, the row with the latest
      as_of_date wins
    - total_paid adds the three payment columns, treating a missing one as zero
    - a date before 1800 becomes null
    """
    # Every field is read as text and then cast, so a value that does not fit
    # its type becomes null, as it does in Spark.
    fields = ", ".join(f"'{source}': 'varchar'" for source in COLUMNS)
    typed = ",\n        ".join(_typed(source, *target) for source, target in COLUMNS.items())
    names = ", ".join(
        "upper(trim(state)) as state" if name == "state" else name for name, _ in COLUMNS.values()
    )
    total_paid = " + ".join(f"coalesce({name}, 0.0)" for name in PAID_COLUMNS)
    return f"""
with typed as (
    select
        {typed}
    from read_json(
        '{raw_glob}', format = 'newline_delimited', columns = {{{fields}}},
        hive_partitioning = false
    )
),
ranked as (
    select *, row_number() over (
        partition by claim_id order by as_of_date desc nulls last
    ) as _row
    from typed
    where claim_id is not null and year_of_loss is not null
)
select {names}, {total_paid} as total_paid
from ranked
where _row = 1
"""


def check_fields(raw_path: Path) -> None:
    """Stop if a source field is gone, instead of writing a column of nulls."""
    for folder in sorted(raw_path.glob("year_of_loss=*")):
        first = next(iter(sorted(folder.glob("part-*.jsonl.gz"))), None)
        if first is None:
            continue
        with gzip.open(first, "rt", encoding="utf-8") as lines:
            record = json.loads(lines.readline())
        missing = [name for name in COLUMNS if name not in record]
        if missing:
            raise ValueError(f"raw data in {folder.name} is missing expected fields: {missing}")


def as_sql_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def clean(raw_path: str | Path, curated_path: str | Path) -> int:
    """Clean every year under raw_path into Parquet, one folder per year of loss.

    Only the years present in this run are replaced, so one year can be reloaded.
    Returns the number of claims written.
    """
    raw, curated = Path(raw_path), Path(curated_path)
    folders = sorted(raw.glob("year_of_loss=*"))
    if not folders:
        raise FileNotFoundError(f"no year_of_loss=* folders under {raw}")
    check_fields(raw)
    curated.mkdir(parents=True, exist_ok=True)
    for folder in folders:
        shutil.rmtree(curated / folder.name, ignore_errors=True)

    glob = f"{as_sql_path(raw)}/year_of_loss=*/part-*.jsonl.gz"
    connection = duckdb.connect()
    try:
        written = connection.execute(
            f"copy ({clean_sql(glob)}) to '{as_sql_path(curated)}' "
            "(format parquet, partition_by (year_of_loss), overwrite_or_ignore true)"
        ).fetchone()[0]
    finally:
        connection.close()
    return written


def build_catalog(database: str | Path, curated_path: str | Path) -> None:
    """Point a table at the curated Parquet, the job the Glue catalog does on AWS."""
    database = Path(database)
    database.parent.mkdir(parents=True, exist_ok=True)
    glob = f"{as_sql_path(Path(curated_path))}/year_of_loss=*/*.parquet"
    connection = duckdb.connect(str(database))
    try:
        connection.execute(f"create schema if not exists {CURATED_SCHEMA}")
        connection.execute(
            f"create or replace view {CURATED_SCHEMA}.{TABLE} as "
            "select * replace (cast(year_of_loss as integer) as year_of_loss) "
            f"from read_parquet('{glob}', hive_partitioning = true)"
        )
    finally:
        connection.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--raw", default="data/offline/raw/nfip_claims")
    parser.add_argument("--curated", default="data/offline/curated/nfip_claims")
    parser.add_argument("--database", default="data/offline/lakehouse.duckdb")
    args = parser.parse_args(argv)
    rows = clean(args.raw, args.curated)
    build_catalog(args.database, args.curated)
    print(f"cleaned {rows:,} claims into {args.curated}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
