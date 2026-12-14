"""Run the whole pipeline offline and check the result against the known answer.

    python -m offline.run --rows 1000000

Steps: write made-up claims, clean them with DuckDB, build and test the dbt
models, then reconcile. The generator records how many claims survive cleaning
and what they paid, so the last step compares the pipeline's output with that
answer to the cent and fails the run if anything differs.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import duckdb

from offline import clean as cleaning
from offline import generate as generating

REPO = Path(__file__).resolve().parents[1]
MARTS_SCHEMA = "flood_claims_lakehouse_marts"


def run_dbt(database: Path) -> None:
    dbt = shutil.which("dbt")
    if dbt is None:
        raise RuntimeError("dbt is not installed: pip install dbt-core dbt-duckdb, or pass --skip-dbt")
    environment = dict(os.environ, DUCKDB_PATH=str(database.resolve()))
    subprocess.run(
        [dbt, "build", "--project-dir", "dbt", "--profiles-dir", "dbt", "--target", "offline"],
        cwd=REPO,
        env=environment,
        check=True,
    )


def reconcile(database: Path, manifest: dict, with_marts: bool) -> list[dict]:
    """Compare what the pipeline produced with what the generator says is true."""
    truth = manifest["totals"]
    curated = f"{cleaning.CURATED_SCHEMA}.{cleaning.TABLE}"
    cents = "cast(sum(cast(round(total_paid * 100) as bigint)) as bigint)"
    connection = duckdb.connect(str(database), read_only=True)
    try:
        rows, distinct_ids, paid = connection.execute(
            f"select count(*), count(distinct claim_id), {cents} from {curated}"
        ).fetchone()
        untidy_states = connection.execute(
            f"select count(*) from {curated} where state <> upper(trim(state))"
        ).fetchone()[0]
        early_dates = connection.execute(
            f"select count(*) from {curated} where original_construction_date < date '1800-01-01'"
        ).fetchone()[0]
        checks = [
            ("claims after cleaning", rows, truth["clean_rows"]),
            ("distinct claim ids", distinct_ids, truth["clean_rows"]),
            ("total paid, in cents", paid, truth["total_paid_cents"]),
            ("state codes left untidy", untidy_states, 0),
            ("dates before 1800 left in", early_dates, 0),
        ]
        if with_marts:
            mart_claims, mart_paid = connection.execute(
                f"select cast(sum(claims) as bigint), {cents} "
                f"from {MARTS_SCHEMA}.mart_loss_by_state_year"
            ).fetchone()
            checks += [
                ("claims in the state and year mart", mart_claims, truth["rows_with_state"]),
                ("mart total paid, in cents", mart_paid, truth["total_paid_cents_with_state"]),
            ]
    finally:
        connection.close()
    return [
        {"check": name, "found": found, "expected": expected, "ok": found == expected}
        for name, found, expected in checks
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", default="data/offline")
    parser.add_argument("--rows", type=int, default=100_000, help="claims left after cleaning")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--years", default=f"{generating.FIRST_YEAR}-{generating.LAST_YEAR}")
    parser.add_argument("--skip-dbt", action="store_true", help="stop after cleaning")
    args = parser.parse_args(argv)

    out = Path(args.out)
    raw = out / "raw" / "nfip_claims"
    curated = out / "curated" / "nfip_claims"
    database = out / "lakehouse.duckdb"
    # Start from nothing, so a run is judged only on what it wrote itself.
    for stale in (raw, curated):
        shutil.rmtree(stale, ignore_errors=True)
    database.unlink(missing_ok=True)

    seconds: dict[str, float] = {}

    started = time.monotonic()
    manifest = generating.generate(str(out), args.rows, args.seed, generating.parse_years(args.years))
    seconds["generate"] = time.monotonic() - started

    started = time.monotonic()
    cleaned = cleaning.clean(raw, curated)
    cleaning.build_catalog(database, curated)
    seconds["clean"] = time.monotonic() - started

    if not args.skip_dbt:
        started = time.monotonic()
        run_dbt(database)
        seconds["dbt build"] = time.monotonic() - started

    started = time.monotonic()
    checks = reconcile(database, manifest, with_marts=not args.skip_dbt)
    seconds["reconcile"] = time.monotonic() - started

    megabytes = {
        "raw": sum(f.stat().st_size for f in raw.rglob("*.jsonl.gz")) / 1e6,
        "curated": sum(f.stat().st_size for f in curated.rglob("*.parquet")) / 1e6,
    }
    passed = all(check["ok"] for check in checks)
    report = {
        "seed": args.seed,
        "raw_rows": manifest["totals"]["raw_rows"],
        "claims": cleaned,
        "seconds": {step: round(value, 2) for step, value in seconds.items()},
        "megabytes": {name: round(value, 1) for name, value in megabytes.items()},
        "checks": checks,
        "passed": passed,
    }
    (out / "run_report.json").write_text(json.dumps(report, indent=1), encoding="utf-8")

    print()
    print(f"{manifest['totals']['raw_rows']:,} raw rows -> {cleaned:,} claims (seed {args.seed})")
    for step, value in seconds.items():
        print(f"  {step:<10} {value:7.1f} s")
    print(f"  raw {megabytes['raw']:.1f} MB gzipped, curated {megabytes['curated']:.1f} MB Parquet")
    print()
    for check in checks:
        mark = "ok  " if check["ok"] else "FAIL"
        print(f"  {mark} {check['check']}: {check['found']:,} (expected {check['expected']:,})")
    print()
    print("reconciled: every check matches" if passed else "NOT reconciled")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
