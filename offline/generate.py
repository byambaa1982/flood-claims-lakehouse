"""Write made-up flood claims in the same layout the OpenFEMA download uses.

    <out>/raw/nfip_claims/year_of_loss=2016/part-00000.jsonl.gz
    <out>/manifest.json

Nothing here is real: the claim ids, amounts, dates and storm names are all
generated. The same seed always writes the same bytes, so a run can be
repeated and compared.

The files carry the faults the cleaning rules exist for: superseded versions
of a claim, rows with no id or no year, placeholder dates, and state codes
with stray spaces and lower case. The generator knows which rows are good, so
the manifest holds the answer the pipeline must reach: how many claims survive
cleaning and how much they paid, to the cent.

    python -m offline.generate --out data/offline --rows 100000 --seed 7
"""

from __future__ import annotations

import argparse
import calendar
import gzip
import hashlib
import io
import json
import random
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

PAGE_SIZE = 10_000
FIRST_YEAR, LAST_YEAR = 2009, 2026
LATEST_AS_OF = "2026-09-08T00:00:00.000Z"
OLDER_AS_OF = "2025-03-01T00:00:00.000Z"
PLACEHOLDER_DATE = "0001-01-01T00:00:00.000Z"

# Share of rows that carry each fault.
SUPERSEDED_SHARE = 0.02  # an older version of the same claim is also present
NO_ID_SHARE = 0.002
NO_YEAR_SHARE = 0.002
NO_STATE_SHARE = 0.003
UNTIDY_STATE_SHARE = 0.03
PLACEHOLDER_DATE_SHARE = 0.005

# (state, FIPS prefix, weight). Coastal states file most flood claims.
STATES = [
    ("FL", "12", 22), ("TX", "48", 20), ("LA", "22", 18), ("NJ", "34", 9), ("NY", "36", 8),
    ("NC", "37", 7), ("SC", "45", 4), ("VA", "51", 3), ("MS", "28", 3), ("AL", "01", 3),
    ("GA", "13", 2), ("PA", "42", 2), ("CA", "06", 2), ("IL", "17", 2), ("MO", "29", 2),
    ("MA", "25", 1), ("CT", "09", 1), ("MD", "24", 1), ("OH", "39", 1), ("TN", "47", 1),
    ("KY", "21", 1), ("IA", "19", 1), ("WA", "53", 1), ("OR", "41", 1), ("AR", "05", 1),
    ("OK", "40", 1), ("WV", "54", 1), ("IN", "18", 1), ("MI", "26", 1), ("NE", "31", 1),
]
STATE_FIPS = {code: fips for code, fips, _ in STATES}
STATE_CODES = [code for code, _, _ in STATES]
STATE_WEIGHTS = [weight for _, _, weight in STATES]

FLOOD_ZONES = ["AE", "X", "A", "VE", "AO", "AH", "A07", "B", "C"]
CAUSES = ["0", "1", "2", "4", "7"]
OCCUPANCY = [1, 1, 1, 2, 3, 4, 6, 11]
STORM_NAMES = [
    "Aldous", "Brisa", "Corvin", "Delphine", "Emeric", "Fenna", "Garrick", "Halcyon",
    "Isolde", "Jorah", "Kestrel", "Liora", "Maddox", "Nerys", "Osric", "Perpetua",
]
EVENTS_PER_YEAR = 6
IN_EVENT_SHARE = 0.55


def year_seed(seed: int, year: int) -> int:
    """A seed for one year that does not depend on which other years are made."""
    digest = hashlib.sha256(f"{seed}:{year}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def split_rows(rows: int, years: list[int], seed: int) -> dict[int, int]:
    """Share the claims between the years, unevenly, adding up to exactly `rows`."""
    rng = random.Random(year_seed(seed, 0))
    weights = [rng.uniform(0.4, 1.0) + (rng.random() < 0.25) * rng.uniform(1.0, 3.0) for _ in years]
    total = sum(weights)
    exact = [rows * weight / total for weight in weights]
    counts = [int(value) for value in exact]
    # Hand the rows lost to rounding to the years with the largest remainders.
    by_remainder = sorted(range(len(years)), key=lambda i: exact[i] - counts[i], reverse=True)
    for i in by_remainder[: rows - sum(counts)]:
        counts[i] += 1
    return dict(zip(years, counts))


def to_jsonl_gz(records: list[dict]) -> bytes:
    buffer = io.BytesIO()
    # mtime=0 keeps the bytes the same from run to run.
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0, compresslevel=6) as gz:
        for record in records:
            gz.write(json.dumps(record, separators=(",", ":")).encode("utf-8"))
            gz.write(b"\n")
    return buffer.getvalue()


def iso_day(rng: random.Random, year: int) -> str:
    month = rng.randint(1, 12)
    day = rng.randint(1, calendar.monthrange(year, month)[1])
    return f"{year}-{month:02d}-{day:02d}T00:00:00.000Z"


def cents(rng: random.Random, low: float, high: float) -> int:
    return int(rng.uniform(low, high) * 100)


def make_events(rng: random.Random, year: int) -> list[tuple[str, list[str]]]:
    """Six named storms for the year, each hitting one to four states."""
    names = rng.sample(STORM_NAMES, EVENTS_PER_YEAR)
    return [
        (f"Storm {name} {year}", rng.sample(STATE_CODES[:12], rng.randint(1, 4)))
        for name in names
    ]


def generate_year(out: str, year: int, rows: int, seed: int) -> dict:
    """Write one year of claims and return what the pipeline should find in it."""
    rng = random.Random(year_seed(seed, year))
    events = make_events(rng, year)
    folder = Path(out) / "raw" / "nfip_claims" / f"year_of_loss={year}"
    folder.mkdir(parents=True, exist_ok=True)
    for stale in folder.glob("part-*.jsonl.gz"):
        stale.unlink()

    truth = {
        "year": year,
        "raw_rows": 0,
        "clean_rows": 0,
        "rows_with_state": 0,
        "total_paid_cents": 0,
        "total_paid_cents_with_state": 0,
        "files": {},
    }
    page: list[dict] = []
    page_number = 0

    def flush() -> None:
        nonlocal page, page_number
        if not page:
            return
        body = to_jsonl_gz(page)
        name = f"part-{page_number:05d}.jsonl.gz"
        (folder / name).write_bytes(body)
        truth["files"][name] = hashlib.sha256(body).hexdigest()
        truth["raw_rows"] += len(page)
        page = []
        page_number += 1

    def emit(record: dict) -> None:
        page.append(record)
        if len(page) == PAGE_SIZE:
            flush()

    for sequence in range(1, rows + 1):
        if rng.random() < IN_EVENT_SHARE:
            event, event_states = rng.choice(events)
            state = rng.choice(event_states)
        else:
            event = None
            state = rng.choices(STATE_CODES, STATE_WEIGHTS)[0]

        value = cents(rng, 60_000, 900_000)
        building_coverage = min(value, 25_000_000)  # the programme caps cover at $250,000
        damage = int(value * rng.betavariate(1.2, 6.0))
        contents_damage = int(damage * rng.uniform(0.0, 0.4))
        paid = rng.random() < 0.72
        paid_building = min(damage, building_coverage) if paid else None
        paid_contents = min(contents_damage, 10_000_000) if paid and rng.random() < 0.5 else None
        paid_icc = cents(rng, 1_000, 30_000) if paid and rng.random() < 0.03 else None

        fault = rng.random()
        no_state = fault < NO_STATE_SHARE
        if no_state:
            raw_state = None
        elif fault < NO_STATE_SHARE + UNTIDY_STATE_SHARE:
            raw_state = f" {state.lower()} "
        else:
            raw_state = state

        if rng.random() < PLACEHOLDER_DATE_SHARE:
            built = PLACEHOLDER_DATE
        elif rng.random() < 0.02:
            built = None
        else:
            built = iso_day(rng, rng.randint(1900, min(year, 2020)))

        def dollars(amount: int | None) -> float | None:
            return None if amount is None else amount / 100

        record = {
            "id": year * 10_000_000 + sequence,
            "asOfDate": LATEST_AS_OF,
            "dateOfLoss": iso_day(rng, year),
            "yearOfLoss": year,
            "state": raw_state,
            "countyCode": STATE_FIPS[state] + f"{rng.randint(1, 199):03d}",
            "reportedZipCode": f"{rng.randint(501, 99950):05d}",
            "ratedFloodZone": rng.choice(FLOOD_ZONES) if rng.random() < 0.95 else None,
            "floodEvent": event,
            "causeOfDamage": rng.choice(CAUSES),
            "occupancyType": rng.choice(OCCUPANCY),
            "primaryResidenceIndicator": rng.random() < 0.7,
            "originalConstructionDate": built,
            "policyCount": 1 if rng.random() < 0.97 else rng.randint(2, 40),
            "buildingPropertyValue": dollars(value),
            "buildingDamageAmount": dollars(damage),
            "contentsDamageAmount": dollars(contents_damage),
            "totalBuildingInsuranceCoverage": dollars(building_coverage),
            "totalContentsInsuranceCoverage": dollars(10_000_000),
            "amountPaidOnBuildingClaim": dollars(paid_building),
            "amountPaidOnContentsClaim": dollars(paid_contents),
            "amountPaidOnIncreasedCostOfComplianceClaim": dollars(paid_icc),
            # The real feed has 84 fields. These three stand for the ones the pipeline drops.
            "latitude": round(rng.uniform(25.0, 48.0), 1),
            "longitude": round(rng.uniform(-124.0, -70.0), 1),
            "elevationDifference": rng.randint(-5, 12),
        }

        if rng.random() < SUPERSEDED_SHARE:
            # An earlier version of this claim, with a smaller payment. The newer one must win.
            older = dict(record, asOfDate=OLDER_AS_OF, amountPaidOnBuildingClaim=1.0)
            emit(older)
        emit(record)
        if rng.random() < NO_ID_SHARE:
            emit(dict(record, id=None))
        if rng.random() < NO_YEAR_SHARE:
            emit(dict(record, id=record["id"] + 5_000_000, yearOfLoss=None))

        total_cents = (paid_building or 0) + (paid_contents or 0) + (paid_icc or 0)
        truth["clean_rows"] += 1
        truth["total_paid_cents"] += total_cents
        if not no_state:
            truth["rows_with_state"] += 1
            truth["total_paid_cents_with_state"] += total_cents

    flush()
    return truth


def generate(out: str, rows: int, seed: int, years: list[int], workers: int | None = None) -> dict:
    """Write every year, in parallel, and the manifest. Returns the manifest."""
    per_year = split_rows(rows, years, seed)
    with ProcessPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(generate_year, out, year, per_year[year], seed) for year in years]
        truths = [future.result() for future in futures]

    manifest = {
        "seed": seed,
        "rows": rows,
        "years": {str(truth["year"]): truth for truth in truths},
        "totals": {
            key: sum(truth[key] for truth in truths)
            for key in (
                "raw_rows",
                "clean_rows",
                "rows_with_state",
                "total_paid_cents",
                "total_paid_cents_with_state",
            )
        },
    }
    path = Path(out) / "manifest.json"
    path.write_text(json.dumps(manifest, indent=1, sort_keys=True), encoding="utf-8")
    return manifest


def parse_years(text: str) -> list[int]:
    first, _, last = text.partition("-")
    years = list(range(int(first), int(last or first) + 1))
    if not years:
        raise ValueError(f"year range runs backwards: {text}")
    return years


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", default="data/offline")
    parser.add_argument("--rows", type=int, default=100_000, help="claims left after cleaning")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--years", default=f"{FIRST_YEAR}-{LAST_YEAR}")
    args = parser.parse_args(argv)

    started = time.monotonic()
    manifest = generate(args.out, args.rows, args.seed, parse_years(args.years))
    totals = manifest["totals"]
    print(
        f"wrote {totals['raw_rows']:,} raw rows holding {totals['clean_rows']:,} claims "
        f"in {time.monotonic() - started:.1f} s"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
