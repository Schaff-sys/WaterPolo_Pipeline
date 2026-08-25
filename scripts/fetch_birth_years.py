#!/usr/bin/env python3
"""
fetch_birth_years.py

Builds the player_birth_years dimension table: player_id -> birth_year, nothing else.

Why year and not the full date
------------------------------
Birth dates are personal data. A year is enough for every age question the
dashboard asks (squad age profile, peak-age curves, age at match date) while
dropping the precision that makes a record identifying. The source also does not
really have day-level precision to give: around 3% of our players carry a
placeholder 01-01 birth date, so storing "1 January" would be inventing detail
the feed never had.

What is deliberately discarded
------------------------------
/api/Persons returns far more than birth dates. Across 23,739 people it carries
771 phone numbers, 118 postal addresses, 40 email addresses, and 204 photos.
None of that is written anywhere. The response is held in memory, the two fields
we want are extracted, and the rest is dropped. Do not add fields to KEEP without
a reason that survives being read out loud.

Sanity range
------------
Raw birth years in the feed span 1000 to 2025 — clearly data-entry noise at both
ends. Anything outside PLAUSIBLE_YEARS is treated as unknown rather than being
propagated into an age curve.

Usage
-----
    ./venv/bin/python scripts/fetch_birth_years.py            # write the table
    ./venv/bin/python scripts/fetch_birth_years.py --dry-run  # report only
"""
import os
import sys
import argparse
from pathlib import Path

import requests
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

ENV_PATH = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=ENV_PATH, override=True)

PLAUSIBLE_YEARS = range(1940, 2013)
TABLE = "player_birth_years"


def _api_base():
    return os.getenv("match_base_url").rsplit("/api/", 1)[0] + "/api/"


def _engine():
    host = os.getenv("db_host")
    if host not in ("localhost", "127.0.0.1"):
        sys.exit(f"refusing to run against a non-local database (db_host={host!r})")
    return create_engine(
        f"postgresql+psycopg2://{os.getenv('db_user')}:{os.getenv('db_password')}"
        f"@{host}:{os.getenv('db_port')}/{os.getenv('db_name')}"
    )


def fetch_birth_years():
    """One request for every person, reduced immediately to (player_id, birth_year)."""
    headers = {
        "Authorization": os.getenv("AUTHORIZATION"),
        "User-Agent": os.getenv("USER_AGENT"),
    }
    resp = requests.get(_api_base() + "Persons", headers=headers, timeout=300)
    resp.raise_for_status()
    people = resp.json()

    rows, implausible, undated = [], 0, 0
    for person in people:
        player_id = person.get("playerId")
        if not player_id:
            continue                      # a coach or an official, not a player
        raw = person.get("birthDate")
        if not raw:
            undated += 1
            continue
        year = int(str(raw)[:4])
        if year not in PLAUSIBLE_YEARS:
            implausible += 1
            continue
        rows.append({"player_id": int(player_id), "birth_year": year})

    del people, resp                      # drop the payload, contact details and all
    return pd.DataFrame(rows), implausible, undated


def main(dry_run=False):
    df, implausible, undated = fetch_birth_years()
    print(f"players with a usable birth year : {len(df)}")
    print(f"  dropped, year outside {PLAUSIBLE_YEARS.start}-{PLAUSIBLE_YEARS.stop - 1} : {implausible}")
    print(f"  dropped, no birth date at all   : {undated}")
    if not df.empty:
        print(f"  year range kept                 : {df.birth_year.min()}-{df.birth_year.max()}")

    if dry_run:
        print("\n[dry-run] nothing written")
        return

    engine = _engine()
    with engine.begin() as conn:
        df.to_sql(TABLE, con=conn, if_exists="replace", index=False)
        conn.execute(text(f"CREATE INDEX IF NOT EXISTS idx_{TABLE}_player ON {TABLE} (player_id)"))
    print(f"\nwrote {len(df)} rows to {TABLE}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="Report without writing")
    main(**vars(ap.parse_args()))
