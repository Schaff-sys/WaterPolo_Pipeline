#!/usr/bin/env python3
"""
fetch_match_meta.py

Builds two dimension tables from the arena API: match_officials (referees and
match rules, one row per match) and competition_coaches (one row per team per
competition, a sampled coach).

Part A - match_officials
-------------------------
GET /api/Competitions/{competition_id} once per competition (~25 requests
total). Each competition payload already embeds its matches[], and each match
entry already carries referees[0], referees[1] and the rule fields
(shotClockMaxSeconds, shotClockResetSeconds, exclusionDurationSeconds,
brutalityDurationSeconds, matchSegmentLength). There is no need to fetch
individual matches for this part - doing so would multiply 25 requests into
thousands for no extra information.

Part B - competition_coaches
-----------------------------
Coaches are NOT in the competition payload; they only appear on
GET /api/Matches/{match_id}, whose coaches[] entries carry a role
('Head_Coach' or 'Assistant_Coach'), a teamId and a nested coach object with
name/surname. Fetching every match just to read off coaches would mean
several hundred requests for information that barely changes within a
tournament, so instead we fetch a minimal set of matches per competition that
still touches every team: for each competition we read the distinct
(match_id, team_id) pairs already sitting in the local dates{cid} table, and
greedily pick matches so each team appears in at least one selected match
(a classic edge cover - every match "covers" its two teams). Across the 25
competitions the theoretical minimum is 171 matches (341 team-competition
pairs / 2); the greedy heuristic used here typically lands a bit above that,
around 185-190.

Why this is an approximation, on purpose
-----------------------------------------
A team that changes head coach mid-season will be recorded with whichever
coach was in charge for the ONE match we happened to sample, not a full
per-match history. `sampled_match_id` records exactly which match the row's
coach value came from, so downstream users can judge how far that match sits
from whatever match they actually care about. Deliberately, there is no
per-match coach column anywhere in this database - if you need that, you
would have to fetch every match, which this script does not do.

Only the Head_Coach role is kept per team (one row per (competition_id,
team_id) - assistants are dropped so the grain stays one row per team).

What is deliberately discarded
-------------------------------
Referee and coach records from the API carry countryOfBirthId, cityOfBirth,
personId and similar. Only name, surname and (for referees) countryOfBirth
are kept - the professional identity needed to tell officials apart, nothing
that reads as a home address or personal contact detail. Team and match
objects nested under coaches[] are dropped entirely; competitionTeams,
delegates, secretaries and disciplinaryNote from the competition payload are
never even read into a variable that outlives the loop iteration.

Usage
-----
    ./venv/bin/python scripts/fetch_match_meta.py --dry-run           # report only
    ./venv/bin/python scripts/fetch_match_meta.py --part a            # match_officials only
    ./venv/bin/python scripts/fetch_match_meta.py --part b            # competition_coaches only
    ./venv/bin/python scripts/fetch_match_meta.py --part both         # default
"""
import os
import sys
import time
import random
import argparse
from pathlib import Path

import requests
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, inspect

ENV_PATH = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=ENV_PATH, override=True)

TABLE_OFFICIALS = "match_officials"
TABLE_COACHES = "competition_coaches"


def _api_base():
    return os.getenv("match_base_url").rsplit("/api/", 1)[0] + "/api/"


def _headers():
    return {
        "Authorization": os.getenv("AUTHORIZATION"),
        "User-Agent": os.getenv("USER_AGENT"),
    }


def _engine():
    host = os.getenv("db_host")
    if host not in ("localhost", "127.0.0.1"):
        sys.exit(f"refusing to run against a non-local database (db_host={host!r})")
    return create_engine(
        f"postgresql+psycopg2://{os.getenv('db_user')}:{os.getenv('db_password')}"
        f"@{host}:{os.getenv('db_port')}/{os.getenv('db_name')}"
    )


def _sleep():
    # Same throttle as scripts/data_scraper.py - this is someone else's server.
    time.sleep(random.uniform(1.5, 3.5))


def _competition_ids(engine):
    """Competition ids come from the local dates{cid} tables, never hardcoded."""
    insp = inspect(engine)
    ids = []
    for name in insp.get_table_names():
        if name.startswith("dates"):
            suffix = name[len("dates"):]
            if suffix.isdigit():
                ids.append(int(suffix))
    return sorted(ids)


# --------------------------------------------------------------------------
# Part A - match officials and rules
# --------------------------------------------------------------------------

def fetch_officials(competition_ids):
    """One GET /api/Competitions/{id} per competition; matches[] has everything."""
    rows = []
    for i, cid in enumerate(competition_ids):
        resp = requests.get(_api_base() + f"Competitions/{cid}", headers=_headers(), timeout=60)
        resp.raise_for_status()
        comp = resp.json()

        for match in comp.get("matches", []):
            match_id = match.get("id")
            if not match_id:
                continue
            refs = match.get("referees") or []
            ref1 = refs[0] if len(refs) > 0 else {}
            ref2 = refs[1] if len(refs) > 1 else {}
            rows.append({
                "match_id": int(match_id),
                "competition_id": cid,
                "referee1_name": ref1.get("name"),
                "referee1_surname": ref1.get("surname"),
                "referee1_country": ref1.get("countryOfBirth"),
                "referee2_name": ref2.get("name"),
                "referee2_surname": ref2.get("surname"),
                "referee2_country": ref2.get("countryOfBirth"),
                "shot_clock_max_seconds": match.get("shotClockMaxSeconds"),
                "shot_clock_reset_seconds": match.get("shotClockResetSeconds"),
                "exclusion_duration_seconds": match.get("exclusionDurationSeconds"),
                "brutality_duration_seconds": match.get("brutalityDurationSeconds"),
                "match_segment_length": match.get("matchSegmentLength"),
            })

        del comp, resp  # drop competitionTeams, delegates, secretaries etc immediately

        if i < len(competition_ids) - 1:
            _sleep()

    return pd.DataFrame(rows)


# --------------------------------------------------------------------------
# Part B - coaches by set cover
# --------------------------------------------------------------------------

def _greedy_match_selection(pairs):
    """
    pairs: list of (match_id, team_id) tuples for one competition, straight
    from the local dates{cid} table (two rows per match: one per team).

    Returns the smallest-effort set of match_ids such that every team_id in
    `pairs` appears in at least one selected match. This is an edge-cover
    problem (each match is an edge between its two teams); the greedy
    heuristic below repeatedly picks the match that covers the most
    still-uncovered teams, breaking ties on the lower match_id for
    determinism.
    """
    teams_by_match = {}
    for match_id, team_id in pairs:
        teams_by_match.setdefault(match_id, set()).add(team_id)

    all_teams = set(team_id for _, team_id in pairs)
    covered = set()
    selected = []

    remaining = dict(teams_by_match)
    while covered != all_teams and remaining:
        # pick the match that newly covers the most teams; tie-break on match_id
        best_match, best_gain = None, -1
        for match_id, teams in remaining.items():
            gain = len(teams - covered)
            if gain > best_gain or (gain == best_gain and (best_match is None or match_id < best_match)):
                best_match, best_gain = match_id, gain
        if best_gain <= 0:
            break  # nothing left to gain - remaining teams have no match in this competition's data
        selected.append(best_match)
        covered |= remaining.pop(best_match)

    return selected


def fetch_coaches(engine, competition_ids):
    rows = []
    total_selected_matches = 0

    for cid_idx, cid in enumerate(competition_ids):
        pairs_df = pd.read_sql(text(f'select distinct match_id, team_id from "dates{cid}"'), engine)
        pairs = list(pairs_df.itertuples(index=False, name=None))
        selected_matches = _greedy_match_selection(pairs)
        total_selected_matches += len(selected_matches)

        covered_teams = set()
        for m_idx, match_id in enumerate(selected_matches):
            resp = requests.get(_api_base() + f"Matches/{match_id}", headers=_headers(), timeout=60)
            resp.raise_for_status()
            match_data = resp.json()

            for coach_entry in match_data.get("coaches", []):
                if coach_entry.get("role") != "Head_Coach":
                    continue  # keep the grain at one row per team; drop assistants
                team_id = coach_entry.get("teamId")
                coach = coach_entry.get("coach") or {}
                if team_id is None or team_id in covered_teams:
                    continue  # already have a head coach for this team in this competition
                rows.append({
                    "competition_id": cid,
                    "team_id": int(team_id),
                    "coach_name": coach.get("name"),
                    "coach_surname": coach.get("surname"),
                    "role": coach_entry.get("role"),
                    "sampled_match_id": int(match_id),
                })
                covered_teams.add(team_id)

            del match_data, resp

            is_last_request = (cid_idx == len(competition_ids) - 1) and (m_idx == len(selected_matches) - 1)
            if not is_last_request:
                _sleep()

    return pd.DataFrame(rows), total_selected_matches


# --------------------------------------------------------------------------

def main(dry_run=False, part="both"):
    # The localhost guard applies whether or not we are writing: --dry-run still
    # reads competition ids and (match_id, team_id) pairs from the local db so
    # its report matches what a real run would do.
    engine = _engine()
    competition_ids = _competition_ids(engine)
    print(f"competition ids from local dates{{cid}} tables : {len(competition_ids)}")

    officials_df = pd.DataFrame()
    coaches_df = pd.DataFrame()

    if part in ("a", "both"):
        print(f"\n[Part A] fetching Competitions/{{id}} for {len(competition_ids)} competitions...")
        officials_df = fetch_officials(competition_ids)
        n_matches = officials_df.match_id.nunique() if not officials_df.empty else 0
        n_with_ref1 = officials_df.referee1_name.notna().sum() if not officials_df.empty else 0
        print(f"  matches seen                 : {n_matches}")
        print(f"  matches with referee1        : {n_with_ref1}")
        if not officials_df.empty:
            print(f"  distinct exclusionDurationSeconds : {sorted(officials_df.exclusion_duration_seconds.dropna().unique().tolist())}")
            print(f"  distinct shotClockMaxSeconds      : {sorted(officials_df.shot_clock_max_seconds.dropna().unique().tolist())}")

    if part in ("b", "both"):
        print(f"\n[Part B] set-covering matches per competition, then fetching Matches/{{id}}...")
        coaches_df, total_matches = fetch_coaches(engine, competition_ids)
        n_pairs = coaches_df.shape[0] if not coaches_df.empty else 0
        print(f"  matches fetched (set cover)  : {total_matches}")
        print(f"  team-competition pairs with a coach : {n_pairs}")

    if dry_run:
        print("\n[dry-run] nothing written")
        return

    with engine.begin() as conn:
        if part in ("a", "both") and not officials_df.empty:
            officials_df.to_sql(TABLE_OFFICIALS, con=conn, if_exists="replace", index=False)
            conn.execute(text(f"CREATE INDEX IF NOT EXISTS idx_{TABLE_OFFICIALS}_match ON {TABLE_OFFICIALS} (match_id)"))
            print(f"\nwrote {len(officials_df)} rows to {TABLE_OFFICIALS}")
        if part in ("b", "both") and not coaches_df.empty:
            coaches_df.to_sql(TABLE_COACHES, con=conn, if_exists="replace", index=False)
            conn.execute(text(f"CREATE INDEX IF NOT EXISTS idx_{TABLE_COACHES}_comp_team ON {TABLE_COACHES} (competition_id, team_id)"))
            print(f"wrote {len(coaches_df)} rows to {TABLE_COACHES}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="Report without writing")
    ap.add_argument("--part", choices=["a", "b", "both"], default="both", help="Which part to run")
    main(**vars(ap.parse_args()))
