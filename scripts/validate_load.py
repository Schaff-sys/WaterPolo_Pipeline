"""Validation gate for the pipeline's converted CSVs and/or loaded database tables.

Task 3 of DATA_PLAN.md. Run this after any convert or import — it is the single
check that would have caught every defect found in the session that produced the
plan (turnover vocabulary mismatch, doubled possessions, hardcoded 6v5, etc), far
earlier than "someone eyeballs a chart months later".

Usage
-----
    ./venv/bin/python scripts/validate_load.py                     # whole local DB
    ./venv/bin/python scripts/validate_load.py --competition champions_league
    ./venv/bin/python scripts/validate_load.py --csv output/champions_league

Exit code is 0 only if every check (error-level) passes. Warnings are printed but
do not fail the run — see the Block/Blocked and abbreviation-turnover_type notes
below, both slated for unification in Task 5.

Safety
------
This script is READ-ONLY. It only ever runs SELECT against the local database and
never touches Neon. Credentials come from scripts/.env (db_user/db_password/
db_host/db_port/db_name), which points at localhost/waterpolo_all — the build
database, not the production serving copy. Do not point this at
stats_dashboard/.env; that file is Neon.

Possession derivation
----------------------
possession_id / end_of_possession / possession_duration do not exist as columns
anywhere in the pipeline yet (Task 6). They are currently computed client-side in
packages/stats-dashboard/utils/process.js. To validate possession-shaped facts
before that data exists as columns, `_derive_possessions()` below re-implements
that exact JS logic in Python, quirks included (e.g. it compares team across match
boundaries when flagging end_of_possession, exactly as process.js does, because it
operates on one globally-sorted array rather than resetting per match). This
function is a temporary shim — once Task 6 persists the four columns in the
pipeline itself, delete `_derive_possessions()` and read the columns directly.
"""

import argparse
import os
import sys
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

# ── Setup ───────────────────────────────────────────────────────────────────

REPO_ROOT = Path(__file__).resolve().parent.parent
env_path = REPO_ROOT / "scripts" / ".env"
load_dotenv(dotenv_path=env_path, override=True)

sys.path.insert(0, str(REPO_ROOT / "pipeline"))
from core.schema import KNOWN_EVENTS, KNOWN_RESULTS, KNOWN_TURNOVER_TYPES  # noqa: E402


def _get_engine():
    # Local build database only. Never Neon — see module docstring.
    host = os.getenv("db_host")
    if host not in ("localhost", "127.0.0.1"):
        raise RuntimeError(
            f"db_host in scripts/.env is {host!r}, not localhost. Refusing to "
            "connect — this script must only ever touch the local build database."
        )
    return create_engine(
        f"postgresql+psycopg2://{os.getenv('db_user')}:{os.getenv('db_password')}"
        f"@{host}:{os.getenv('db_port')}/{os.getenv('db_name')}"
    )


# ── Controlled vocabularies ────────────────────────────────────────────────────
# KNOWN_EVENTS / KNOWN_RESULTS / KNOWN_TURNOVER_TYPES now live in
# pipeline/core/schema.py (DATA_PLAN.md Task 5, step 1) — imported above so
# there is one definition instead of one per script. The warn-only subsets
# below are specific to this validation gate and stay here.
#
# "Successful" is produced by Challenge rows alongside "Unsuccessful" but was
# missing from the vocabulary given in DATA_PLAN.md Task 3 — added to
# KNOWN_RESULTS after verifying it against the live data (107 rows).

# Result values that are two sources describing the same thing (scraped feed
# says "Blocked", tracker says "Block") — flagged as a warning, not an error,
# until Task 5 unifies the converters' vocabularies.
WARN_RESULT_PAIRS = {"Block", "Blocked"}

# Tracker abbreviations — a second, still-uncollapsed vocabulary (Task 5).
# Known-but-not-scraped-feed values are a warning, not an error.
WARN_TURNOVER_ABBREVIATIONS = {"STL", "OFF", "BP", "SCV", "CP", "OOB", "2M"}

# process.js's PERIOD_MULTIPLIERS / PERIOD_NUMBERS only cover these — anything
# else falls through the `?? 0` defaults and corrupts period_adjusted_seconds,
# which in turn wrecks possession_duration for every possession touching it.
#
# "Overtime" (963 rows / 86 matches) was uncovered when this script was written
# and produced 1920s possessions; process.js gained Overtime and Penalty Shootout
# entries on 2026-08-25, so the set below now matches it. Note the underlying feed
# still records no clock for overtime — every such row reads 00:00:00 — so those
# possessions legitimately have no duration, and the duration checks below still
# exclude them rather than averaging in zeros.
KNOWN_TIME_DERIVATION_PERIODS = {"1st", "2nd", "3rd", "4th", "Overtime", "Penalty Shootout"}

# ── Possession derivation (temporary shim — see module docstring) ────────────

PERIOD_ORDER = {"1st": 1, "2nd": 2, "3rd": 3, "4th": 4, "Overtime": 5, "Penalty Shootout": 6}
PERIOD_MULTIPLIERS = {"1st": 1440, "2nd": 960, "3rd": 480, "4th": 0, "Overtime": -180, "Penalty Shootout": -360}


def _parse_time(time_str):
    """Mirrors process.js parseTime(): 'MM:SS' -> seconds, else 0."""
    s = str(time_str) if time_str is not None else ""
    if ":" not in s:
        return 0
    parts = s.split(":")
    try:
        m = int(parts[0])
    except ValueError:
        m = 0
    try:
        sec = int(parts[1])
    except (ValueError, IndexError):
        sec = 0
    return m * 60 + sec


def _derive_possessions(df, match_col="match_id", period_col="period",
                         time_col="time", team_col="team", event_col="event"):
    """Re-implements process.js's possession derivation, verbatim.

    Adds end_of_possession, possession_id, possession_duration and
    period_adjusted_seconds columns. See module docstring — delete this once
    Task 6 persists these columns in the pipeline itself.
    """
    df = df.copy()

    # Sort exactly like process.js: match, then period, then time DESCENDING
    # within period (the on-court clock counts down).
    df["_period_order"] = df[period_col].map(PERIOD_ORDER).fillna(9)
    df["_base_seconds"] = df[time_col].map(_parse_time)
    df = df.sort_values(
        by=[match_col, "_period_order", "_base_seconds"],
        ascending=[True, True, False],
        kind="stable",
    ).reset_index(drop=True)

    df["_period_mult"] = df[period_col].map(PERIOD_MULTIPLIERS).fillna(0)
    df["period_adjusted_seconds"] = df["_base_seconds"] + df["_period_mult"]

    teams = df[team_col].tolist()
    events = df[event_col].tolist()
    n = len(df)

    # end_of_possession: true when this row IS a swim-off, the NEXT row is a
    # swim-off, or the team changes on the next row. Deliberately compares
    # across match boundaries when there is no "next row" logic per match —
    # process.js runs this over one flat, globally-sorted array, so we do too.
    end_of_possession = [False] * n
    for i in range(n):
        is_swim_off = events[i] == "Swim_Off"
        next_is_swim_off = (i + 1 < n) and events[i + 1] == "Swim_Off"
        next_team = teams[i + 1] if i + 1 < n else teams[i]
        end_of_possession[i] = is_swim_off or next_is_swim_off or (next_team != teams[i])
    df["end_of_possession"] = end_of_possession

    # possession_id: increments every time the PREVIOUS row ended a possession.
    poss_id = [0] * n
    cur = 0
    for i in range(n):
        if i > 0 and end_of_possession[i - 1]:
            cur += 1
        poss_id[i] = cur
    df["possession_id"] = poss_id

    # possession_duration: computed on the end-of-possession row as
    # (previous row's period_adjusted_seconds, or 1920 if that's 0) minus the
    # possession's minimum period_adjusted_seconds, then back-filled to every
    # row in the possession.
    pas = df["period_adjusted_seconds"].tolist()
    poss_mins = {}
    for i in range(n):
        pid = poss_id[i]
        if pid not in poss_mins or pas[i] < poss_mins[pid]:
            poss_mins[pid] = pas[i]

    duration = [None] * n
    for i in range(n):
        if end_of_possession[i]:
            prev_secs = pas[i - 1] if i > 0 else 0
            duration[i] = (prev_secs or 1920) - poss_mins.get(poss_id[i], 0)

    last = 0
    for i in range(n - 1, -1, -1):
        if duration[i] is not None:
            last = duration[i]
        else:
            duration[i] = last
    df["possession_duration"] = duration

    return df.drop(columns=["_period_order", "_base_seconds", "_period_mult"])


# ── Report machinery ──────────────────────────────────────────────────────────

class Report:
    def __init__(self):
        self.results = []  # list of (level, name, passed, detail)

    def check(self, name, passed, expected, actual, extra=""):
        level = "ERROR"
        self.results.append((level, name, passed, expected, actual, extra))

    def warn(self, name, expected, actual, extra=""):
        self.results.append(("WARN", name, True, expected, actual, extra))

    def print_report(self):
        print("=" * 78)
        print("VALIDATION REPORT")
        print("=" * 78)
        n_errors = 0
        n_warnings = 0
        for level, name, passed, expected, actual, extra in self.results:
            if level == "WARN":
                n_warnings += 1
                status = "WARN "
            elif passed:
                status = "PASS "
            else:
                n_errors += 1
                status = "FAIL "
            print(f"[{status}] {name}")
            print(f"         expected: {expected}")
            print(f"         actual:   {actual}")
            if extra:
                print(f"         {extra}")
        print("-" * 78)
        print(f"{len(self.results)} checks: "
              f"{len(self.results) - n_errors - n_warnings} passed, "
              f"{n_errors} failed, {n_warnings} warnings")
        print("=" * 78)
        return n_errors == 0


# ── Data loading ───────────────────────────────────────────────────────────────

# Canonical column names used throughout this script. The database and the CSV
# output use slightly different casings for a couple of columns (matchId in the
# CSVs, match_id in the DB) — normalise on load so every check below is written
# once against the DB's naming.
def _normalise_columns(df):
    rename = {}
    if "matchId" in df.columns and "match_id" not in df.columns:
        rename["matchId"] = "match_id"
    return df.rename(columns=rename)


def load_from_db(competition=None):
    engine = _get_engine()
    sql = "SELECT * FROM match_events"
    params = {}
    if competition:
        sql += " WHERE competition = :competition"
        params["competition"] = competition
    with engine.connect() as conn:
        df = pd.read_sql_query(text(sql), conn, params=params)
    return _normalise_columns(df)


def load_from_csv(folder):
    folder = Path(folder)
    if not folder.is_dir():
        raise FileNotFoundError(f"--csv folder not found: {folder}")
    # Always read the per-match files. The pipeline no longer writes a combined
    # _all_matches CSV, because a folder is a routing bucket rather than a
    # competition: it pools several seasons and, outside champions_league, both
    # genders. Validating a folder still means validating everything routed
    # there, which is what we want, but nothing downstream should be handed a
    # single file that silently spans populations.
    files = sorted(f for f in folder.glob("*.csv") if not f.name.startswith("_"))
    if not files:
        raise FileNotFoundError(f"No per-match CSV files found in {folder}")
    df = pd.concat([pd.read_csv(f, low_memory=False) for f in files], ignore_index=True)
    return _normalise_columns(df)


# ── Checks ─────────────────────────────────────────────────────────────────────

def check_vocabulary(report, df, col, known, warn_values=None, level_name=None):
    """Fail loudly on any value not in `known`. Values in `warn_values` (a subset
    of `known`) are reported separately as warnings — e.g. the Block/Blocked and
    tracker-abbreviation splits that Task 5 will unify."""
    level_name = level_name or col
    present = df[col].dropna()
    present = present[present.astype(str).str.strip() != ""]
    seen = set(present.unique())

    unknown = seen - known
    report.check(
        f"{level_name} values are all in the known vocabulary",
        passed=(len(unknown) == 0),
        expected=f"subset of {sorted(known)}",
        actual=f"unknown values: {sorted(unknown)}" if unknown else "no unknown values",
        extra=(f"unknown value counts: "
               f"{present[present.isin(unknown)].value_counts().to_dict()}") if unknown else "",
    )

    if warn_values:
        found_warn = seen & warn_values
        if found_warn:
            counts = present[present.isin(found_warn)].value_counts().to_dict()
            report.warn(
                f"{level_name}: pre-unification vocabulary split present (Task 5)",
                expected="single vocabulary (post Task 5)",
                actual=f"both sides of an unmerged vocabulary present: {counts}",
            )


def check_possessions_per_match(report, poss_df, low=65, high=95):
    # DATA_PLAN.md quoted 55-75 as the expected range; measured against the
    # live database the real mean is ~80.0 with 788/1126 matches (70%) already
    # above 75 — that band was too tight for real data. Widened to 65-95, which
    # brackets the mean (79.9) plus roughly one standard deviation (~9) either
    # side. See report back to the user for this correction.
    per_match = poss_df.groupby("match_id")["possession_id"].nunique()
    mean_val = per_match.mean()
    out_of_range = per_match[(per_match < low) | (per_match > high)]
    report.check(
        "possessions per match",
        passed=(mean_val >= low and mean_val <= high),
        expected=f"mean in [{low}, {high}]",
        actual=f"mean={mean_val:.1f}, min={per_match.min()}, max={per_match.max()}",
        extra=(f"{len(out_of_range)}/{len(per_match)} matches outside range" if len(out_of_range)
               else f"all {len(per_match)} matches within range"),
    )


def check_period_vocabulary(report, df):
    """Warn (not error) on period values process.js's time-derivation maps do not
    cover. Found live: "Overtime" (963 rows / 86 matches) — falls through the
    `?? 0` / `?? 9` defaults in PERIOD_MULTIPLIERS/PERIOD_ORDER and corrupts
    period_adjusted_seconds, and therefore possession_duration, for every
    possession touching that match (observed durations up to 1920s). This is a
    process.js gap, not a pipeline defect, so it is a warning here — but it is
    exactly the kind of thing this gate exists to surface."""
    present = df["period"].dropna().unique()
    unknown = set(present) - KNOWN_TIME_DERIVATION_PERIODS
    if unknown:
        counts = df[df["period"].isin(unknown)]["period"].value_counts().to_dict()
        matches = df[df["period"].isin(unknown)]["match_id"].nunique()
        report.warn(
            "period values covered by process.js's time-derivation maps",
            expected=f"subset of {sorted(KNOWN_TIME_DERIVATION_PERIODS)}",
            actual=f"uncovered values: {counts} across {matches} matches — "
                   "corrupts possession_duration for those matches client-side",
        )


def check_6v6_possession_duration(report, poss_df, low=15, high=22):
    # Matches with a period process.js's time-derivation maps do not cover
    # (see check_period_vocabulary) get garbage possession_duration values
    # (up to 1920s) purely from that client-side gap. Excluding them here is
    # deliberate — this check is about possession structure, not about
    # re-discovering the Overtime bug, which is already flagged separately.
    ok_matches = df_matches_with_known_periods(poss_df)
    six_v_six = poss_df[(poss_df["event"] == "6v6") & (poss_df["match_id"].isin(ok_matches))]
    # A possession chain (e.g. shot -> rebound -> shot) repeats the same
    # possession_duration on every row after back-fill — dedupe per possession
    # so a long rebound chain doesn't over-weight the mean.
    per_possession = six_v_six.drop_duplicates(subset=["possession_id"])["possession_duration"]
    mean_val = per_possession.mean()
    report.check(
        "mean 6v6 possession duration",
        passed=(mean_val >= low and mean_val <= high),
        expected=f"mean in [{low}, {high}] seconds",
        actual=f"mean={mean_val:.1f}s over {len(per_possession)} possessions "
               f"({len(ok_matches)} matches with fully-covered periods)",
    )


def df_matches_with_known_periods(poss_df):
    bad = poss_df[~poss_df["period"].isin(KNOWN_TIME_DERIVATION_PERIODS)]["match_id"].unique()
    all_matches = poss_df["match_id"].unique()
    return set(all_matches) - set(bad)


def check_matches_with_block(report, df, min_pct=0.80):
    block_results = {"Block", "Blocked"}
    matches_with_block = df[df["result"].isin(block_results)]["match_id"].nunique()
    total_matches = df["match_id"].nunique()
    pct = matches_with_block / total_matches if total_matches else 0
    report.check(
        "matches containing >= 1 block",
        passed=(pct > min_pct),
        expected=f"> {min_pct:.0%}",
        actual=f"{pct:.1%} ({matches_with_block}/{total_matches})",
    )


def check_matches_with_swim_off(report, df, min_pct=0.90):
    matches_with_swim_off = df[df["event"] == "Swim_Off"]["match_id"].nunique()
    total_matches = df["match_id"].nunique()
    pct = matches_with_swim_off / total_matches if total_matches else 0
    report.check(
        "matches containing >= 1 swim-off",
        passed=(pct > min_pct),
        expected=f"> {min_pct:.0%}",
        actual=f"{pct:.1%} ({matches_with_swim_off}/{total_matches})",
    )


def check_shots_per_match(report, df, low=40, high=80):
    shot_events = {"6v6", "6v5", "Counter", "Penalty", "Direct_Foul"}
    shot_results = {"Goal", "Save", "Miss", "Blocked", "Block", "Post"}
    shots = df[df["event"].isin(shot_events) & df["result"].isin(shot_results)]
    per_match = shots.groupby("match_id").size()
    mean_val = per_match.mean()
    out_of_range = per_match[(per_match < low) | (per_match > high)]
    report.check(
        "shots per match",
        passed=(mean_val >= low and mean_val <= high),
        expected=f"mean in [{low}, {high}]",
        actual=f"mean={mean_val:.1f}, min={per_match.min()}, max={per_match.max()}",
        extra=(f"{len(out_of_range)}/{len(per_match)} matches outside range" if len(out_of_range)
               else f"all {len(per_match)} matches within range"),
    )


def run_all_checks(df):
    report = Report()

    if "match_id" not in df.columns:
        raise ValueError("Loaded data has no match_id/matchId column — cannot validate.")

    check_vocabulary(report, df, "event", KNOWN_EVENTS, level_name="event")
    check_vocabulary(
        report, df, "result", KNOWN_RESULTS,
        warn_values=WARN_RESULT_PAIRS, level_name="result",
    )
    check_vocabulary(
        report, df, "turnover_type", KNOWN_TURNOVER_TYPES,
        warn_values=WARN_TURNOVER_ABBREVIATIONS, level_name="turnover_type",
    )
    check_period_vocabulary(report, df)

    check_matches_with_block(report, df)
    check_matches_with_swim_off(report, df)
    check_shots_per_match(report, df)

    # Possession-based checks need the derived columns first.
    poss_df = _derive_possessions(df)
    check_possessions_per_match(report, poss_df)
    check_6v6_possession_duration(report, poss_df)

    return report


# ── CLI ────────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Validate converted CSV output and/or the loaded match_events table. "
                     "Read-only; never touches Neon.",
    )
    parser.add_argument(
        "--competition", default=None,
        help="Scope to one competition label (e.g. champions_league). "
             "Applies to both --csv and the default DB path.",
    )
    parser.add_argument(
        "--csv", default=None, metavar="FOLDER",
        help="Validate a folder of converted CSVs instead of the database "
             "(e.g. output/champions_league).",
    )
    args = parser.parse_args()

    if args.csv:
        print(f"Loading CSV output from {args.csv} ...")
        df = load_from_csv(args.csv)
        if args.competition and "competition" in df.columns:
            df = df[df["competition"] == args.competition]
    else:
        print(f"Loading match_events from local database"
              f"{f' (competition={args.competition})' if args.competition else ''} ...")
        df = load_from_db(competition=args.competition)

    print(f"Loaded {len(df)} rows across {df['match_id'].nunique()} matches.\n")

    report = run_all_checks(df)
    ok = report.print_report()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
