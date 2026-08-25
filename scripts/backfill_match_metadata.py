#!/usr/bin/env python3
"""
backfill_match_metadata.py

Fetches match metadata (date, round, stage, scores, referees) from the
competition API and patches existing local postgres dates{id} tables —
no re-scraping required.

After patching, re-runs build_merged_table and convert for every competition
so the output CSVs pick up the new columns.

Usage:
    cd data_pipeline/scripts
    python backfill_match_metadata.py
    # then run: python ../../../stats_dashboard/backend/import_csvs.py
"""
import os, sys, time, requests
import pandas as pd
from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, inspect

# ── env + paths ───────────────────────────────────────────────────────────────
env_path = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "pipeline"))

COMPETITION_URL = os.getenv("competition_url_template")
HEADERS = {
    "Authorization": os.getenv("AUTHORIZATION"),
    "User-Agent":    os.getenv("USER_AGENT"),
}

OUTPUT_BASE = Path(__file__).resolve().parent.parent / "output"

PERIOD_MAP = {
    "First_Period": "1st", "Second_Period": "2nd",
    "Third_Period": "3rd", "Fourth_Period": "4th",
}


# ── DB helpers ────────────────────────────────────────────────────────────────

def get_engine():
    return create_engine(
        f"postgresql+psycopg2://{os.getenv('db_user')}:{os.getenv('db_password')}"
        f"@{os.getenv('db_host')}:{os.getenv('db_port')}/{os.getenv('db_name')}"
    )


def get_competition_ids(engine):
    tables = inspect(engine).get_table_names()
    return sorted(int(t[5:]) for t in tables if t.startswith("dates") and t[5:].isdigit())


# ── API fetch ─────────────────────────────────────────────────────────────────

def fetch_competition_meta(comp_id: int) -> tuple[str, dict]:
    """Returns (competition_display_name, {match_id_str: meta_dict})."""
    url = COMPETITION_URL.format(competition_id=comp_id)
    resp = requests.get(url, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    comp_name = data.get("displayName") or data.get("name") or ""

    meta = {}
    for m in data.get("matches", []):
        refs = m.get("referees") or []
        start = m.get("startDate") or ""
        end   = m.get("endDate")   or ""
        meta[str(m["id"])] = {
            "match_startDate":            start[:10] if start else None,
            "match_endDate":              end[:10]   if end   else None,
            "match_round":                m.get("round")            or None,
            "match_number":               m.get("number")           or None,
            "match_competitionStage":     m.get("competitionStage") or None,
            "match_venue":                m.get("venue")            or None,
            "match_country":              m.get("country")          or None,
            "match_city":                 m.get("city")             or None,
            "match_competitionId":        comp_id,
            "match_competitionDisplayName": comp_name               or None,
            "match_homeTeamDisplayName":  m.get("homeTeamDisplayName") or None,
            "match_awayTeamDisplayName":  m.get("awayTeamDisplayName") or None,
            "match_homeTeamGoalsTotal":   m.get("homeTeamGoalsTotal"),
            "match_awayTeamGoalsTotal":   m.get("awayTeamGoalsTotal"),
            "match_status":               m.get("status")           or None,
            "referee1_id":       refs[0].get("personId")      if len(refs) > 0 else None,
            "referee1_name":     refs[0].get("name")          if len(refs) > 0 else None,
            "referee1_surname":  refs[0].get("surname")       if len(refs) > 0 else None,
            "referee1_country":  refs[0].get("countryOfBirth") if len(refs) > 0 else None,
            "referee2_id":       refs[1].get("personId")      if len(refs) > 1 else None,
            "referee2_name":     refs[1].get("name")          if len(refs) > 1 else None,
            "referee2_surname":  refs[1].get("surname")       if len(refs) > 1 else None,
            "referee2_country":  refs[1].get("countryOfBirth") if len(refs) > 1 else None,
        }
    return comp_name, meta


# ── Patch dates table ─────────────────────────────────────────────────────────

NEW_COLUMNS = {
    "match_startDate": "TEXT", "match_endDate": "TEXT",
    "match_round": "TEXT", "match_number": "TEXT",
    "match_competitionStage": "TEXT",
    "match_venue": "TEXT", "match_country": "TEXT", "match_city": "TEXT",
    "match_competitionId": "INTEGER",
    "match_competitionDisplayName": "TEXT",
    "match_homeTeamDisplayName": "TEXT", "match_awayTeamDisplayName": "TEXT",
    "match_homeTeamGoalsTotal": "NUMERIC", "match_awayTeamGoalsTotal": "NUMERIC",
    "match_status": "TEXT",
    "referee1_id": "INTEGER", "referee1_name": "TEXT",
    "referee1_surname": "TEXT", "referee1_country": "TEXT",
    "referee2_id": "INTEGER", "referee2_name": "TEXT",
    "referee2_surname": "TEXT", "referee2_country": "TEXT",
}


def patch_dates_table(engine, comp_id: int, meta: dict):
    table = f"dates{comp_id}"
    existing = {c["name"] for c in inspect(engine).get_columns(table)}

    with engine.connect() as conn:
        for col, dtype in NEW_COLUMNS.items():
            if col not in existing:
                conn.execute(text(f'ALTER TABLE "{table}" ADD COLUMN IF NOT EXISTS "{col}" {dtype}'))
        conn.commit()

        updated = 0
        for mid_str, m in meta.items():
            sets, params = [], {"mid": mid_str}
            for col, val in m.items():
                if col in NEW_COLUMNS or col in existing:
                    key = f"p_{col}"
                    sets.append(f'"{col}" = :{key}')
                    params[key] = val
            if sets:
                conn.execute(
                    text(f'UPDATE "{table}" SET {", ".join(sets)} WHERE "match_id" = :mid'),
                    params,
                )
                updated += 1
        conn.commit()

    print(f"    Updated {updated} match records in {table}")


# ── Rebuild merged table (replicates build_merged_table task) ─────────────────

def rebuild_merged_table(engine, comp_id: int):
    sql = f"""
        DROP TABLE IF EXISTS events_dates_merged_ordered_withnames_{comp_id};
        WITH
          unique_players AS (
            SELECT DISTINCT ON (player_id) * FROM dates{comp_id} ORDER BY player_id
          ),
          unique_matches AS (
            SELECT DISTINCT ON (match_id) * FROM dates{comp_id} ORDER BY match_id
          ),
          unique_teams AS (
            SELECT DISTINCT ON (team_id) team_id, team_name FROM dates{comp_id} ORDER BY team_id
          )
        SELECT
            e.*,
            CASE
              WHEN e."exclusion_fouledPlayer_teamId" IS NOT NULL THEN e."exclusion_fouledPlayer_teamId"
              WHEN e."exclusion_excludedPlayer_teamId" = m."match_homeTeamId" THEN m."match_awayTeamId"
              WHEN e."exclusion_excludedPlayer_teamId" = m."match_awayTeamId" THEN m."match_homeTeamId"
              ELSE COALESCE(
                e."swimoff_winnerSwimmer_teamId",
                e."shot_teamId",
                e."turnover_teamId",
                e."timeout_teamId"
              )
            END AS team_id,
            CONCAT(swimoff_home.player_name,   ' ', swimoff_home.player_surname)   AS swimoff_home,
            CONCAT(swimoff_away.player_name,   ' ', swimoff_away.player_surname)   AS swimoff_away,
            CONCAT(swimoff_winner.player_name, ' ', swimoff_winner.player_surname) AS swimoff_winner,
            CONCAT(shot_taken.player_name,     ' ', shot_taken.player_surname)     AS shot_taken_by,
            CONCAT(shot_assist.player_name,    ' ', shot_assist.player_surname)    AS shot_assist_by,
            CONCAT(shot_save.player_name,      ' ', shot_save.player_surname)      AS shot_saved_by,
            CONCAT(turnover_lost.player_name,  ' ', turnover_lost.player_surname)  AS turnover_lost_by,
            CONCAT(turnover_won.player_name,   ' ', turnover_won.player_surname)   AS turnover_won_by,
            CONCAT(excluded.player_name,       ' ', excluded.player_surname)       AS exclusion_foul_by,
            CONCAT(fouled.player_name,         ' ', fouled.player_surname)         AS exclusion_drawn_by,
            CONCAT(blocker.player_name,        ' ', blocker.player_surname)        AS shot_blocked_by,
            m."match_homeTeamId"              AS home_team_id,
            m."match_awayTeamId"              AS away_team_id,
            home_tn.team_name                 AS home_team_name,
            away_tn.team_name                 AS away_team_name,
            m."match_homeTeamDisplayName"     AS home_team_display_name,
            m."match_awayTeamDisplayName"     AS away_team_display_name,
            m."match_startDate"               AS match_date,
            m."match_endDate"                 AS match_end_date,
            m."match_round"                   AS match_round,
            m."match_number"                  AS match_number,
            m."match_competitionStage"        AS match_stage,
            m."match_venue"                   AS match_venue,
            m."match_country"                 AS match_country,
            m."match_city"                    AS match_city,
            m."match_competitionId"           AS match_competition_id,
            m."match_competitionDisplayName"  AS match_competition_name,
            m."match_homeTeamGoalsTotal"      AS home_goals_total,
            m."match_awayTeamGoalsTotal"      AS away_goals_total,
            m."match_status"                  AS match_status,
            m."referee1_name"                 AS referee1_name,
            m."referee1_surname"              AS referee1_surname,
            m."referee1_country"              AS referee1_country,
            m."referee2_name"                 AS referee2_name,
            m."referee2_surname"              AS referee2_surname,
            m."referee2_country"              AS referee2_country,
            COALESCE(shot_taken.player_height,   fouled.player_height,   turnover_lost.player_height,   swimoff_winner.player_height)   AS attack_player_height,
            COALESCE(shot_taken.player_weight,   fouled.player_weight,   turnover_lost.player_weight,   swimoff_winner.player_weight)   AS attack_player_weight,
            COALESCE(shot_taken."player_primaryPosition", fouled."player_primaryPosition", turnover_lost."player_primaryPosition", swimoff_winner."player_primaryPosition") AS attack_player_position,
            COALESCE(shot_save.player_height,    excluded.player_height,  turnover_won.player_height)    AS defence_player_height,
            COALESCE(shot_save.player_weight,    excluded.player_weight,  turnover_won.player_weight)    AS defence_player_weight,
            COALESCE(shot_save."player_primaryPosition", excluded."player_primaryPosition", turnover_won."player_primaryPosition") AS defence_player_position,
            (
              CASE e.period
                WHEN 'First_Period'  THEN 1 * 8 * 3 * 60
                WHEN 'Second_Period' THEN 1 * 8 * 2 * 60
                WHEN 'Third_Period'  THEN 1 * 8 * 1 * 60
                WHEN 'Fourth_Period' THEN 0
                ELSE 0
              END + (e.minute * 60) + e.seconds
            ) AS game_time_seconds
        INTO events_dates_merged_ordered_withnames_{comp_id}
        FROM events{comp_id} e
        LEFT JOIN unique_players swimoff_home   ON e."swimoff_homeTeamSwimmer_playerId" = swimoff_home.player_id
        LEFT JOIN unique_players swimoff_away   ON e."swimoff_awayTeamSwimmer_playerId" = swimoff_away.player_id
        LEFT JOIN unique_players swimoff_winner ON e."swimoff_winnerSwimmer_playerId"   = swimoff_winner.player_id
        LEFT JOIN unique_players shot_taken     ON e."shot_takenBy_playerId"            = shot_taken.player_id
        LEFT JOIN unique_players shot_assist    ON e."shot_assistedBy_playerId"         = shot_assist.player_id
        LEFT JOIN unique_players shot_save      ON e."shot_savedBy_playerId"            = shot_save.player_id
        LEFT JOIN unique_players turnover_lost  ON e."turnover_lostPossesionPlayer_playerId" = turnover_lost.player_id
        LEFT JOIN unique_players turnover_won   ON e."turnover_wonPossesionPlayer_playerId"  = turnover_won.player_id
        LEFT JOIN unique_players excluded       ON e."exclusion_excludedPlayer_playerId"     = excluded.player_id
        LEFT JOIN unique_players fouled         ON e."exclusion_fouledPlayer_playerId"       = fouled.player_id
        LEFT JOIN unique_players blocker        ON e."shot_blockedBy_playerId"               = blocker.player_id
        LEFT JOIN unique_matches m              ON e."matchId" = m.match_id
        LEFT JOIN unique_teams home_tn          ON m."match_homeTeamId" = home_tn.team_id
        LEFT JOIN unique_teams away_tn          ON m."match_awayTeamId" = away_tn.team_id
        ORDER BY e."matchId" ASC,
            CASE e.period
                WHEN 'First_Period'  THEN 1
                WHEN 'Second_Period' THEN 2
                WHEN 'Third_Period'  THEN 3
                WHEN 'Fourth_Period' THEN 4
                ELSE 999
            END,
            e.minute DESC, e.seconds DESC;
    """
    with engine.connect() as conn:
        conn.execute(text(sql))
        conn.commit()
    print(f"    Rebuilt merged table for competition {comp_id}")


# ── Convert merged table → output CSVs (replicates convert task) ──────────────

def convert_competition(engine, comp_id: int):
    from data_pipeline import _convert_match, _route_folder, ALL_DIRS

    for d in ALL_DIRS:
        d.mkdir(parents=True, exist_ok=True)

    full = pd.read_sql_query(
        f"SELECT * FROM events_dates_merged_ordered_withnames_{comp_id}", con=engine
    )
    full["period"] = full["period"].map(PERIOD_MAP).fillna(full["period"])

    match_ids = sorted(full["matchId"].unique())
    dirs_used = set()
    count = 0

    for match_id in match_ids:
        match_df = full[full["matchId"] == match_id].copy()
        home = match_df["home_team_name"].iloc[0]
        away = match_df["away_team_name"].iloc[0]
        safe_name = f"{match_id}_{home}_vs_{away}".replace(" ", "_").replace("/", "-")[:80]

        # The merged table aliases the competition name as match_competition_name;
        # looking only for the raw API name always missed and routed every match
        # to output/other.
        comp_name = next(
            (match_df[c].iloc[0] for c in ("match_competition_name", "match_competitionDisplayName")
             if c in match_df.columns),
            "",
        ) or ""
        out_dir = _route_folder(comp_name)
        dirs_used.add(out_dir)

        out = _convert_match(match_df)
        out.to_csv(out_dir / f"{safe_name}.csv", index=False)
        count += 1

    # Combined per-folder CSVs are not written: a folder pools seasons and both
    # genders, so concatenating one mixes populations. See data_pipeline.convert.
    for folder in dirs_used:
        stale = folder / f"_all_matches_{folder.name}.csv"
        if stale.exists():
            stale.unlink()

    print(f"    Converted {count} matches for competition {comp_id}")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    engine = get_engine()
    comp_ids = get_competition_ids(engine)
    print(f"Found {len(comp_ids)} competitions: {comp_ids}\n")

    for comp_id in comp_ids:
        print(f"── Competition {comp_id} ──")
        try:
            comp_name, meta = fetch_competition_meta(comp_id)
            print(f"  API: {comp_name!r} — {len(meta)} matches")
        except Exception as e:
            print(f"  ERROR fetching API: {e} — skipping")
            continue

        try:
            patch_dates_table(engine, comp_id, meta)
        except Exception as e:
            print(f"  ERROR patching dates table: {e} — skipping")
            continue

        try:
            rebuild_merged_table(engine, comp_id)
        except Exception as e:
            print(f"  ERROR rebuilding merged table: {e} — skipping convert")
            continue

        try:
            convert_competition(engine, comp_id)
        except Exception as e:
            print(f"  ERROR converting: {e}")

        time.sleep(0.5)

    print("\n✓ Backfill complete.")
    print("Next step: run  python stats_dashboard/backend/import_csvs.py  to push to Neon.")


if __name__ == "__main__":
    main()
