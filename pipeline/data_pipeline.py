from datetime import timedelta
import multiprocessing
import datetime
import sys, os
import pandas as pd
from pathlib import Path
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from prefect import flow, task, get_run_logger

# Add scripts folder to path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../scripts')))

from data_scraper import main_scraper
from clean_jsons import main_clean
from database_save import main_save
from thefosh_scraper import main_fosh_scraper, main_fosh_save, main_fosh_convert

# Vocabularies and the stateless helpers live in pipeline/core, shared with the
# other conversion paths and with scripts/validate_load.py so there is one
# definition of each. They are re-exported here under their old names because
# scripts/backfill_match_metadata.py imports them from this module.
from core.schema import PERIOD_MAP, SHOT_TYPE_MAP
from core.convert import (
    OUTPUT_BASE, CL_DIR, WORLD_CHAMPS_DIR, OLYMPICS_DIR, EURO_DIR,
    WORLD_CUP_DIR, OTHER_DIR, ALL_DIRS,
    _route_folder, _team_label, _is_true, _shot_event, _shot_result, _make_time,
)

multiprocessing.set_start_method("spawn", force=True)

env_path = Path(__file__).resolve().parent.parent / "scripts" / ".env"
load_dotenv(dotenv_path=env_path, override=True)


def _get_engine():
    return create_engine(
        f"postgresql+psycopg2://{os.getenv('db_user')}:{os.getenv('db_password')}"
        f"@{os.getenv('db_host')}:{os.getenv('db_port')}/{os.getenv('db_name')}"
    )


def _convert_match(df):
    home_id   = df["home_team_id"].iloc[0]
    away_id   = df["away_team_id"].iloc[0]
    home_name = df["home_team_name"].iloc[0]
    away_name = df["away_team_name"].iloc[0]

    # Match-level metadata — same for every row in this match
    first = df.iloc[0]
    def _m(col): return first.get(col) if col in df.columns else None
    match_meta = {
        "match_date":             _m("match_date"),
        "match_round":            _m("match_round"),
        "match_stage":            _m("match_stage"),
        "match_venue":            _m("match_venue"),
        "match_country":          _m("match_country"),
        "match_city":             _m("match_city"),
        "match_competition_id":   _m("match_competition_id"),
        "match_competition_name": _m("match_competition_name"),
        "home_team_display_name": _m("home_team_display_name"),
        "away_team_display_name": _m("away_team_display_name"),
        "home_goals_total":       _m("home_goals_total"),
        "away_goals_total":       _m("away_goals_total"),
        "match_status":           _m("match_status"),
        "referee1_name":          _m("referee1_name"),
        "referee1_surname":       _m("referee1_surname"),
        "referee1_country":       _m("referee1_country"),
        "referee2_name":          _m("referee2_name"),
        "referee2_surname":       _m("referee2_surname"),
        "referee2_country":       _m("referee2_country"),
        "home_coach_name":        _m("home_coach_name"),
        "home_coach_surname":     _m("home_coach_surname"),
        "away_coach_name":        _m("away_coach_name"),
        "away_coach_surname":     _m("away_coach_surname"),
        # Stated by the feed rather than assumed. Note every match carries the
        # same values, so these look like arena defaults; use them, but do not
        # read per-competition variation into them that is not there.
        "shot_clock_max_seconds":     _m("shot_clock_max_seconds"),
        "exclusion_duration_seconds": _m("exclusion_duration_seconds"),
        "match_segment_length":       _m("match_segment_length"),
    }

    def tl(tid):
        return _team_label(tid, home_id, home_name, away_id, away_name)

    def poss_team(r):
        t = r["type"]
        if t == "Shot":
            return r["shot_teamId"]
        if t == "Exclusion":
            excl = r["exclusion_teamId"]
            return away_id if excl == home_id else home_id
        if t == "Turnover":
            return r["turnover_teamId"]
        return None

    cur_poss = None
    excl_in_poss = False
    rows = []

    _EMPTY_ROW = {
        "subevent_defence": None, "subevent_attack": None, "shot_type": None,
        "turnover_type": None, "exclusion_type": None, "cardcolour_input": None,
        "cardteam_input": None, "player_in_attack": None, "player_id_attack": None,
        "player_name_attack": None, "critical_pass_player": None,
        "player_id_critical_pass": None, "player_name_critical_pass": None,
        "player_in_defence": None, "player_id_defence": None, "player_name_defence": None,
        "x_shot": None, "y_shot": None, "x_location": None, "y_location": None, "passes": None,
        "player_attack_height": None, "player_attack_weight": None, "player_attack_position": None,
        "player_defence_height": None, "player_defence_weight": None, "player_defence_position": None,
        "player_attack_birth_year": None, "player_defence_birth_year": None,
    }

    def _player_attrs(r):
        return {
            "player_attack_height":   r.get("attack_player_height"),
            "player_attack_weight":   r.get("attack_player_weight"),
            "player_attack_position": r.get("attack_player_position"),
            "player_defence_height":  r.get("defence_player_height"),
            "player_defence_weight":  r.get("defence_player_weight"),
            "player_defence_position": r.get("defence_player_position"),
            # Birth year rather than a stored age: an age would go stale, and the
            # dashboard wants age at the match date anyway. See
            # scripts/fetch_birth_years.py for why the year and not the date.
            "player_attack_birth_year":  r.get("attack_player_birth_year"),
            "player_defence_birth_year": r.get("defence_player_birth_year"),
        }

    for _, r in df.iterrows():
        etype = r["type"]

        if etype == "Swim_Off":
            winner_tid = r.get("swimoff_winnerSwimmer_teamId")
            winner_valid = winner_tid is not None and not (isinstance(winner_tid, float) and pd.isna(winner_tid))
            row = {
                **_EMPTY_ROW,
                "period":  r["period"],
                "matchId": r["matchId"],
                "event":   "Swim_Off",
                "result":  "Win" if winner_valid else None,
                "time":    _make_time(r.get("minute", 8), r.get("seconds", 0)),
                "team":    tl(winner_tid) if winner_valid else None,
                "player_in_attack":   r.get("swimoff_winnerSwimmer_playerId"),
                "player_name_attack": r.get("swimoff_winner"),
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)
            continue

        if etype == "Timeout":
            timeout_tid = r.get("timeout_teamId")
            row = {
                **_EMPTY_ROW,
                "period":  r["period"],
                "matchId": r["matchId"],
                "event":   "Timeout",
                "result":  "Timeout",
                "time":    _make_time(r.get("minute", 0), r.get("seconds", 0)),
                "team":    tl(timeout_tid),
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)
            continue

        if etype == "Challenge":
            challenge_tid = r.get("challenge_teamId")
            is_successful = r.get("challenge_isSuccessful")
            row = {
                **_EMPTY_ROW,
                "period":  r["period"],
                "matchId": r["matchId"],
                "event":   "Challenge",
                "result":  "Successful" if _is_true(is_successful) else "Unsuccessful",
                "time":    _make_time(r.get("minute", 0), r.get("seconds", 0)),
                "team":    tl(challenge_tid),
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)
            continue

        pt = poss_team(r)
        if pt is not None:
            if cur_poss is None:
                cur_poss = pt
                excl_in_poss = False
            elif pt != cur_poss:
                cur_poss = pt
                excl_in_poss = False

        if etype == "Shot":
            defence_name = r.get("shot_saved_by") if pd.notna(r.get("shot_savedBy_playerId")) else r.get("shot_blocked_by")
            row = {
                "period":                    r["period"],
                "matchId":                   r["matchId"],
                "event":                     _shot_event(r),
                "subevent_defence":          None,
                "subevent_attack":           None,
                "result":                    _shot_result(r),
                "time":                      _make_time(r["minute"], r["seconds"]),
                "team":                      tl(r["shot_teamId"]),
                "shot_type":                 None,
                "turnover_type":             None,
                "exclusion_type":            None,
                "cardcolour_input":          None,
                "cardteam_input":            None,
                "player_in_attack":          r["shot_takenBy_capNumber"],
                "player_id_attack":          r.get("shot_takenBy_playerId"),
                "player_name_attack":        r.get("shot_taken_by"),
                "critical_pass_player":      r["shot_assistedBy_capNumber"],
                "player_id_critical_pass":   r.get("shot_assistedBy_playerId"),
                "player_name_critical_pass": r.get("shot_assist_by"),
                "player_in_defence":         r["shot_savedBy_capNumber"] if pd.notna(r.get("shot_savedBy_capNumber")) else r.get("shot_blockedBy_capNumber"),
                "player_id_defence":         r.get("shot_savedBy_playerId") if pd.notna(r.get("shot_savedBy_playerId")) else r.get("shot_blockedBy_playerId"),
                "player_name_defence":       defence_name,
                "x_shot":                    r["shot_targetX"] * 300 if pd.notna(r.get("shot_targetX")) else None,
                "y_shot":                    r["shot_targetY"] * 115 if pd.notna(r.get("shot_targetY")) else None,
                "x_location":                r["shot_locationX"] * 300 if pd.notna(r.get("shot_locationX")) else None,
                "y_location":                r["shot_locationY"] * 296 if pd.notna(r.get("shot_locationY")) else None,
                "passes":                    None,
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)

        elif etype == "Exclusion":
            excl_in_poss = True
            fouled_team = away_id if r["exclusion_teamId"] == home_id else home_id
            excl_x = r.get("exclusion_locationX")
            excl_y = r.get("exclusion_locationY")
            row = {
                "period":                    r["period"],
                "matchId":                   r["matchId"],
                "event":                     "6v6",
                "subevent_defence":          None,
                "subevent_attack":           None,
                "result":                    "Exclusion",
                "time":                      _make_time(r["minute"], r["seconds"]),
                "team":                      tl(fouled_team),
                "shot_type":                 None,
                "turnover_type":             None,
                "exclusion_type":            r["exclusion_type"],
                "cardcolour_input":          None,
                "cardteam_input":            None,
                "player_in_attack":          r["exclusion_fouledPlayer_capNumber"],
                "player_id_attack":          r.get("exclusion_fouledPlayer_playerId"),
                "player_name_attack":        r.get("exclusion_drawn_by"),
                "critical_pass_player":      None,
                "player_id_critical_pass":   None,
                "player_name_critical_pass": None,
                "player_in_defence":         r["exclusion_excludedPlayer_capNumber"],
                "player_id_defence":         r.get("exclusion_excludedPlayer_playerId"),
                "player_name_defence":       r.get("exclusion_foul_by"),
                "x_shot":                    excl_x * 300 if pd.notna(excl_x) else None,
                "y_shot":                    excl_y * 115 if pd.notna(excl_y) else None,
                "x_location":                None,
                "y_location":                None,
                "passes":                    None,
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)

        elif etype == "Turnover":
            row = {
                "period":                    r["period"],
                "matchId":                   r["matchId"],
                "event":                     "6v5" if excl_in_poss else "6v6",
                "subevent_defence":          None,
                "subevent_attack":           None,
                "result":                    "Turnover",
                "time":                      _make_time(r["minute"], r["seconds"]),
                "team":                      tl(r["turnover_teamId"]),
                "shot_type":                 None,
                "turnover_type":             r["turnover_type"],
                "exclusion_type":            None,
                "cardcolour_input":          None,
                "cardteam_input":            None,
                "player_in_attack":          r["turnover_lostPossesionPlayer_capNumber"],
                "player_id_attack":          r.get("turnover_lostPossesionPlayer_playerId"),
                "player_name_attack":        r.get("turnover_lost_by"),
                "critical_pass_player":      None,
                "player_id_critical_pass":   None,
                "player_name_critical_pass": None,
                "player_in_defence":         r["turnover_wonPossesionPlayer_capNumber"],
                "player_id_defence":         r.get("turnover_wonPossesionPlayer_playerId"),
                "player_name_defence":       r.get("turnover_won_by"),
                "x_shot":                    None,
                "y_shot":                    None,
                "x_location":                None,
                "y_location":                None,
                "passes":                    None,
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)

        elif etype == "Card":
            card_tid = r.get("card_teamId")
            row = {
                "period":                    r["period"],
                "matchId":                   r["matchId"],
                "event":                     "Card",
                "subevent_defence":          None,
                "subevent_attack":           None,
                "result":                    None,
                "time":                      _make_time(r["minute"], r["seconds"]),
                "team":                      tl(card_tid),
                "shot_type":                 None,
                "turnover_type":             None,
                "exclusion_type":            None,
                "cardcolour_input":          r.get("card_type"),
                "cardteam_input":            tl(card_tid),
                "player_in_attack":          None,
                "player_id_attack":          None,
                "player_name_attack":        None,
                "critical_pass_player":      None,
                "player_id_critical_pass":   None,
                "player_name_critical_pass": None,
                "player_in_defence":         None,
                "player_id_defence":         None,
                "player_name_defence":       None,
                "x_shot":                    None,
                "y_shot":                    None,
                "x_location":                None,
                "y_location":                None,
                "passes":                    None,
            }
            row.update(_player_attrs(r))
            row.update(match_meta)
            rows.append(row)

    return pd.DataFrame(rows)


# ── Prefect tasks ─────────────────────────────────────────────────────────────

@task(retries=1, retry_delay_seconds=300)
def scrape():
    logger = get_run_logger()
    logger.info("Starting data scraping...")
    multiprocessing.set_start_method("spawn", force=True)
    return main_scraper(logger)


@task(retries=1, retry_delay_seconds=300)
def clean(raw_data):
    logger = get_run_logger()
    logger.info("Starting data cleaning...")
    multiprocessing.set_start_method("spawn", force=True)
    return main_clean(raw_data, logger)


@task(retries=1, retry_delay_seconds=300)
def save(cleaned):
    logger = get_run_logger()
    logger.info("Starting data saving...")
    multiprocessing.set_start_method("spawn", force=True)
    return main_save(cleaned, logger)


@task(retries=1, retry_delay_seconds=300)
def build_merged_table(competition_id):
    logger = get_run_logger()
    logger.info(f"Building merged table for competition {competition_id}...")
    engine = _get_engine()
    sql = f"""
        DROP TABLE IF EXISTS events_dates_merged_ordered_withnames_{competition_id};

        WITH
          unique_players AS (
            SELECT DISTINCT ON (player_id) *
            FROM dates{competition_id}
            ORDER BY player_id
          ),
          unique_matches AS (
            SELECT DISTINCT ON (match_id) *
            FROM dates{competition_id}
            ORDER BY match_id
          ),
          unique_teams AS (
            SELECT DISTINCT ON (team_id) team_id, team_name
            FROM dates{competition_id}
            ORDER BY team_id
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
            -- match_round, match_number, match_venue, match_country, match_city and
            -- match_status are deliberately NOT selected from unique_matches: every one
            -- of them already arrives through e.*, and selecting both makes SELECT INTO
            -- fail with a duplicate column.
            m."match_competitionStage"        AS match_stage,
            m."match_competitionId"           AS match_competition_id,
            m."match_competitionDisplayName"  AS match_competition_name,
            m."match_homeTeamGoalsTotal"      AS home_goals_total,
            m."match_awayTeamGoalsTotal"      AS away_goals_total,
            m."referee1_name"                 AS referee1_name,
            m."referee1_surname"              AS referee1_surname,
            m."referee1_country"              AS referee1_country,
            m."referee2_name"                 AS referee2_name,
            m."referee2_surname"              AS referee2_surname,
            m."referee2_country"              AS referee2_country,
            hc.coach_name                     AS home_coach_name,
            hc.coach_surname                  AS home_coach_surname,
            ac.coach_name                     AS away_coach_name,
            ac.coach_surname                  AS away_coach_surname,
            mo.referee1_name                  AS official_referee1_name,
            mo.referee2_name                  AS official_referee2_name,
            mo.shot_clock_max_seconds         AS shot_clock_max_seconds,
            mo.exclusion_duration_seconds     AS exclusion_duration_seconds,
            mo.match_segment_length           AS match_segment_length,
            COALESCE(shot_taken.player_height,   fouled.player_height,   turnover_lost.player_height,   swimoff_winner.player_height)   AS attack_player_height,
            COALESCE(shot_taken.player_weight,   fouled.player_weight,   turnover_lost.player_weight,   swimoff_winner.player_weight)   AS attack_player_weight,
            COALESCE(shot_taken."player_primaryPosition", fouled."player_primaryPosition", turnover_lost."player_primaryPosition", swimoff_winner."player_primaryPosition") AS attack_player_position,
            COALESCE(shot_save.player_height,    excluded.player_height,  turnover_won.player_height)    AS defence_player_height,
            COALESCE(shot_save.player_weight,    excluded.player_weight,  turnover_won.player_weight)    AS defence_player_weight,
            COALESCE(shot_save."player_primaryPosition", excluded."player_primaryPosition", turnover_won."player_primaryPosition") AS defence_player_position,
            COALESCE(by_atk_shot.birth_year, by_atk_foul.birth_year, by_atk_turn.birth_year, by_atk_swim.birth_year) AS attack_player_birth_year,
            COALESCE(by_def_save.birth_year, by_def_excl.birth_year, by_def_turn.birth_year) AS defence_player_birth_year,
            (
              CASE e.period
                WHEN 'First_Period'  THEN 1 * 8 * 3 * 60
                WHEN 'Second_Period' THEN 1 * 8 * 2 * 60
                WHEN 'Third_Period'  THEN 1 * 8 * 1 * 60
                WHEN 'Fourth_Period' THEN 0
                ELSE 0
              END + (e.minute * 60) + e.seconds
            ) AS game_time_seconds
        INTO events_dates_merged_ordered_withnames_{competition_id}
        FROM events{competition_id} e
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
        LEFT JOIN match_officials mo            ON mo.match_id::text = e."matchId"::text
        LEFT JOIN competition_coaches hc        ON hc.competition_id = {competition_id} AND hc.team_id = m."match_homeTeamId"
        LEFT JOIN competition_coaches ac        ON ac.competition_id = {competition_id} AND ac.team_id = m."match_awayTeamId"
        LEFT JOIN player_birth_years by_atk_shot ON by_atk_shot.player_id = e."shot_takenBy_playerId"
        LEFT JOIN player_birth_years by_atk_foul ON by_atk_foul.player_id = e."exclusion_fouledPlayer_playerId"
        LEFT JOIN player_birth_years by_atk_turn ON by_atk_turn.player_id = e."turnover_lostPossesionPlayer_playerId"
        LEFT JOIN player_birth_years by_atk_swim ON by_atk_swim.player_id = e."swimoff_winnerSwimmer_playerId"
        LEFT JOIN player_birth_years by_def_save ON by_def_save.player_id = e."shot_savedBy_playerId"
        LEFT JOIN player_birth_years by_def_excl ON by_def_excl.player_id = e."exclusion_excludedPlayer_playerId"
        LEFT JOIN player_birth_years by_def_turn ON by_def_turn.player_id = e."turnover_wonPossesionPlayer_playerId"
        ORDER BY
            e."matchId" ASC,
            CASE e.period
                WHEN 'First_Period'  THEN 1
                WHEN 'Second_Period' THEN 2
                WHEN 'Third_Period'  THEN 3
                WHEN 'Fourth_Period' THEN 4
                ELSE 999
            END,
            e.minute DESC,
            e.seconds DESC;
    """
    with engine.connect() as conn:
        conn.execute(text(sql))
        conn.commit()
    logger.info(f"Merged table built for competition {competition_id}")


@task(retries=1, retry_delay_seconds=300)
def convert(competition_id):
    logger = get_run_logger()
    logger.info(f"Converting matches for competition {competition_id}...")
    engine = _get_engine()

    for d in ALL_DIRS:
        d.mkdir(parents=True, exist_ok=True)

    full = pd.read_sql_query(
        f"SELECT * FROM events_dates_merged_ordered_withnames_{competition_id}",
        con=engine,
    )
    full["period"] = full["period"].map(PERIOD_MAP).fillna(full["period"])

    match_ids = sorted(full["matchId"].unique())
    logger.info(f"Converting {len(match_ids)} matches...")

    dirs_used = set()
    for match_id in match_ids:
        match_df = full[full["matchId"] == match_id].copy()
        home = match_df["home_team_name"].iloc[0]
        away = match_df["away_team_name"].iloc[0]
        safe_name = f"{match_id}_{home}_vs_{away}".replace(" ", "_").replace("/", "-")[:80]

        comp_name = next(
            (match_df[c].iloc[0] for c in ("match_competition_name", "match_competitionDisplayName")
             if c in match_df.columns),
            "",
        )
        out_dir = _route_folder(comp_name)
        dirs_used.add(out_dir)

        out = _convert_match(match_df)
        path = out_dir / f"{safe_name}.csv"
        out.to_csv(path, index=False)
        logger.info(f"  {safe_name}: {len(out)} rows → {out_dir.name}")

    # No combined per-folder CSV is written any more. A folder is a routing
    # bucket, not a competition: champions_league holds three seasons, and
    # european_championships, world_championships, olympics and world_cup each
    # hold both the men's and the women's tournaments. Concatenating a folder
    # therefore pooled seasons and genders into one file with nothing left to
    # separate them, and any rate computed across it mixed populations that do
    # not belong together. Load a competition through the library, which lists
    # all 25 separately, or read the per-match files directly.
    for folder in dirs_used:
        stale = folder / f"_all_matches_{folder.name}.csv"
        if stale.exists():
            stale.unlink()
            logger.info(f"Removed stale combined CSV {stale.name}")


@task(retries=1, retry_delay_seconds=300)
def fosh_scrape():
    logger = get_run_logger()
    logger.info("Starting FOSH scrape...")
    return main_fosh_scraper(logger)


@task(retries=1, retry_delay_seconds=300)
def fosh_save(data):
    logger = get_run_logger()
    logger.info("Saving FOSH data to database...")
    main_fosh_save(data, logger)


@task(retries=1, retry_delay_seconds=300)
def fosh_convert(data):
    logger = get_run_logger()
    logger.info("Converting FOSH data to CSV...")
    main_fosh_convert(data, logger, output_base=OUTPUT_BASE)


@task
def notify():
    multiprocessing.set_start_method("spawn", force=True)
    logger = get_run_logger()
    logger.info("Pipeline completed successfully.")


@flow(name="pipeline", retries=0)
def pipeline():
    raw = scrape()
    cleaned = clean(raw)
    save(cleaned)
    for comp_data in cleaned:
        cid = comp_data["competition_id"]
        build_merged_table(cid)
        convert(cid)

    notify()


if __name__ == "__main__":
    pipeline()
