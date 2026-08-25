"""Pure, stateless conversion helpers shared by every source converter.

Moved out of pipeline/data_pipeline.py verbatim (DATA_PLAN.md Task 5, step 1—
a move, not a rewrite: behaviour is byte-identical to before). `_convert_match`
itself has NOT moved yet — it still lives in data_pipeline.py because it
carries the user's in-flight, uncommitted coach/referee work and touching it
is out of scope for this step.
"""

import datetime
from pathlib import Path

import pandas as pd

from .schema import SHOT_TYPE_MAP

# ── Output routing ────────────────────────────────────────────────────────────
# __file__ here is pipeline/core/convert.py, so parent.parent.parent is the
# repo root — one level deeper than when this lived in pipeline/data_pipeline.py.

OUTPUT_BASE         = Path(__file__).resolve().parent.parent.parent / "output"
CL_DIR              = OUTPUT_BASE / "champions_league"
WORLD_CHAMPS_DIR    = OUTPUT_BASE / "world_championships"
OLYMPICS_DIR        = OUTPUT_BASE / "olympics"
EURO_DIR            = OUTPUT_BASE / "european_championships"
WORLD_CUP_DIR       = OUTPUT_BASE / "world_cup"
OTHER_DIR           = OUTPUT_BASE / "other"

ALL_DIRS = [CL_DIR, WORLD_CHAMPS_DIR, OLYMPICS_DIR, EURO_DIR, WORLD_CUP_DIR, OTHER_DIR]


def _route_folder(comp_name: str) -> Path:
    c = str(comp_name).lower()
    if "champions league" in c:
        return CL_DIR
    if "olympic" in c or "tokio" in c or "tokyo" in c:
        return OLYMPICS_DIR
    if "european" in c or "len european" in c:
        return EURO_DIR
    if "world cup" in c:
        return WORLD_CUP_DIR
    if "world" in c or "fina" in c or "singapore" in c or "fukuoka" in c or "doha" in c or "budapest" in c:
        return WORLD_CHAMPS_DIR
    return OTHER_DIR


def _team_label(team_id, home_id, home_name, away_id, away_name):
    try:
        if pd.isna(team_id):
            return None
    except TypeError:
        pass
    if team_id == home_id:
        return home_name
    if team_id == away_id:
        return away_name
    return None


def _is_true(val):
    """Handle Python bool, numpy bool, int 1, string 'True'/'true' robustly."""
    return val in (True, 1, "True", "true", "1")


def _shot_event(row):
    if _is_true(row.get("shot_isFastBreak")):
        return "Counter"
    if _is_true(row.get("shot_isDirectFromFoul")):
        return "Direct_Foul"
    return SHOT_TYPE_MAP.get(row.get("shot_type"), "6v6")


def _shot_result(row):
    if row.get("shot_isGoal") is True:
        return "Goal"
    blocked = row.get("shot_blockedBy_playerId")
    if blocked is not None and not (isinstance(blocked, float) and pd.isna(blocked)) and str(blocked).strip() not in ("", "nan"):
        return "Blocked"
    saved = row.get("shot_savedBy_playerId")
    if saved is not None and not (isinstance(saved, float) and pd.isna(saved)) and str(saved).strip() not in ("", "nan"):
        return "Save"
    return "Miss"


def _make_time(minute, seconds):
    try:
        return datetime.time(int(minute), int(seconds))
    except Exception:
        return None
