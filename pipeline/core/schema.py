"""Canonical column vocabularies for the pipeline.

These are verified against live data — see DATA_PLAN.md Task 3 and
scripts/validate_load.py, which is where they were first pinned down. Moved
here (DATA_PLAN.md Task 5, step 1) so there is one definition instead of one
per converter script and one in the validation gate.
"""

# ── Controlled vocabularies ───────────────────────────────────────────────────

KNOWN_EVENTS = frozenset({
    "6v6", "6v5", "Counter", "Penalty", "Direct_Foul",
    "Swim_Off", "Timeout", "Card", "Challenge",
})

# "Successful" is produced by Challenge rows alongside "Unsuccessful" but was
# missing from the vocabulary given in DATA_PLAN.md Task 3 — added here after
# verifying it against the live data (107 rows).
#
# Also note "Block" (tracker) and "Blocked" (scraped feed) both appear —
# two sources describing the same thing, not yet unified (Task 5).
KNOWN_RESULTS = frozenset({
    "Goal", "Save", "Miss", "Blocked", "Block", "Turnover", "Exclusion",
    "Win", "Timeout", "Unsuccessful", "Post", "Successful",
})

KNOWN_TURNOVER_TYPES = frozenset({
    "Lost_Ball", "Offensive_Foul", "Clock_Expired", "Ball_Under",   # scraped feed
    "STL", "OFF", "BP", "SCV", "CP", "OOB", "2M",                    # tracker
})

# ── Period / shot-type mappings ───────────────────────────────────────────────

PERIOD_MAP = {
    "First_Period":  "1st",
    "Second_Period": "2nd",
    "Third_Period":  "3rd",
    "Fourth_Period": "4th",
}

SHOT_TYPE_MAP = {
    "Regular_Attack": "6v6",
    "Power_Play":     "6v5",
    "Penalty":        "Penalty",
}
