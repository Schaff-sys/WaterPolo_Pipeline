from sqlalchemy import create_engine, text
import pandas as pd
from pathlib import Path
from dotenv import load_dotenv
import os 

env_path = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)


# DB connection
db_user = os.getenv("db_user")
db_password = os.getenv("db_password")
db_host = os.getenv("db_host")
db_port = os.getenv("db_port")
db_name = os.getenv("db_name")

if not all([db_user, db_password, db_host, db_port, db_name]):
        raise ValueError("Variables de entorno incompletas.")



engine = create_engine(f"postgresql+psycopg2://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}")



competition_ids = [2343,2226,2179,2116,2210,2113,18,2201,2124,2280,2318,2248,1038,2313,2217]  # Replace with actual competition IDs


# SQL template with a bind parameter
def build_query(comp_id):
    return f"""
-- Drop the final merged table if it exists
DROP TABLE IF EXISTS events_dates_merged_{comp_id};

-- Create temporary tables (CTEs)
WITH
  unique_players AS (
    SELECT DISTINCT ON (player_id) *
    FROM public.dates{comp_id}
    ORDER BY player_id
  ),
  unique_matches AS (
    SELECT DISTINCT ON (match_id) *
    FROM public.dates{comp_id}
    ORDER BY match_id  
  )


-- Create the merged table
SELECT 
	e.*,

	CASE
	  WHEN e."exclusion_fouledPlayer_teamId" IS NOT NULL THEN e."exclusion_fouledPlayer_teamId"
	  WHEN e."exclusion_excludedPlayer_teamId" = match_id."match_homeTeamId" THEN match_id."match_awayTeamId"
	  WHEN e."exclusion_excludedPlayer_teamId" = match_id."match_awayTeamId" THEN match_id."match_homeTeamId"
	  ELSE COALESCE(
	    e."swimoff_winnerSwimmer_teamId", 
	    e."shot_teamId", 
	    e."turnover_teamId",
        e."timeout_teamId"
	  )
	END AS team_id,


	CONCAT(swimoff_home.player_name, ' ', swimoff_home.player_surname) AS swimoff_home,
	CONCAT(swimoff_away.player_name, ' ', swimoff_away.player_surname) AS swimoff_away,
	CONCAT(swimoff_winner.player_name, ' ', swimoff_winner.player_surname) AS swimoff_winner,
	CONCAT(shot_taken.player_name, ' ', shot_taken.player_surname) AS shot_taken_by,
	CONCAT(shot_assist.player_name, ' ', shot_assist.player_surname) AS shot_assist_by,
	CONCAT(shot_save.player_name, ' ', shot_save.player_surname) AS shot_saved_by,
	CONCAT(turnover_lost.player_name, ' ', turnover_lost.player_surname) AS turnover_lost_by,
	CONCAT(turnover_won.player_name, ' ', turnover_won.player_surname) AS turnover_won_by,
	CONCAT(excluded.player_name, ' ', excluded.player_surname) AS exclusion_foul_by,
	CONCAT(fouled.player_name, ' ', fouled.player_surname) AS exclusion_drawn_by,
	CONCAT(blocker.player_name, ' ', blocker.player_surname) AS shot_blocked_by,
	match_id."match_homeTeamId" AS home_team_id,
	match_id."match_awayTeamId" AS away_team_id
INTO events_dates_merged_{comp_id}
FROM public.events{comp_id} e
LEFT JOIN unique_players swimoff_home ON e."swimoff_homeTeamSwimmer_playerId" = swimoff_home.player_id
LEFT JOIN unique_players swimoff_away ON e."swimoff_awayTeamSwimmer_playerId" = swimoff_away.player_id
LEFT JOIN unique_players swimoff_winner ON e."swimoff_winnerSwimmer_playerId" = swimoff_winner.player_id
LEFT JOIN unique_players shot_taken ON e."shot_takenBy_playerId" = shot_taken.player_id
LEFT JOIN unique_players shot_assist ON e."shot_assistedBy_playerId" = shot_assist.player_id
LEFT JOIN unique_players shot_save ON e."shot_savedBy_playerId" = shot_save.player_id
LEFT JOIN unique_players turnover_lost ON e."turnover_lostPossesionPlayer_playerId" = turnover_lost.player_id
LEFT JOIN unique_players turnover_won ON e."turnover_wonPossesionPlayer_playerId" = turnover_won.player_id
LEFT JOIN unique_players excluded ON e."exclusion_excludedPlayer_playerId" = excluded.player_id
LEFT JOIN unique_players fouled ON e."exclusion_fouledPlayer_playerId" = fouled.player_id
LEFT JOIN unique_players blocker ON e."shot_blockedBy_playerId" = blocker.player_id
LEFT JOIN unique_matches match_id ON e."matchId" = match_id.match_id;

-- Add the column after table creation
ALTER TABLE events_dates_merged_{comp_id}
ADD COLUMN game_time_seconds INT;

-- Update it
UPDATE events_dates_merged_{comp_id}
SET game_time_seconds =
    CASE period
        WHEN 'First_Period' THEN 1 * 8 * 3 * 60
        WHEN 'Second_Period' THEN 1 * 8 * 2 * 60
        WHEN 'Third_Period' THEN 1 * 8 * 1 * 60
        WHEN 'Fourth_Period' THEN 0
        ELSE 0
    END
    + (minute * 60)
    + seconds;

-- Final ordering into another table
DROP TABLE IF EXISTS events_dates_merged_ordered_{comp_id};

CREATE TABLE events_dates_merged_ordered_{comp_id} AS
SELECT * 
FROM events_dates_merged_{comp_id}
ORDER BY "matchId" ASC,
	CASE period
		WHEN 'First_Period' THEN 1
		WHEN 'Second_Period' THEN 2
		WHEN 'Third_Period' THEN 3
		WHEN 'Fourth_Period' THEN 4
		ELSE 999
	END,
	minute DESC,
	seconds DESC;

--Add team names to database

DROP TABLE IF EXISTS events_dates_merged_ordered_withnames_{comp_id};
CREATE TABLE events_dates_merged_ordered_withnames_{comp_id} AS

WITH
 unique_teams AS (
    SELECT DISTINCT ON (team_id) *
    FROM public.dates{comp_id}
    ORDER BY team_id 
  )

 SELECT 
 	e.*,
	team_id."team_name" AS team_name

FROM public.events_dates_merged_ordered_{comp_id} e
LEFT JOIN unique_teams team_id ON e."team_id" = team_id.team_id;
    """

# Loop through competitions
for comp_id in competition_ids:
    sql = build_query(comp_id)
    with engine.begin() as conn:
        conn.execute(text(sql), {"competition_id": comp_id})



