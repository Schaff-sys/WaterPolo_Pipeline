-- Drop the final merged table if it exists
DROP TABLE IF EXISTS events_dates_merged2343;

-- Create temporary tables (CTEs)
WITH
  unique_players AS (
    SELECT DISTINCT ON (player_id) *
    FROM public.dates2343
    ORDER BY player_id
  ),
  unique_matches AS (
    SELECT DISTINCT ON (match_id) *
    FROM public.dates2343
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
INTO events_dates_merged2343
FROM public.events2343 e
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
ALTER TABLE events_dates_merged2343
ADD COLUMN game_time_seconds INT;

-- Update it
UPDATE events_dates_merged2343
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
DROP TABLE IF EXISTS events_dates_merged_ordered2343;

CREATE TABLE events_dates_merged_ordered2343 AS
SELECT * 
FROM events_dates_merged2343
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