import json 
import pandas as pd 
import logging 
import os
import dotenv 
from dotenv import load_dotenv
from pathlib import Path
from data_scraper import scrape_competition, main_scraper


#Logging setup

env_path = Path(__file__).resolve().parent / ".env"
load_dotenv(dotenv_path=env_path, override=True)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s' 
)

#Convert JSON into Dataframe 
def flatten_events(events_json, logger): 
    flat_list = [item for sublist in events_json for item in sublist] #Flatten nested dictionaries in the JSON
    df = pd.json_normalize(flat_list, max_level=2) #Convert from JSON into Dataframe
    logger.info(f"Flattened events data with {len(df)} records")
    return df

#Convert JSON into Dataframe
def flatten_dates(dates_json,logger):
    try:
        df = pd.json_normalize(dates_json, record_path='players') #Convert from JSON into Dataframe
        logger.info(f"Flattened events data with {len(df)} records")
        return df
    except KeyError:
        logger.error("Key 'players' not found in dates JSON")
        raise

#Filter dataframs for specific data 
def filter(df, columns, logger):
    missing_cols = [col for col in columns if col not in df.columns] #Identify if columns are missing 
    if missing_cols:
        logger.warning(f"Missing columns in DataFrame: {missing_cols}")
    filtered_df = df[[col for col in columns if col in df.columns]] #Loop to avoid key errors
    filtered_df.columns = [col.replace('.','_') for col in filtered_df.columns]
    logger.info("Filtered dataframe for necessary columns")
    return filtered_df

#Run main function - convert JSON to filtered dataframes
def main_clean(result, logger):
            cleaned_results = []
            
            for value in result:
                events_df = value.get('events')
                dates_df = value.get('dates')
                competition_id = value.get('competition_id')
            #Columns to filter event data
                events_columns = [
                    # Basic event info
                    'period', 'minute', 'seconds', 'matchId', 'type',

                    # Match metadata (present on every event's match object)
                    'match.competitionId', 'match.competitionDisplayName',
                    'match.homeTeamId', 'match.awayTeamId',
                    'match.homeTeamDisplayName', 'match.awayTeamDisplayName',
                    'match.startDate', 'match.endDate',
                    'match.round', 'match.number',
                    'match.competitionStage',
                    'match.venue', 'match.country', 'match.city',
                    'match.homeTeamGoalsTotal', 'match.awayTeamGoalsTotal',
                    'match.status',

                    # Swimoff
                    'swimoff.homeTeamSwimmer.playerId',
                    'swimoff.homeTeamSwimmer.teamId',
                    'swimoff.awayTeamSwimmer.teamId',
                    'swimoff.awayTeamSwimmer.playerId',
                    'swimoff.winnerSwimmer.teamId',
                    'swimoff.winnerSwimmer.playerId',

                    # Shot
                    'shot.teamId',
                    'shot.type',
                    'shot.takenBy.playerId',
                    'shot.takenBy.teamId',
                    'shot.takenBy.capNumber',
                    'shot.takenBy.number',
                    'shot.assistedBy.playerId',
                    'shot.assistedBy.capNumber',
                    'shot.isGoal',
                    'shot.isFastBreak',
                    'shot.isDirectFromFoul',
                    'shot.locationX',
                    'shot.locationY',
                    'shot.targetX',
                    'shot.targetY',
                    'shot.savedBy.playerId',
                    'shot.savedBy.teamId',
                    'shot.savedBy.capNumber',
                    'shot.blockedBy.playerId',
                    'shot.blockedBy.teamId',
                    'shot.blockedBy.capNumber',
                    'shot.blockedBy.positionId',

                    # Turnover
                    'turnover.teamId',
                    'turnover.type',
                    'turnover.lostPossesionPlayer.playerId',
                    'turnover.lostPossesionPlayer.teamId',
                    'turnover.lostPossesionPlayer.capNumber',
                    'turnover.wonPossesionPlayer.playerId',
                    'turnover.wonPossesionPlayer.teamId',
                    'turnover.wonPossesionPlayer.capNumber',

                    # Exclusion
                    'exclusion.teamId',
                    'exclusion.type',
                    'exclusion.excludedPlayer.playerId',
                    'exclusion.excludedPlayer.teamId',
                    'exclusion.excludedPlayer.capNumber',
                    'exclusion.fouledPlayer.playerId',
                    'exclusion.fouledPlayer.teamId',
                    'exclusion.fouledPlayer.capNumber',
                    'exclusion.isPenaltyExclusion',
                    'exclusion.isDoubleExclusion',
                    'exclusion.locationX',
                    'exclusion.locationY',

                    # Timeout
                    'timeout.teamId',

                    # Card
                    'card.teamId',
                    'card.type',

                    # Challenge
                    'challenge.teamId',
                    'challenge.isSuccessful',
                ]

                #Columns to filter dates data
                dates_columns = [
                    'id', 'capNumber',
                    'player.name', 'player.id', 'player.surname',
                    'player.height', 'player.weight',
                    'player.primaryPosition', 'player.primaryPositionId',
                    'player.dominantHand',
                    'player.countryOfBirth',
                    'positionId', 'position',
                    'team.id', 'team.name',
                    'match.id', 'match.homeTeamId', 'match.awayTeamId',
                    'match.homeTeamDisplayName', 'match.awayTeamDisplayName',
                    'match.startDate', 'match.endDate',
                    'match.round', 'match.number',
                    'match.competitionStage',
                    'match.venue', 'match.country', 'match.city',
                    'match.competitionId', 'match.competitionDisplayName',
                    'match.homeTeamGoalsTotal', 'match.awayTeamGoalsTotal',
                    'match.status',
                ]

                filtered_events = filter(flatten_events(events_df, logger), events_columns, logger)
                filtered_dates = filter(flatten_dates(dates_df, logger), dates_columns, logger)

                cleaned_results.append({
                            'events': filtered_events,
                            'dates': filtered_dates,
                            'competition_id': competition_id
                })

            return cleaned_results
if __name__ == "__main__":
    main_clean()