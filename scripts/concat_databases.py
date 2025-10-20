import pandas as pd
import numpy as np
import os 
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
from pathlib import Path


# Environment Setup
# -------------------
env_path = Path(__file__).resolve().parent / ".env"

print("Loading environment variables from:", env_path)
load_dotenv(dotenv_path=env_path, override=True)

db_user = os.getenv("db_user")
db_password = os.getenv("db_password")
db_host = os.getenv("db_host")
db_port = os.getenv("db_port")

print(db_user, db_password, db_host, db_port)
db_name = os.getenv("db_name")


if not all([db_user, db_password, db_host, db_port, db_name]):
        raise ValueError("Variables de entorno incompletas.")

engine = create_engine(f"postgresql+psycopg2://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}")


# List of competition IDs
competition_ids = [
    2343, 2318, 2313, 2280, 2248, 2226, 2217, 2210,
    2201, 2179, 2124, 2116, 2113, 1038, 18
]

# Load all tables into DataFrames and store in a list
dfs = []
for comp_id in competition_ids:
    table_name = f"events_dates_merged_ordered_withnames_{comp_id}"
    df = pd.read_sql_query(f"SELECT * FROM {table_name};", con=engine)
    dfs.append(df)

# Concatenate all competition DataFrames into one
df_all = pd.concat(dfs, ignore_index=True)


        
df_all.to_sql(f'mergeddatabasesall', con=engine, if_exists='replace', index=False)
          