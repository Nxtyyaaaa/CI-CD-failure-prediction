import pandas as pd
from sqlalchemy import create_engine

# Read engineered dataset
df = pd.read_csv("output/features.csv")

print(f"Loaded {len(df)} records")

# PostgreSQL connection
engine = create_engine(
    "postgresql://user:password@localhost:5433/cicd"
)

# Write table
df.to_sql(
    "features",
    engine,
    if_exists="replace",
    index=False
)

print("\nSuccessfully loaded data into PostgreSQL.")