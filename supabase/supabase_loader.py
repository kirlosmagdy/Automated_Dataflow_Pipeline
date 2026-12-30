"""
supabase_loader.py
──────────────────
Upserts the transformed CSVs into four Supabase tables (dim_hotels,
dim_room_hotel, dim_restaurants, dim_places).

Credentials are read from environment variables (never hard-code them):

    SUPABASE_URL   project URL, e.g. https://<project-ref>.supabase.co
    SUPABASE_KEY   secret / service-role key (starts with sb_secret_)

Optional:
    DATA_DIR       folder holding the transformed CSVs
                   (default: /opt/airflow/database/Data_files)

For local runs copy .env.example to .env and fill in the values;
docker compose passes them into the Airflow containers.
"""

import json
import os
import sys

import pandas as pd
from supabase import create_client

# ── Config ───────────────────────────────────────────────────────────────
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")

if not SUPABASE_URL or not SUPABASE_KEY:
    sys.exit(
        "Missing SUPABASE_URL / SUPABASE_KEY environment variables. "
        "Add them to .env (see .env.example) or export them in your shell."
    )

DATA_DIR = os.environ.get("DATA_DIR", "/opt/airflow/database/Data_files")

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# ── Files → Tables mapping ───────────────────────────────────────────────
files_and_tables = [
    (os.path.join(DATA_DIR, "hotels.csv"),      "dim_hotels"),
    (os.path.join(DATA_DIR, "room_hotels.csv"), "dim_room_hotel"),
    (os.path.join(DATA_DIR, "restaurants.csv"), "dim_restaurants"),
    (os.path.join(DATA_DIR, "places.csv"),      "dim_places"),
]

# ── Load each file ───────────────────────────────────────────────────────
for file_path, table_name in files_and_tables:
    print(f"Loading {table_name}...")

    df = pd.read_csv(file_path)
    # to_json converts NaN to null so the payload is valid JSON for PostgREST
    data = json.loads(df.to_json(orient="records"))

    # upsert: inserts new rows, replaces existing ones (matched by primary key)
    supabase.table(table_name).upsert(data).execute()
    print(f"  ✅ {table_name} — {len(df)} rows loaded")

print("\n🎉 All 4 tables loaded successfully!")
