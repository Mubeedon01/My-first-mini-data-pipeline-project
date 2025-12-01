# etl.py
import os
import sys
import logging
from dotenv import load_dotenv
import mysql.connector
import pandas as pd

# -------------------------
# Setup logging
# -------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)]
)
logger = logging.getLogger(__name__)

# -------------------------
# Load config from .env
# -------------------------
load_dotenv()

DB_HOST = os.getenv("DB_HOST", "localhost")
DB_USER = os.getenv("DB_USER", "root")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_NAME = os.getenv("DB_NAME", "etl_databases")
DB_PORT = int(os.getenv("DB_PORT", 3306))
CSV_PATH = os.getenv(
    "CSV_PATH", "C:/Users/User/Documents/etl_project/data/etl_job_runs.csv")
TABLE_NAME = os.getenv("TABLE_NAME", "etl_job_runs")

# -------------------------
# Utility: connect (optionally without DB)
# -------------------------


def get_connection(use_db=True):
    kwargs = dict(
        host=DB_HOST,
        user=DB_USER,
        password=DB_PASSWORD,
        port=DB_PORT,
    )
    if use_db:
        kwargs["database"] = DB_NAME
    return mysql.connector.connect(**kwargs)


# -------------------------
# Step 0: ensure CSV exists
# -------------------------
if not os.path.exists(CSV_PATH):
    logger.error("CSV not found at path: %s", os.path.abspath(CSV_PATH))
    logger.error("Current working directory: %s", os.getcwd())
    raise SystemExit(1)

# -------------------------
# Step 1: ensure database exists
# -------------------------
try:
    conn = get_connection(use_db=False)
    cursor = conn.cursor()
    cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{DB_NAME}`")
    logger.info("Ensured database exists: %s", DB_NAME)
finally:
    cursor.close()
    conn.close()

# -------------------------
# Step 2: load CSV into pandas
# -------------------------
logger.info("Loading CSV: %s", CSV_PATH)
df = pd.read_csv(CSV_PATH)

# -------------------------
# Step 3: cleaning
# -------------------------
# Standardize columns
df.columns = [col.strip().lower() for col in df.columns]

# Required columns check
required_cols = {"job_id", "job_name", "source_system", "target_system",
                 "status", "start_time", "end_time", "records_processed"}
missing = required_cols - set(df.columns)
if missing:
    logger.error("CSV missing required columns: %s", missing)
    raise SystemExit(1)

# Drop rows missing critical values
df.dropna(subset=["job_id", "job_name", "status", "start_time"], inplace=True)

# Convert types
df["job_id"] = df["job_id"].astype(int)
df["records_processed"] = df["records_processed"].fillna(0).astype(int)

# Parse datetimes
df["start_time"] = pd.to_datetime(df["start_time"], errors="coerce")
df["end_time"] = pd.to_datetime(df["end_time"], errors="coerce")

# -------------------------
# Step 4: transforms
# -------------------------
# Duration (minutes)
df["duration_minutes"] = (
    df["end_time"] - df["start_time"]).dt.total_seconds() / 60
df["duration_minutes"] = df["duration_minutes"].fillna(0).astype(float)

# High load flag example
df["high_load_job"] = df["records_processed"] > 2000

# Ensure column order matches DB
final_cols = [
    "job_id",
    "job_name",
    "source_system",
    "target_system",
    "status",
    "start_time",
    "end_time",
    "records_processed",
    "duration_minutes",
    "high_load_job"
]
df = df[final_cols]

logger.info("Dataframe shape after cleaning/transforms: %s", df.shape)

# -------------------------
# Step 5: create table if not exists
# -------------------------
create_table_query = f"""
CREATE TABLE IF NOT EXISTS `{TABLE_NAME}` (
    job_id INT PRIMARY KEY,
    job_name VARCHAR(255),
    source_system VARCHAR(100),
    target_system VARCHAR(100),
    status VARCHAR(50),
    start_time DATETIME,
    end_time DATETIME,
    records_processed INT,
    duration_minutes FLOAT,
    high_load_job BOOLEAN
) ENGINE=InnoDB;
"""

conn = get_connection(use_db=False)
try:
    cursor = conn.cursor()
    # Make sure we use the DB
    cursor.execute(f"USE `{DB_NAME}`")
    cursor.execute(create_table_query)
    conn.commit()
    logger.info("Ensure table exists: %s.%s", DB_NAME, TABLE_NAME)
finally:
    cursor.close()
    conn.close()

# -------------------------
# Step 6: insert data (bulk)
# -------------------------
insert_query = f"""
INSERT INTO `{TABLE_NAME}` (
    job_id, job_name, source_system, target_system, status,
    start_time, end_time, records_processed, duration_minutes, high_load_job
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON DUPLICATE KEY UPDATE
    job_name = VALUES(job_name),
    source_system = VALUES(source_system),
    target_system = VALUES(target_system),
    status = VALUES(status),
    start_time = VALUES(start_time),
    end_time = VALUES(end_time),
    records_processed = VALUES(records_processed),
    duration_minutes = VALUES(duration_minutes),
    high_load_job = VALUES(high_load_job)
"""

conn = get_connection(use_db=True)
try:
    cursor = conn.cursor()
    records = [tuple(x) for x in df.to_numpy()]
    # chunked batch inserts to avoid huge single transaction if file is large
    batch_size = 500
    for i in range(0, len(records), batch_size):
        batch = records[i:i+batch_size]
        cursor.executemany(insert_query, batch)
        conn.commit()
        logger.info("Inserted batch %d - %d", i+1, i+len(batch))
    logger.info("All rows inserted/updated successfully.")
finally:
    cursor.close()
    conn.close()
