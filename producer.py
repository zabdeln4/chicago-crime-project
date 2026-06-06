#!/usr/bin/env python3
"""
producer.py
Reads the Chicago Crimes CSV and publishes records to Kafka topic 'crime-events'
in simulated real-time (sorted by incident date, with configurable speed).

Usage (inside streaming-app container):
    python producer.py --csv /app/data/crimes.csv --speed 100 --limit 50000

Arguments:
    --csv     Path to Chicago crimes CSV file
    --speed   Acceleration factor (100 = 100x faster than real time, default=200)
    --limit   Max records to send (default=unlimited)
    --delay   Fixed delay in seconds between messages (overrides --speed if set)
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC     = "crime-events"

# Actual columns in this CSV export (strip surrounding spaces when reading)
KEEP_COLS = [
    "CASE#", "DATE  OF OCCURRENCE", "BLOCK", " IUCR",
    " PRIMARY DESCRIPTION", " SECONDARY DESCRIPTION", " LOCATION DESCRIPTION",
    "ARREST", "DOMESTIC", "BEAT", "WARD", "FBI CD",
    "X COORDINATE", "Y COORDINATE", "LATITUDE", "LONGITUDE",
]

# Map raw CSV column names → standard names used by flink_job.py
COL_RENAME = {
    "CASE#":                    "Case Number",
    "DATE  OF OCCURRENCE":      "Date",
    "BLOCK":                    "Block",
    " IUCR":                    "IUCR",
    " PRIMARY DESCRIPTION":     "Primary Type",
    " SECONDARY DESCRIPTION":   "Description",
    " LOCATION DESCRIPTION":    "Location Description",
    "ARREST":                   "Arrest",
    "DOMESTIC":                 "Domestic",
    "BEAT":                     "Beat",
    "WARD":                     "Ward",
    "FBI CD":                   "FBI Code",
    "X COORDINATE":             "X Coordinate",
    "Y COORDINATE":             "Y Coordinate",
    "LATITUDE":                 "Latitude",
    "LONGITUDE":                "Longitude",
}


def wait_for_kafka(bootstrap: str, retries: int = 15, delay: int = 4):
    from kafka import KafkaAdminClient
    print(f"Waiting for Kafka at {bootstrap}...")
    for i in range(retries):
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap)
            admin.close()
            print("  Kafka is ready.")
            return
        except NoBrokersAvailable:
            print(f"  Attempt {i+1}/{retries} — not ready yet. Waiting {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Kafka not available after retries.")


def load_data(csv_path: str, limit) -> pd.DataFrame:
    print(f"Loading CSV: {csv_path}")

    # Read all columns, strip whitespace from column names
    df = pd.read_csv(csv_path, nrows=limit, low_memory=False)
    df.columns = [c.strip() for c in df.columns]

    # Also strip leading/trailing spaces from KEEP_COLS keys for matching
    keep_stripped = {k.strip(): k for k in KEEP_COLS}
    available = [c for c in df.columns if c in keep_stripped]
    df = df[available]

    # Rename to standard names (strip spaces from rename keys too)
    rename_map = {k.strip(): v for k, v in COL_RENAME.items()}
    df = df.rename(columns=rename_map)

    # Parse date — try common Chicago portal formats
    for fmt in ("%m/%d/%Y %I:%M:%S %p", "%m/%d/%Y %H:%M", "%Y-%m-%dT%H:%M:%S"):
        try:
            df["Date"] = pd.to_datetime(df["Date"], format=fmt, errors="raise")
            break
        except Exception:
            continue
    else:
        df["Date"] = pd.to_datetime(df["Date"], errors="coerce")

    df = df.dropna(subset=["Date"])
    df = df.sort_values("Date").reset_index(drop=True)
    print(f"  Loaded {len(df):,} records spanning {df['Date'].min()} → {df['Date'].max()}")
    print(f"  Columns: {df.columns.tolist()}")
    return df


def serialize(row: dict) -> bytes:
    # Convert Timestamps / NaN to JSON-safe types
    clean = {}
    for k, v in row.items():
        if isinstance(v, pd.Timestamp):
            clean[k] = v.isoformat()
        elif pd.isna(v) if not isinstance(v, str) else False:
            clean[k] = None
        else:
            clean[k] = v
    return json.dumps(clean).encode("utf-8")


def run(csv_path: str, speed: float, limit, fixed_delay):
    wait_for_kafka(BOOTSTRAP)

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=serialize,
        acks="all",
        retries=5,
    )
    print(f"Producer connected. Publishing to topic '{TOPIC}'")

    df = load_data(csv_path, limit)
    total = len(df)
    prev_ts  = None
    sent     = 0
    start_wt = time.time()

    for _, row in df.iterrows():
        rec = row.to_dict()
        curr_ts = rec["Date"]  # already a Timestamp

        if fixed_delay is not None:
            time.sleep(fixed_delay)
        elif prev_ts is not None:
            data_delta = (curr_ts - prev_ts).total_seconds()
            wall_sleep = max(0, data_delta / speed)
            if wall_sleep > 0:
                time.sleep(wall_sleep)

        # Convert date to string for serialization
        rec["Date"] = curr_ts.isoformat()

        producer.send(TOPIC, value=rec)
        sent += 1
        prev_ts = curr_ts

        if sent % 1000 == 0:
            elapsed = time.time() - start_wt
            rate = sent / elapsed
            print(f"  Sent {sent:,}/{total:,} records  ({rate:.0f} rec/s)  last ts={curr_ts}")

    producer.flush()
    producer.close()
    elapsed = time.time() - start_wt
    print(f"\nProducer done. Sent {sent:,} records in {elapsed:.1f}s ({sent/elapsed:.0f} rec/s).")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Chicago Crime Kafka Producer")
    parser.add_argument("--csv",   required=True,       help="Path to crimes CSV file")
    parser.add_argument("--speed", type=float, default=200,  help="Time acceleration factor")
    parser.add_argument("--limit", type=int,   default=None, help="Max records to send")
    parser.add_argument("--delay", type=float, default=None, help="Fixed delay (sec) between messages")
    args = parser.parse_args()

    run(
        csv_path    = args.csv,
        speed       = args.speed,
        limit       = args.limit,
        fixed_delay = args.delay,
    )