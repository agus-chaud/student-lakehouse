"""Settings and PostgreSQL connection shared by the producer and the consumer.

Credentials come from config/postgres.env (never printed). Scripts run from the
Codespace terminal, so both services are reached at localhost.
"""
import os
import sys
from pathlib import Path

import psycopg2
from dotenv import dotenv_values

REPO_ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = os.getenv("KAFKA_TOPIC", "taxi-trips")


def connect():
    env = dotenv_values(REPO_ROOT / "config" / "postgres.env")
    missing = [k for k in ("POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD") if not env.get(k)]
    if missing:
        sys.exit(f"ERROR: faltan variables en config/postgres.env: {', '.join(missing)}")
    return psycopg2.connect(host="localhost", port=5432, dbname=env["POSTGRES_DB"],
                            user=env["POSTGRES_USER"], password=env["POSTGRES_PASSWORD"])
