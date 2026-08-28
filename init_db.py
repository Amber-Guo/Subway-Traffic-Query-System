"""
Initialize the PostgreSQL schema for the Subway Traffic Query System.

Creates the ``subway_positions`` table (if it does not exist) together with
the supporting indexes. Safe to run repeatedly.

Usage:
    python init_db.py

Requires a reachable PostgreSQL instance and the connection settings in .env.
"""
import os
import sys

from dotenv import load_dotenv

load_dotenv()

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from database import database_client  # noqa: E402


def main() -> None:
    database_client.init_schema()
    print("Database schema initialized successfully!")


if __name__ == "__main__":
    main()
