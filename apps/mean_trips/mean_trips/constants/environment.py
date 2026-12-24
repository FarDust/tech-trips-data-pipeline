from os import environ
from pathlib import Path

DB_CONNECTION_URL = environ.get(
    "DB_CONNECTION_URL",
    f"sqlite:///{(Path(__file__).resolve().parents[4] / 'data/processed.db').as_posix()}",
)
