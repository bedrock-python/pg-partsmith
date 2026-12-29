"""The driver the integration suites connect with."""

from __future__ import annotations

import os

from sqlalchemy.engine import make_url


def async_driver_url(url: str) -> str:
    """``url`` for the async suite: asyncpg, or the driver ``PG_PARTSMITH_TEST_DRIVER`` names."""
    return _with_driver(url, default="asyncpg")


def sync_driver_url(url: str) -> str:
    """``url`` for the sync suite: psycopg2, or the driver ``PG_PARTSMITH_TEST_DRIVER`` names."""
    return _with_driver(url, default="psycopg2")


def _with_driver(url: str, default: str) -> str:
    driver = os.environ.get("PG_PARTSMITH_TEST_DRIVER") or default
    return make_url(url).set(drivername=f"postgresql+{driver}").render_as_string(hide_password=False)
