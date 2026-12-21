"""Database connections and running .sql files."""

from __future__ import annotations

import os
import re
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

import pymssql

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "sql"


@dataclass(frozen=True)
class DbSettings:
    host: str
    port: int
    user: str
    password: str
    database: str

    @classmethod
    def from_env(cls, database_var: str, default_database: str) -> DbSettings:
        return cls(
            host=os.getenv("SQL_HOST", "localhost"),
            port=int(os.getenv("SQL_PORT", "1433")),
            user=os.getenv("SQL_USER", "sa"),
            password=os.environ["SQL_PASSWORD"],
            database=os.getenv(database_var, default_database),
        )

    def on(self, database: str) -> DbSettings:
        return replace(self, database=database)


def source_settings() -> DbSettings:
    return DbSettings.from_env("SOURCE_DB", "printshop")


def warehouse_settings() -> DbSettings:
    return DbSettings.from_env("WAREHOUSE_DB", "shop_dw")


@contextmanager
def connect(settings: DbSettings, autocommit: bool = False):
    conn = pymssql.connect(
        server=settings.host,
        port=settings.port,
        user=settings.user,
        password=settings.password,
        database=settings.database,
        autocommit=autocommit,
        login_timeout=15,
    )
    try:
        yield conn
    finally:
        conn.close()


_GO = re.compile(r"^\s*GO\s*$", re.IGNORECASE | re.MULTILINE)


def split_batches(script: str) -> list[str]:
    """Split a T-SQL script on GO lines, the way sqlcmd and SSMS do."""
    return [batch.strip() for batch in _GO.split(script) if batch.strip()]


def run_script(settings: DbSettings, path: Path) -> None:
    with connect(settings, autocommit=True) as conn:
        cur = conn.cursor()
        for batch in split_batches(path.read_text()):
            cur.execute(batch)


def create_database(settings: DbSettings) -> None:
    """Create settings.database if it doesn't exist (connects to master to do it)."""
    name = settings.database
    if not re.fullmatch(r"\w+", name):
        raise ValueError(f"unexpected database name: {name!r}")
    with connect(settings.on("master"), autocommit=True) as conn:
        conn.cursor().execute(f"IF DB_ID('{name}') IS NULL CREATE DATABASE [{name}]")


def drop_database(settings: DbSettings) -> None:
    name = settings.database
    if not re.fullmatch(r"\w+", name):
        raise ValueError(f"unexpected database name: {name!r}")
    with connect(settings.on("master"), autocommit=True) as conn:
        conn.cursor().execute(
            f"IF DB_ID('{name}') IS NOT NULL BEGIN "
            f"ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{name}]; END"
        )
