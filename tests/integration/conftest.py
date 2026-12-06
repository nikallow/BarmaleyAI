import os
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo


@pytest.fixture
def sandbox_image() -> str:
    return os.environ.get("TEST_SANDBOX_IMAGE", "barmaley-sandbox:latest")


@pytest.fixture
def telegram_dsn() -> Iterator[str]:
    dsn = os.environ.get("TEST_DATABASE_URL")
    assert dsn is not None, "Set TEST_DATABASE_URL to a disposable PostgreSQL 18 database"
    assert dsn, "TEST_DATABASE_URL must be nonempty"

    schema = sql.Identifier(f"test_telegram_{uuid4().hex}")
    path = Path(__file__).resolve().parents[2] / "migrations" / "20261206120000_baseline.sql"
    ddl = path.read_text().split("-- migrate:down", 1)[0]

    with psycopg.connect(dsn, autocommit=True) as conn:
        name = conn.execute("SELECT current_database()").fetchone()
        assert name is not None
        assert name[0].startswith("test_")

        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            conn.execute(sql.SQL("SET search_path TO {}, public").format(schema))
            conn.execute(ddl.encode())

            yield make_conninfo(dsn, options=f"-csearch_path={schema.as_string(conn)},public")
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
