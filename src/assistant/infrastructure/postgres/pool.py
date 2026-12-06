from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from pgvector.psycopg import register_vector_async
from psycopg import AsyncConnection
from psycopg.rows import DictRow, dict_row
from psycopg_pool import AsyncConnectionPool


async def _configure(conn: AsyncConnection[DictRow]) -> None:
    await conn.execute("SET statement_timeout = '5s'")
    await conn.execute("SET lock_timeout = '3s'")

    await register_vector_async(conn)


class PostgresPool:
    def __init__(self, database_url: str) -> None:
        self._pool = AsyncConnectionPool[AsyncConnection[DictRow]](
            database_url,
            kwargs={"autocommit": True, "connect_timeout": 5, "row_factory": dict_row},
            configure=_configure,
            min_size=1,
            max_size=4,
            timeout=5,
            open=False,
        )

    async def open(self) -> None:
        await self._pool.open(wait=True, timeout=5)

    async def close(self) -> None:
        await self._pool.close(timeout=5)

    @asynccontextmanager
    async def connection(self) -> AsyncGenerator[AsyncConnection[DictRow]]:
        async with self._pool.connection() as conn:
            yield conn
