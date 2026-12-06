import asyncio
import os
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from assistant.application.service import ApplicationService
from assistant.channels.telegram import polling
from assistant.channels.telegram.models import TelegramCallback, TelegramMessage, TelegramOwner
from assistant.channels.telegram.polling import TelegramPoller
from assistant.domain.errors import ConflictError, PersistenceError
from assistant.domain.identity import Authorization, RequestKey
from assistant.domain.time import Deadline
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore

_BOT = 123
_OWNER = TelegramOwner("telegram-owner", 42, 42)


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


@pytest.mark.integration
def test_telegram_checkpoint_persists_monotone_offset_and_rejects_stale_generation(telegram_dsn: str) -> None:
    async def run() -> None:
        pool = PostgresPool(telegram_dsn)
        store = PostgresStore(pool, telegram_dsn, telegram_chat_id=42)
        await pool.open()
        try:
            generation, offset, last_update, observed_at = await store.checkpoint(_BOT)
            assert (offset, last_update) == (None, None)
            assert (await store.checkpoint(_BOT))[:3] == (generation, None, None)

            other, _, _, _ = await store.checkpoint(_BOT + 1)
            assert other != generation

            received_at = observed_at - timedelta(seconds=5)
            await store.advance(_BOT, generation, 4, observed_at=received_at)
            await store.advance(_BOT, generation, 10, observed_at=observed_at)
            assert (await store.checkpoint(_BOT))[:3] == (generation, 11, observed_at)

            await store.advance(_BOT, generation, 10)
            assert (await store.checkpoint(_BOT))[:3] == (generation, 11, observed_at)
            with pytest.raises(ConflictError, match="generation or offset mismatch"):
                await store.advance(_BOT, generation, 9)

            assert (await store.checkpoint(_BOT + 1))[:3] == (other, None, None)
        finally:
            await pool.close()

        reopened = PostgresPool(telegram_dsn)
        store = PostgresStore(reopened, telegram_dsn, telegram_chat_id=42)
        await reopened.open()
        try:
            assert (await store.checkpoint(_BOT))[:3] == (generation, 11, observed_at)

            new_generation = await store.reset_offset(_BOT, generation)

            assert new_generation != generation
            assert (await store.checkpoint(_BOT))[:3] == (new_generation, None, None)
            with pytest.raises(ConflictError, match="generation or offset mismatch"):
                await store.advance(_BOT, generation, 11)
            with pytest.raises(ConflictError, match="generation mismatch"):
                await store.reset_offset(_BOT, generation)

            await store.advance(_BOT, new_generation, 1)

            assert (await store.checkpoint(_BOT))[:2] == (new_generation, 2)
        finally:
            await reopened.close()

    asyncio.run(run())


class _ReplaySource:
    def __init__(self) -> None:
        self.offsets: list[int | None] = []
        self.acknowledging = asyncio.Event()

    @staticmethod
    async def get_me(*, deadline: Deadline) -> int:
        deadline.require()

        return _BOT

    async def get_updates(
        self, *, offset: int | None, poll_timeout: int, limit: int, deadline: Deadline
    ) -> tuple[TelegramMessage, ...]:
        deadline.require()
        assert (poll_timeout, limit) == (25, 20)
        self.offsets.append(offset)
        if offset is None:
            return (TelegramMessage(10, 42, 42, "private", 7, "Conversation"),)

        self.acknowledging.set()
        await asyncio.Event().wait()

        return ()


class _ConversationHandler:
    def __init__(self, service: ApplicationService) -> None:
        self.service = service
        self.keys: list[RequestKey] = []
        self.conversation_ids: list[UUID] = []

    async def handle(self, request: RequestKey, update: TelegramMessage | TelegramCallback) -> None:
        assert isinstance(update, TelegramMessage)
        conversation = await self.service.create_conversation(request, update.text)

        self.keys.append(request)
        self.conversation_ids.append(conversation.id)


@pytest.mark.integration
def test_poller_replays_committed_application_operation_after_checkpoint_failure(
    telegram_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        pool = PostgresPool(telegram_dsn)
        store = PostgresStore(pool, telegram_dsn, telegram_chat_id=42)
        service = ApplicationService(
            store, owner_id=_OWNER.owner_id, authorization=Authorization("ws", frozenset(), "1", "1")
        )
        handler = _ConversationHandler(service)
        source = _ReplaySource()
        poller = TelegramPoller(source, store, handler, owner=_OWNER)
        advance = store.advance
        fail_once = True

        async def advance_with_failure(
            bot_id: int, generation: UUID, update_id: int, *, observed_at: datetime | None = None
        ) -> None:
            nonlocal fail_once
            if fail_once:
                fail_once = False
                assert len(await service.list_conversations(_OWNER.owner_id)) == 1
                assert (await store.checkpoint(bot_id))[:3] == (generation, None, None)
                msg = "test_checkpoint_unavailable"
                raise PersistenceError(msg, "Simulated failure before checkpoint commit")

            await advance(bot_id, generation, update_id, observed_at=observed_at)

        async def instant_sleep(seconds: int) -> None:
            assert seconds == 1
            await asyncio.sleep(0)

        monkeypatch.setattr(store, "advance", advance_with_failure)
        monkeypatch.setattr(polling, "sleep", instant_sleep)
        await pool.open()
        try:
            async with asyncio.timeout(10):
                task = asyncio.create_task(poller.run())
                try:
                    await source.acknowledging.wait()
                finally:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task

            generation, offset, last_update, _ = await store.checkpoint(_BOT)
            conversations = await service.list_conversations(_OWNER.owner_id)

            key = RequestKey(_OWNER.owner_id, "telegram", f"{_BOT}:{generation}:10")
            assert handler.keys == [key, key]
            assert len(conversations) == 1
            assert handler.conversation_ids == [conversations[0].id, conversations[0].id]
            assert source.offsets == [None, None, 11]
            assert offset == 11
            assert last_update is not None
        finally:
            await pool.close()

    asyncio.run(run())
