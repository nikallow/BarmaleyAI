import asyncio
from datetime import timedelta

import pytest

from assistant.channels.telegram.models import TelegramOwner
from assistant.domain.errors import ConflictError
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore

_BOT = 123
_OWNER = TelegramOwner("telegram-owner", 42, 42)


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
