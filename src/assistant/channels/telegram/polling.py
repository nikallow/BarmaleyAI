import asyncio
import logging
from asyncio import sleep
from datetime import datetime, timedelta
from time import monotonic
from uuid import UUID

from assistant.application.ports import TelegramUpdates
from assistant.channels.telegram.models import IgnoredUpdate, TelegramOwner, TelegramUpdate
from assistant.channels.telegram.ports import (
    TelegramResponseTooLargeError,
    TelegramUnavailableError,
    UpdateHandler,
    UpdateSource,
)
from assistant.domain.errors import ConflictError, PersistenceError
from assistant.domain.identity import RequestKey
from assistant.domain.time import Deadline

_log = logging.getLogger(__name__)
_OFFSET_MAX_AGE = timedelta(days=5)
_POLL_TIMEOUT = 25
_HTTP_BUDGET = 35
_BATCH_LIMIT = 20
_BATCH_BUDGET = 300


async def _backoff(error: TelegramUnavailableError | PersistenceError, delay: int) -> int:
    event = "telegram_checkpoint_retry" if isinstance(error, PersistenceError) else "telegram_polling_retry"
    _log.warning(event, extra={"reason": error.failure.code})
    retry_after = error.retry_after if isinstance(error, TelegramUnavailableError) else None
    await sleep(max(delay, retry_after or 0))

    return min(delay * 2, 30)


class TelegramPoller:
    def __init__(
        self,
        source: UpdateSource,
        updates: TelegramUpdates,
        handler: UpdateHandler,
        *,
        owner: TelegramOwner,
    ) -> None:
        self._source = source
        self._updates = updates
        self._handler = handler
        self._owner = owner
        self._running = False

    async def run(self) -> None:
        if self._running:
            msg = "telegram_poller_running"
            raise ConflictError(msg, "Telegram poller is already running")

        self._running = True
        try:
            bot_id = await self._identify()
            await self._poll(bot_id)
        finally:
            self._running = False

    async def _identify(self) -> int:
        delay = 1
        while True:
            try:
                return await self._source.get_me(deadline=Deadline.after(_HTTP_BUDGET))
            except TelegramUnavailableError as error:
                delay = await _backoff(error, delay)

    async def _poll(self, bot_id: int) -> None:
        network_delay = store_delay = 1
        limit = _BATCH_LIMIT

        while True:
            try:
                generation, offset, observed_at, deadline = await self._poll_position(bot_id)
            except PersistenceError as error:
                store_delay = await _backoff(error, store_delay)
                continue

            try:
                batch = await self._source.get_updates(
                    offset=offset, poll_timeout=_POLL_TIMEOUT, limit=limit, deadline=deadline
                )
            except TelegramUnavailableError as error:
                network_delay = await _backoff(error, network_delay)
                continue
            except TelegramResponseTooLargeError:
                if limit == 1:
                    raise

                limit = max(1, limit // 2)
                _log.warning("telegram_polling_batch_reduced", extra={"reason": f"limit={limit}"})
                continue

            network_delay = 1
            error = await self._process_batch(bot_id, generation, observed_at, batch)
            if error is None:
                store_delay = 1
            else:
                # The commit might have succeeded. Discard the batch and reread the durable position.
                store_delay = await _backoff(error, store_delay)

    async def _poll_position(self, bot_id: int) -> tuple[UUID, int | None, datetime, Deadline]:
        read_started_at = monotonic()
        generation, offset, last_update_at, observed_at = await self._updates.checkpoint(bot_id)
        deadline = Deadline.after(_HTTP_BUDGET)

        if offset is not None and last_update_at is not None:
            expires_in = (_OFFSET_MAX_AGE - (observed_at - last_update_at)).total_seconds()
            expiry = Deadline(read_started_at + expires_in)
            if expiry.remaining() <= 0:
                generation = await self._updates.reset_offset(bot_id, generation)
                offset = None
                deadline = Deadline.after(_HTTP_BUDGET)
            else:
                deadline = Deadline(min(deadline.at, expiry.at))

        return generation, offset, observed_at, deadline

    async def _process_batch(
        self, bot_id: int, generation: UUID, observed_at: datetime, batch: tuple[TelegramUpdate, ...]
    ) -> PersistenceError | None:
        deadline = Deadline.after(_BATCH_BUDGET)
        async with asyncio.timeout(deadline.remaining()):
            for update in batch:
                deadline.require()
                if (
                    not isinstance(update, IgnoredUpdate)
                    and update.user_id == self._owner.user_id
                    and update.chat_id == self._owner.chat_id
                    and update.chat_type == "private"
                ):
                    request = RequestKey(self._owner.owner_id, "telegram", f"{bot_id}:{generation}:{update.update_id}")
                    await self._handler.handle(request, update)

                deadline.require()
                try:
                    await self._updates.advance(bot_id, generation, update.update_id, observed_at=observed_at)
                except PersistenceError as error:
                    return error

        return None
