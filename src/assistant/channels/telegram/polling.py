import asyncio
import logging
from asyncio import sleep, timeout
from datetime import datetime, timedelta
from time import monotonic
from uuid import UUID

from opentelemetry.trace import Tracer

from assistant.application.ports import TelegramUpdates
from assistant.channels.telegram.models import (
    IgnoredUpdate,
    TelegramCallback,
    TelegramMessage,
    TelegramOwner,
    TelegramUpdate,
)
from assistant.channels.telegram.ports import (
    ReplyTransport,
    TelegramPollingStoppedError,
    TelegramResponseTooLargeError,
    TelegramUnavailableError,
    UpdateHandler,
    UpdateSource,
)
from assistant.domain.errors import AssistantError, ConflictError, PersistenceError, ProtocolError
from assistant.domain.identity import RequestKey
from assistant.domain.time import Deadline
from assistant.tracing import get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_log = logging.getLogger(__name__)
_TRUSTED_TELEGRAM_ERROR_CODES = frozenset(
    {
        "delivery_unknown",
        "recipient_changed",
        "store_unavailable",
        "telegram_invalid_callback_data",
        "telegram_invalid_message_length",
        "telegram_network_error",
        "telegram_polling_conflict",
        "telegram_rate_limit",
        "telegram_rejected",
        "telegram_server_error",
        "telegram_timeout",
        "telegram_unauthorized",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.channels.telegram.polling")


_OFFSET_MAX_AGE = timedelta(days=5)
_POLL_TIMEOUT = 25
_HTTP_BUDGET = 35
_BATCH_LIMIT = 20
_BATCH_BUDGET = 300
_REPLY_BUDGET = 5
_BOT_API_REJECTIONS = {"telegram_unauthorized", "telegram_polling_conflict", "telegram_rejected"}


def _is_api_rejection(error: AssistantError) -> bool:
    return isinstance(error, (ProtocolError, TelegramUnavailableError)) or error.failure.code in _BOT_API_REJECTIONS


def _polling_refusal(error: AssistantError) -> TelegramPollingStoppedError:
    return TelegramPollingStoppedError(error.failure.code, "Telegram rejected inbound polling")


async def _backoff(error: TelegramUnavailableError | PersistenceError, delay: int) -> int:
    event = "telegram_checkpoint_retry" if isinstance(error, PersistenceError) else "telegram_polling_retry"
    _log.warning(event, extra={"error_code": error.failure.code})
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
        replies: ReplyTransport,
    ) -> None:
        self._source = source
        self._updates = updates
        self._handler = handler
        self._owner = owner
        self._replies = replies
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
            except AssistantError as error:
                if not _is_api_rejection(error):
                    raise

                raise _polling_refusal(error) from None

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
            except TelegramResponseTooLargeError as error:
                if limit == 1:
                    raise _polling_refusal(error) from None

                limit = max(1, limit // 2)
                _log.warning(
                    "telegram_polling_batch_reduced",
                    extra={"error_code": "telegram_response_too_large", "batch_limit": limit},
                )
                continue
            except AssistantError as error:
                if not _is_api_rejection(error):
                    raise

                raise _polling_refusal(error) from None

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
        budget = timeout(deadline.remaining())
        try:
            async with budget:
                error = await self._process_updates(bot_id, generation, observed_at, batch, deadline=deadline)
        except TimeoutError:
            if not budget.expired():
                raise

            error = None

        if budget.expired() or deadline.remaining() <= 0:
            _log.info("telegram_batch_budget_exhausted")

        return error

    async def _process_updates(
        self,
        bot_id: int,
        generation: UUID,
        observed_at: datetime,
        batch: tuple[TelegramUpdate, ...],
        *,
        deadline: Deadline,
    ) -> PersistenceError | None:
        for update in batch:
            if deadline.remaining() <= 0:
                break

            authorized = (
                not isinstance(update, IgnoredUpdate)
                and update.user_id == self._owner.user_id
                and update.chat_id == self._owner.chat_id
                and update.chat_type == "private"
            )
            if isinstance(update, IgnoredUpdate) or not authorized:
                if deadline.remaining() <= 0:
                    break
                try:
                    await self._updates.advance(bot_id, generation, update.update_id, observed_at=observed_at)
                except PersistenceError as error:
                    return error
                continue

            error = await self._handle_authorized_update(
                bot_id,
                generation,
                observed_at,
                update,
                deadline=deadline,
            )
            if error is not None:
                return error

        return None

    async def _handle_authorized_update(
        self,
        bot_id: int,
        generation: UUID,
        observed_at: datetime,
        update: TelegramMessage | TelegramCallback,
        *,
        deadline: Deadline,
    ) -> PersistenceError | None:
        update_kind = "callback" if isinstance(update, TelegramCallback) else "message"
        with safe_span(
            _tracer(),
            "telegram.handle",
            attributes={"assistant.telegram.update_kind": update_kind},
        ) as span:
            try:
                request = RequestKey(self._owner.owner_id, "telegram", f"{bot_id}:{generation}:{update.update_id}")
                reply = await self._handler.handle(request, update, bot_id=bot_id)
            except AssistantError as exc:
                code = sanitize_code(exc.failure.code, _TRUSTED_TELEGRAM_ERROR_CODES, fallback="telegram_error")
                mark_span_error(span, error_code=code)
                raise
            except asyncio.CancelledError:
                mark_span_error(span, error_code="cancelled")
                raise

            if deadline.remaining() <= 0:
                return None

            try:
                await self._updates.advance(bot_id, generation, update.update_id, observed_at=observed_at)
            except PersistenceError as error:
                mark_span_error(span, error_code="store_unavailable")
                return error

            if isinstance(update, TelegramCallback):
                await self._answer_callback(update.callback_id)

            set_span_attributes(span, {"assistant.telegram.has_reply": reply is not None})
            if reply is not None:
                result = await self._replies.send_reply(reply, deadline=Deadline.after(_REPLY_BUDGET))
                set_span_attributes(span, {"assistant.telegram.reply_status": result.status})
                if result.status != "sent":
                    safe_code = sanitize_code(
                        result.error_code, _TRUSTED_TELEGRAM_ERROR_CODES, fallback="telegram_error"
                    )
                    mark_span_error(span, error_code=safe_code)
                    _log.warning(
                        "telegram_reply_failed",
                        extra={"status": result.status, "error_code": safe_code},
                    )

        return None

    async def _answer_callback(self, callback_id: str) -> None:
        try:
            await self._replies.answer_callback_query(callback_id, deadline=Deadline.after(_REPLY_BUDGET))
        except AssistantError as error:
            if not _is_api_rejection(error):
                raise

            _log.warning("telegram_callback_answer_failed", extra={"error_code": error.failure.code})
