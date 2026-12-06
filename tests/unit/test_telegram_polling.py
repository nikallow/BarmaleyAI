import asyncio
from collections import deque
from collections.abc import Coroutine
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from assistant.channels.telegram import polling
from assistant.channels.telegram.models import (
    IgnoredUpdate,
    TelegramCallback,
    TelegramMessage,
    TelegramOwner,
    TelegramReply,
    TelegramUpdate,
)
from assistant.channels.telegram.polling import TelegramPoller
from assistant.channels.telegram.ports import (
    TelegramPollingStoppedError,
    TelegramResponseTooLargeError,
    TelegramUnavailableError,
)
from assistant.domain.delivery import SendResult
from assistant.domain.errors import AssistantError, ConflictError, PersistenceError
from assistant.domain.identity import RequestKey
from assistant.domain.time import Deadline

_BOT = 123
_OWNER = TelegramOwner("internal-owner", 42, 42)
_NOW = datetime(2026, 12, 6, tzinfo=UTC)


class _Source:
    def __init__(self) -> None:
        self.batches: deque[tuple[TelegramUpdate, ...] | AssistantError] = deque()
        self.calls: list[tuple[int | None, int]] = []
        self.waiting = asyncio.Event()
        self.identity_error: AssistantError | None = None
        self.replies: list[TelegramReply] = []
        self.answers: list[str] = []

    async def send_reply(self, reply: TelegramReply, *, deadline: Deadline) -> SendResult:
        deadline.require()
        self.replies.append(reply)

        return SendResult("sent", external_message_id=97)

    async def answer_callback_query(self, callback_id: str, *, deadline: Deadline) -> None:
        deadline.require()
        self.answers.append(callback_id)

    async def get_me(self, *, deadline: Deadline) -> int:
        deadline.require()
        if self.identity_error is not None:
            raise self.identity_error

        return _BOT

    async def get_updates(
        self, *, offset: int | None, poll_timeout: int, limit: int, deadline: Deadline
    ) -> tuple[TelegramUpdate, ...]:
        assert poll_timeout == 25
        deadline.require()
        self.calls.append((offset, limit))
        if self.batches:
            batch = self.batches.popleft()
            if isinstance(batch, AssistantError):
                raise batch
            return batch

        self.waiting.set()
        await asyncio.Event().wait()

        return ()


class _Store:
    def __init__(self, trace: list[tuple[str, int]]) -> None:
        self.trace = trace
        self.generation = uuid4()
        self.offset: int | None = None
        self.last_update_at: datetime | None = None
        self.now = _NOW
        self.advance_failure: tuple[int, bool] | None = None
        self.reads = 0
        self.resets = 0

    async def checkpoint(self, bot_id: int) -> tuple[UUID, int | None, datetime | None, datetime]:
        assert bot_id == _BOT
        self.reads += 1

        return self.generation, self.offset, self.last_update_at, self.now

    async def advance(
        self, bot_id: int, generation: UUID, update_id: int, *, observed_at: datetime | None = None
    ) -> None:
        assert bot_id == _BOT
        assert generation == self.generation

        failure = self.advance_failure
        if failure is not None and update_id == failure[0]:
            self.advance_failure = None
            if failure[1]:
                self.offset = update_id + 1
                self.last_update_at = observed_at
            msg = "test_commit_response_missing"
            raise PersistenceError(msg, "Test failure while advancing checkpoint")

        self.trace.append(("advance", update_id))
        self.offset = update_id + 1
        self.last_update_at = observed_at

    async def reset_offset(self, bot_id: int, generation: UUID) -> UUID:
        assert bot_id == _BOT
        assert generation == self.generation
        self.generation = uuid4()
        self.offset = None
        self.last_update_at = None
        self.resets += 1

        return self.generation


class _Handler:
    def __init__(self, trace: list[tuple[str, int]]) -> None:
        self.trace = trace
        self.keys: list[RequestKey] = []
        self.failure: tuple[int, Exception] | None = None
        self.block = False
        self.waiting = asyncio.Event()

    async def handle(
        self, request: RequestKey, update: TelegramMessage | TelegramCallback, *, bot_id: int
    ) -> TelegramReply:
        assert bot_id == _BOT
        self.trace.append(("handle", update.update_id))
        self.keys.append(request)
        if self.block:
            self.waiting.set()
            await asyncio.Event().wait()
        if self.failure is not None and update.update_id == self.failure[0]:
            raise self.failure[1]

        return TelegramReply(str(update.update_id))


def _message(update_id: int) -> TelegramMessage:
    return TelegramMessage(update_id, 42, 42, "private", 7, "hello")


async def _cancel_at(run: Coroutine[object, object, None], waiting: asyncio.Event) -> None:
    async with asyncio.timeout(3):
        task = asyncio.create_task(run)
        try:
            await waiting.wait()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task


def test_poller_processes_a_prefix_sequentially_and_authorizes_each_event() -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        source.batches.append(
            (
                _message(10),
                IgnoredUpdate(12),
                TelegramCallback(13, 18, 42, "private", "callback", 7, "abc"),
                TelegramMessage(14, 42, 18, "private", 7, "wrong chat"),
                TelegramMessage(15, 42, 42, "group", 7, "wrong chat type"),
                TelegramCallback(17, 42, 42, "private", "callback", 7, "abc"),
            )
        )
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), source.waiting)

        assert trace == [
            ("handle", 10),
            ("advance", 10),
            ("advance", 12),
            ("advance", 13),
            ("advance", 14),
            ("advance", 15),
            ("handle", 17),
            ("advance", 17),
        ]
        assert source.calls == [(None, 20), (18, 20)]
        assert source.answers == ["callback"]
        assert source.replies == [TelegramReply("10"), TelegramReply("17")]
        assert handler.keys == [
            RequestKey(_OWNER.owner_id, "telegram", f"{_BOT}:{store.generation}:{update_id}") for update_id in (10, 17)
        ]

    asyncio.run(run())


@pytest.mark.parametrize(
    "error",
    [
        PersistenceError("test_database", "Handler database failure"),
        AssistantError("test", "Handler failure"),
        TimeoutError("Handler's own timeout"),
        RuntimeError("Handler programming error"),
    ],
)
def test_handler_failure_stops_batch_and_propagates(error: Exception) -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        handler.failure = (11, error)
        source.batches.append((_message(10), _message(11), _message(12)))
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        with pytest.raises(type(error)) as raised:
            await poller.run()

        assert raised.value is error
        assert trace == [("handle", 10), ("advance", 10), ("handle", 11)]
        assert store.offset == 11
        assert source.calls == [(None, 20)]

    asyncio.run(run())


@pytest.mark.parametrize("committed", [False, True])
def test_advance_failure_rereads_database_before_polling(monkeypatch: pytest.MonkeyPatch, *, committed: bool) -> None:
    async def instant_sleep(seconds: int) -> None:
        assert seconds == 1
        await asyncio.sleep(0)

    monkeypatch.setattr(polling, "sleep", instant_sleep)

    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        store.advance_failure = (10, committed)
        source.batches.extend([(_message(10), _message(11)), (_message(11),) if committed else (_message(10),)])
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), source.waiting)

        if committed:
            assert source.calls == [(None, 20), (11, 20), (12, 20)]
            assert trace == [("handle", 10), ("handle", 11), ("advance", 11)]
        else:
            assert source.calls == [(None, 20), (None, 20), (11, 20)]
            assert trace == [("handle", 10), ("handle", 10), ("advance", 10)]
            assert handler.keys[0] == handler.keys[1]
        assert store.reads == 3
        assert source.replies == [TelegramReply("11" if committed else "10")]

    asyncio.run(run())


@pytest.mark.parametrize("after_advance", [False, True])
def test_batch_budget_exhaustion_resumes_from_checkpoint(
    monkeypatch: pytest.MonkeyPatch, *, after_advance: bool
) -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        first_batch = (_message(10), _message(11))
        source.batches.extend([first_batch, first_batch[1:] if after_advance else first_batch])
        first_budget: asyncio.Timeout | None = None

        def capture_budget(delay: float) -> asyncio.Timeout:
            nonlocal first_budget
            budget = asyncio.timeout(delay)
            if first_budget is None:
                first_budget = budget

            return budget

        async def exhaust_first_budget() -> None:
            assert first_budget is not None
            if not first_budget.expired():
                first_budget.reschedule(asyncio.get_running_loop().time())
                await asyncio.Event().wait()

        handle, send_reply = handler.handle, source.send_reply

        async def interrupt_handler(
            request: RequestKey, update: TelegramMessage | TelegramCallback, *, bot_id: int
        ) -> TelegramReply:
            reply = await handle(request, update, bot_id=bot_id)
            await exhaust_first_budget()

            return reply

        async def interrupt_reply(reply: TelegramReply, *, deadline: Deadline) -> SendResult:
            result = await send_reply(reply, deadline=deadline)
            await exhaust_first_budget()

            return result

        monkeypatch.setattr(polling, "timeout", capture_budget)
        if after_advance:
            monkeypatch.setattr(source, "send_reply", interrupt_reply)
        else:
            monkeypatch.setattr(handler, "handle", interrupt_handler)
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), source.waiting)

        expected = [("handle", 10), ("advance", 10), ("handle", 11), ("advance", 11)]
        assert trace == (expected if after_advance else [("handle", 10), *expected])
        assert source.calls == [(None, 20), (11 if after_advance else None, 20), (12, 20)]
        assert store.reads == 3
        assert store.offset == 12
        assert source.replies == [TelegramReply("10"), TelegramReply("11")]

    asyncio.run(run())


def test_restart_reuses_saved_offset_and_empty_batches_leave_timestamp_unchanged() -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        store.offset = 21
        store.last_update_at = _NOW - timedelta(days=1)
        source.batches.append(())
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), source.waiting)

        assert source.calls == [(21, 20), (21, 20)]
        assert store.last_update_at == _NOW - timedelta(days=1)
        assert store.offset == 21
        assert not trace

    asyncio.run(run())


def test_expiry_is_checked_again_after_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        store.offset = 1001
        store.last_update_at = _NOW - timedelta(days=4)
        original_generation = store.generation
        source.batches.extend([TelegramUnavailableError("telegram_timeout", "Timeout"), (_message(7),)])
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        async def cross_expiry(seconds: int) -> None:
            assert seconds == 1
            store.now += timedelta(days=1)
            await asyncio.sleep(0)

        monkeypatch.setattr(polling, "sleep", cross_expiry)

        await _cancel_at(poller.run(), source.waiting)

        assert source.calls == [(1001, 20), (None, 20), (8, 20)]
        assert store.resets == 1
        assert store.generation != original_generation
        assert handler.keys == [RequestKey(_OWNER.owner_id, "telegram", f"{_BOT}:{store.generation}:7")]

    asyncio.run(run())


def test_stale_offset_is_reset_on_startup() -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        store.offset = 1001
        store.last_update_at = _NOW - timedelta(days=7)
        source.batches.append(())
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), source.waiting)

        assert source.calls == [(None, 20), (None, 20)]
        assert store.resets == 1

    asyncio.run(run())


def test_processing_delay_does_not_extend_offset_lifetime(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        source.batches.append((_message(10),))
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)
        handle = handler.handle

        async def handle_after_pause(
            request: RequestKey, update: TelegramMessage | TelegramCallback, *, bot_id: int
        ) -> TelegramReply:
            reply = await handle(request, update, bot_id=bot_id)
            store.now += timedelta(days=5)

            return reply

        monkeypatch.setattr(handler, "handle", handle_after_pause)

        await _cancel_at(poller.run(), source.waiting)

        assert trace == [("handle", 10), ("advance", 10)]
        assert source.calls == [(None, 20), (None, 20)]
        assert store.resets == 1

    asyncio.run(run())


def test_retry_retains_offset_and_reduces_oversized_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    delays: list[int] = []

    async def instant_sleep(seconds: int) -> None:
        delays.append(seconds)
        await asyncio.sleep(0)

    monkeypatch.setattr(polling, "sleep", instant_sleep)

    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        store.offset = 11
        store.last_update_at = _NOW
        timeout = TelegramUnavailableError("telegram_timeout", "Timeout")
        throttled = TelegramUnavailableError("telegram_rate_limit", "Rate limit", retry_after=73)
        source.batches.extend([timeout, throttled, TelegramResponseTooLargeError(), (), timeout])
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), source.waiting)

        assert source.calls == [(11, 20), (11, 20), (11, 20), (11, 10), (11, 10), (11, 10)]
        assert delays == [1, 73, 1]
        assert store.resets == 0
        assert store.offset == 11
        assert not trace

    asyncio.run(run())


def test_cancellation_of_handler_does_not_confirm_update() -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        handler.block = True
        source.batches.append((_message(10), _message(11)))
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        await _cancel_at(poller.run(), handler.waiting)

        assert trace == [("handle", 10)]
        assert store.offset is None

    asyncio.run(run())


def test_cancellation_interrupts_backoff_and_does_not_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        source.batches.append(TelegramUnavailableError("telegram_timeout", "Timeout"))
        waiting = asyncio.Event()
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        async def sleep(seconds: int) -> None:
            assert seconds == 1
            waiting.set()
            await asyncio.Event().wait()

        monkeypatch.setattr(polling, "sleep", sleep)

        await _cancel_at(poller.run(), waiting)

        assert source.calls == [(None, 20)]
        assert not trace

    asyncio.run(run())


def test_identity_failure_stops_before_checkpoint_creation() -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        source.identity_error = ConflictError("telegram_polling_conflict", "Conflicting consumer")
        poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)

        with pytest.raises(TelegramPollingStoppedError, match="Telegram rejected inbound polling"):
            await poller.run()

        assert store.reads == 0
        assert not source.calls

    asyncio.run(run())


def test_rejected_callback_reply_is_attempted_once_after_commit(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        trace: list[tuple[str, int]] = []
        store, handler, source = _Store(trace), _Handler(trace), _Source()
        source.batches.append((TelegramCallback(10, 42, 42, "private", "callback", 7, "unknown"),))

        with monkeypatch.context() as patch:
            poller = TelegramPoller(source, store, handler, owner=_OWNER, replies=source)
            original_answer = source.answer_callback_query
            original_send = source.send_reply

            async def answer(callback_id: str, *, deadline: Deadline) -> None:
                await original_answer(callback_id, deadline=deadline)
                assert store.offset == 11
                msg = "telegram_timeout"
                raise TelegramUnavailableError(msg, "Callback response was lost")

            async def send(reply: TelegramReply, *, deadline: Deadline) -> SendResult:
                await original_send(reply, deadline=deadline)
                assert store.offset == 11

                return SendResult("uncertain", error_code="delivery_unknown")

            patch.setattr(source, "answer_callback_query", answer)
            patch.setattr(source, "send_reply", send)
            await _cancel_at(poller.run(), source.waiting)

        assert source.answers == ["callback"]
        assert source.replies == [TelegramReply("10")]
        assert trace == [("handle", 10), ("advance", 10)]

    asyncio.run(run())
