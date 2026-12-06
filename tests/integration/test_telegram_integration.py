import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import httpx
import pytest

from assistant.agent.context import ContextBuilder, ContextLimits
from assistant.agent.loop import AgentLoop
from assistant.application.memory import MemoryService
from assistant.application.ports import WorkerQueue
from assistant.application.reminders import ReminderService
from assistant.application.scheduler import Scheduler
from assistant.application.service import ApplicationService
from assistant.channels.delivery import DeliverySender
from assistant.channels.telegram import polling
from assistant.channels.telegram.handler import TelegramHandler
from assistant.channels.telegram.models import (
    CallbackMessage,
    TelegramCallback,
    TelegramMessage,
    TelegramOwner,
    TelegramReply,
)
from assistant.channels.telegram.polling import TelegramPoller
from assistant.domain.delivery import Delivery, SendResult
from assistant.domain.errors import PersistenceError
from assistant.domain.identity import Authorization, RequestKey
from assistant.domain.json import Object, encode_json, object_value, parse_json
from assistant.domain.memory import MessageRef
from assistant.domain.messages import AssistantMessage, TextMessage, Transcript
from assistant.domain.tasks import EffectJob, Proposal, TaskOutcome, TurnJob
from assistant.domain.time import Deadline
from assistant.extensions.unavailable import UnavailableExtensions
from assistant.infrastructure.docker.workspace import UnavailableWorkspace
from assistant.infrastructure.litellm.gateway import LiteLLMGateway
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore
from assistant.infrastructure.telegram.transport import TelegramTransport
from assistant.tools.dispatcher import ToolDispatcher

_OWNER = "test-owner"
_AUTH = Authorization("ws", frozenset({"reminder.write"}), "1", "1")
_BOT = 123
_USER = 42
_BOT_PATH_SEGMENT = "123:test-token"
_TEXT = "  Remind me later  "
_FINAL = "Proposed reminder. " * 230 + "END."


def _key(update_id: int) -> RequestKey:
    return RequestKey(_OWNER, "telegram", f"{_BOT}:integration:{update_id}")


async def _message(handler: TelegramHandler, id_: int, text: str) -> TelegramReply:
    return await handler.handle(_key(id_), TelegramMessage(id_, _USER, _USER, "private", id_, text), bot_id=_BOT)


def _callback(data: str, origin: CallbackMessage | None = None, *, id_: int = 50) -> TelegramCallback:
    return TelegramCallback(id_, _USER, _USER, "private", f"query-{id_}", 13, data, origin)


def _button(reply: TelegramReply | Delivery) -> str:
    (button,) = reply.buttons
    data = button["callback_data"]
    assert isinstance(data, str)

    return data


class _Model:
    def __init__(self) -> None:
        self.embedding_calls = 0
        self.chat_calls = 0
        self.arguments: Object = {
            "message": "Reminder with  two spaces",
            "when": (datetime.now(UTC) + timedelta(hours=1)).isoformat(),
            "timezone": "UTC",
        }

    def __call__(self, request: httpx.Request) -> httpx.Response:
        match request.url.path:
            case "/utils/token_counter":
                return httpx.Response(200, json={"total_tokens": 25})
            case "/v1/embeddings":
                self.embedding_calls += 1
                return httpx.Response(200, json={"data": [{"index": 0, "embedding": [1.0, 0.0, 0.0]}]})
            case "/v1/chat/completions":
                self.chat_calls += 1
                return self._chat()
            case _:
                pytest.fail(f"Unexpected request: {request.url.path}")

    def _chat(self) -> httpx.Response:
        if self.chat_calls == 1:
            function = {"name": "create_reminder", "arguments": encode_json(self.arguments)}
            message: Object = {
                "role": "assistant",
                "tool_calls": [{"id": "call", "function": function, "type": "function"}],
            }
            reason = "tool_calls"
        else:
            message = {"role": "assistant", "content": _FINAL}
            reason = "stop"

        return httpx.Response(200, json={"choices": [{"message": message, "finish_reason": reason}]})


class _Application:
    def __init__(self, dsn: str) -> None:
        self.pool = PostgresPool(dsn)
        self.store = PostgresStore(self.pool, dsn, telegram_chat_id=_USER)
        self.model = _Model()
        self.gateway = LiteLLMGateway("http://mock", "test", transport=httpx.MockTransport(self.model))
        self.service = self.authorized(_AUTH)
        self.memory = MemoryService(self.store, self.gateway, owner_id=_OWNER, model="embed", space="test")
        self.handler = self.new_handler()

    def authorized(self, authorization: Authorization) -> ApplicationService:
        return ApplicationService(self.store, owner_id=_OWNER, authorization=authorization)

    def new_handler(self, service: ApplicationService | None = None) -> TelegramHandler:
        return TelegramHandler(service or self.service, self.memory, bot_token=_BOT_PATH_SEGMENT)

    async def conversation(self, title: str = "From CLI") -> UUID:
        return (await self.service.create_conversation(RequestKey(_OWNER, "cli", str(uuid4())), title)).id


@asynccontextmanager
async def _app(dsn: str) -> AsyncGenerator[_Application]:
    app = _Application(dsn)
    await app.pool.open()
    try:
        yield app
    finally:
        await app.gateway.close()
        await app.pool.close()


@pytest.mark.integration
def test_replay_and_selection_use_stored_arguments(telegram_dsn: str) -> None:
    async def run() -> None:
        async with _app(telegram_dsn) as app:
            first = await app.conversation()
            assert str(first) in (await _message(app.handler, 1, "/list")).text
            await _message(app.handler, 2, f"/use {first}")

            submitted = await _message(app.handler, 3, _TEXT)
            task_id = int(submitted.text.split()[2].rstrip("."))
            assert (await app.service.status(_OWNER, task_id)).status == "queued"

            changed = app.authorized(replace(_AUTH, policy_version="2", workspace_version="2"))
            restarted = app.new_handler(changed)
            assert await _message(restarted, 3, _TEXT) == submitted
            assert "/new or /use" in (await _message(restarted, 4, "new request")).text
            assert "different Turn text" in (await _message(restarted, 3, _TEXT.strip())).text
            assert "different operation" in (await _message(restarted, 3, "/new")).text

            selected = await _message(restarted, 5, "/new A second conversation")
            assert await _message(app.new_handler(), 5, "/new A second conversation") == selected
            assert "different payload" in (await _message(app.new_handler(), 5, "/new Different title")).text
            assert await _message(restarted, 3, _TEXT) == submitted
            assert (await app.service.status(_OWNER, task_id)).conversation_id == first

            async with app.store.worker_guard() as queue:
                job = await queue.claim(execution_seconds=20)
                assert isinstance(job, TurnJob)
                assert job.text == _TEXT
                assert job.scope.authorization == _AUTH
                assert await queue.claim(execution_seconds=20) is None

    asyncio.run(run())


async def _finish_origin(app: _Application, queue: WorkerQueue, conv: UUID, *, channel: str = "telegram") -> TurnJob:
    request = _key(2) if channel == "telegram" else RequestKey(_OWNER, "cli", "origin")
    await app.service.submit(request, conv, _TEXT)
    job = await queue.claim(execution_seconds=30)
    assert isinstance(job, TurnJob)
    transcript = Transcript((TextMessage("user", job.text), AssistantMessage("Finished")))

    await app.store.finish(job.scope, TaskOutcome("completed", final_text=transcript.final_text, transcript=transcript))

    return job


@pytest.mark.integration
@pytest.mark.parametrize("visibility", ["owner", "conversation"])
def test_remember_replay_never_reembeds(telegram_dsn: str, visibility: str) -> None:
    async def run() -> None:
        async with _app(telegram_dsn) as app:
            conversation = await app.conversation()
            async with app.store.worker_guard() as queue:
                await _finish_origin(app, queue, conversation)

            await _message(app.handler, 1, f"/use {conversation}")
            command = f"/remember 1 {visibility}"

            remembered = await _message(app.handler, 3, command)
            assert remembered.text.startswith("Saved memory ")
            restart = app.new_handler()
            assert await _message(restart, 3, command) == remembered
            assert "different payload" in (await _message(restart, 3, f"/remember 2 {visibility}")).text

            for update_id in (4, 5):
                await app.store.reserve_remember(
                    _key(update_id), MessageRef(conversation, 2), "conversation", embedding_space="test"
                )
            await app.store.fail_remember(_key(5), code="gateway_unavailable", uncertain=True)

            assert "no confirmed result" in (await _message(restart, 4, "/remember 2")).text
            assert "uncertain" in (await _message(restart, 5, "/remember 2")).text
            assert app.model.embedding_calls == 1

    asyncio.run(run())


async def _propose_reminder(app: _Application, queue: WorkerQueue) -> tuple[ToolDispatcher, TurnJob, UUID]:
    selected = await app.conversation()
    await _message(app.handler, 1, f"/use {selected}")
    await _message(app.handler, 2, _TEXT)
    job = await queue.claim(execution_seconds=30)
    assert isinstance(job, TurnJob)
    extensions = UnavailableExtensions()
    reminders = ReminderService(app.store, configured=True)
    dispatcher = ToolDispatcher(UnavailableWorkspace(), extensions, reminders, app.store, app.store)
    context = ContextBuilder(
        app.store, app.gateway, extensions, limits=ContextLimits(12000, 1000, 400, 500), timezone="UTC"
    )
    agent = AgentLoop(app.gateway, context, dispatcher, max_output=1000)

    result = await agent.run(job.scope, job.text, deadline=Deadline.after(10))
    await app.store.finish(
        job.scope,
        TaskOutcome("completed", result.final_text, transcript=result.transcript, proposal_ids=result.proposal_ids),
    )

    (proposal_id,) = result.proposal_ids
    return dispatcher, job, proposal_id


async def _send_pending(app: _Application, monkeypatch: pytest.MonkeyPatch, *, count: int) -> list[Object]:
    sent: list[Object] = []
    completed = asyncio.Event()
    finish = app.store.finish_delivery

    def send(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/sendMessage")
        sent.append(object_value(parse_json(request.content.decode(), max_bytes=100000)))

        return httpx.Response(200, json={"ok": True, "result": {"message_id": len(sent)}})

    async def finish_and_signal(delivery: Delivery, result: SendResult) -> None:
        await finish(delivery, result)
        if len(sent) == count:
            completed.set()

    transport = TelegramTransport(_BOT_PATH_SEGMENT, _USER, transport=httpx.MockTransport(send))
    monkeypatch.setattr(app.store, "finish_delivery", finish_and_signal)
    try:
        async with asyncio.timeout(5):
            task = asyncio.create_task(DeliverySender(app.store, transport).run())
            try:
                await completed.wait()
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
    finally:
        monkeypatch.setattr(app.store, "finish_delivery", finish)
        await transport.close()

    return sent


async def _schedule_due(app: _Application, monkeypatch: pytest.MonkeyPatch) -> None:
    enqueued = asyncio.Event()
    enqueue = app.store.enqueue_due

    async def enqueue_and_signal(*, destination: int, limit: int) -> int:
        count = await enqueue(destination=destination, limit=limit)
        assert count == 1
        enqueued.set()

        return count

    monkeypatch.setattr(app.store, "enqueue_due", enqueue_and_signal)
    async with asyncio.timeout(5):
        task = asyncio.create_task(Scheduler(app.store, destination=_USER).run())
        try:
            await enqueued.wait()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task


async def _approve_reminder(app: _Application, queue: WorkerQueue, sent: Object, proposal_id: UUID) -> EffectJob:
    markup = sent["reply_markup"]
    assert markup == {
        "inline_keyboard": [[{"text": "Review create_reminder", "callback_data": f"review:{proposal_id}"}]]
    }
    review = _callback(f"review:{proposal_id}", id_=4)
    preview = await app.handler.handle(_key(4), review, bot_id=_BOT)
    assert preview == await _message(app.handler, 5, f"/confirm {proposal_id}")
    assert "Reminder with  two spaces" in preview.text
    assert await queue.claim(execution_seconds=20) is None
    assert not await app.store.list_reminders(_OWNER, limit=10)

    data = _button(preview)
    origin = CallbackMessage(_BOT, preview.text, has_button=True)
    confirm = _callback(data, origin)
    restarted = app.new_handler()
    for rejected in (
        replace(confirm, data=f"confirm:{proposal_id}"),
        replace(confirm, data=data[:-3] + ("aaa" if data[-3:] != "aaa" else "bbb")),
        replace(confirm, origin=replace(origin, bot_id=_BOT + 1)),
        replace(confirm, origin=replace(origin, text=preview.text + " ")),
        replace(confirm, origin=replace(origin, has_button=False)),
    ):
        reply = await restarted.handle(_key(rejected.update_id), rejected, bot_id=_BOT)
        assert "cannot confirm" in reply.text

    assert await queue.claim(execution_seconds=20) is None

    reply, cli_id = await asyncio.gather(
        restarted.handle(_key(confirm.update_id), confirm, bot_id=_BOT),
        app.service.confirm(RequestKey(_OWNER, "cli", "concurrent-confirm"), proposal_id),
    )
    assert reply.text.startswith(f"Submitted task {cli_id}.")
    assert await app.new_handler().handle(_key(confirm.update_id), confirm, bot_id=_BOT) == reply
    assert len(data.encode()) <= 64
    effect = await queue.claim(execution_seconds=20)
    assert isinstance(effect, EffectJob)
    assert effect.scope.task_id == cli_id
    assert effect.proposal.arguments == app.model.arguments
    assert await queue.claim(execution_seconds=20) is None

    return effect


@pytest.mark.integration
def test_reminder_via_review_confirm_scheduler_and_transport(
    telegram_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        async with _app(telegram_dsn) as app, app.store.worker_guard() as queue:
            dispatcher, turn, proposal_id = await _propose_reminder(app, queue)
            (turn_message,) = await _send_pending(app, monkeypatch, count=1)
            text = turn_message["text"]
            assert isinstance(text, str)
            assert f"Task {turn.scope.task_id}: completed" in text
            assert f"/status {turn.scope.task_id}" in text
            assert len(text) <= 4096
            assert (await app.service.status(_OWNER, turn.scope.task_id)).final_text == _FINAL

            effect = await _approve_reminder(app, queue, turn_message, proposal_id)
            known = await dispatcher.execute_approved(effect.scope, effect.proposal, deadline=Deadline.after(10))
            assert known.effect.status == "succeeded"

            await app.store.finish(effect.scope, TaskOutcome("completed", final_text="Reminder saved"))
            status = await _message(app.new_handler(), 6, f"/status {effect.scope.task_id}")
            assert "Reminder saved" in status.text
            history = await _message(app.handler, 7, "/history")
            assert f"Task {turn.scope.task_id}" in history.text
            assert "Continue with /history" in history.text

            async with app.pool.connection() as conn:
                original_time = datetime.now(UTC) - timedelta(seconds=1)
                await conn.execute(
                    "UPDATE reminders SET created_at = %s, scheduled_at = %s",
                    (original_time - timedelta(minutes=1), original_time),
                )

            await _schedule_due(app, monkeypatch)
            sent = await _send_pending(app, monkeypatch, count=2 if effect.source == "telegram" else 1)

            assert all(payload["chat_id"] == _USER and "parse_mode" not in payload for payload in sent)
            (reminder,) = await app.store.list_reminders(_OWNER, limit=10)
            reminder_text = (
                f"Reminder {reminder.id}\nScheduled: {original_time.isoformat()} (UTC)\n\n{reminder.message}"
            )
            assert [payload["text"] for payload in sent].count(reminder_text) == 1
            assert reminder.state == "delivered"
            assert await app.store.claim_delivery() is None

    asyncio.run(run())


async def _create_reviewable(app: _Application, queue: WorkerQueue, *, condition: str) -> Proposal:
    conv = await app.conversation()
    await app.service.submit(RequestKey(_OWNER, "cli", "origin"), conv, _TEXT)
    job = await queue.claim(execution_seconds=30)
    assert isinstance(job, TurnJob)
    proposal = await app.store.create_proposal(
        job.scope,
        tool_name="create_reminder",
        arguments=app.model.arguments,
        preview={"content": "x" * 4100 if condition == "long" else " \u202e "},
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
    )

    if condition == "failed":
        await app.store.finish(job.scope, TaskOutcome("failed", error_code="test_error"))
    else:
        transcript = Transcript((TextMessage("user", job.text), AssistantMessage("Ready for review")))
        await app.store.finish(
            job.scope,
            TaskOutcome("completed", transcript.final_text, transcript=transcript, proposal_ids=(proposal.id,)),
        )

    if condition == "expired":
        async with app.pool.connection() as conn:
            await conn.execute(
                "UPDATE proposals SET created_at = clock_timestamp() - interval '1 minute', "
                "expires_at = clock_timestamp() - interval '1 second' WHERE id = %s",
                (proposal.id,),
            )
            await conn.commit()

    return proposal


@pytest.mark.integration
@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        ("failed", "Origin turn did not complete"),
        ("expired", "Proposal has expired"),
        ("changed", "Proposal authorization is no longer current"),
        ("long", "is too long for Telegram"),
    ],
)
def test_confirmation_limits_and_reauthorization(telegram_dsn: str, condition: str, expected: str) -> None:
    async def run() -> None:
        async with _app(telegram_dsn) as app, app.store.worker_guard() as queue:
            proposal = await _create_reviewable(app, queue, condition=condition)
            preview = await _message(app.handler, 1, f"/confirm {proposal.id}")
            if condition == "long":
                assert expected in preview.text
                assert not preview.buttons
            else:
                assert r"\u202e" in preview.text
                assert "\u202e" not in preview.text
                origin = CallbackMessage(_BOT, preview.text, has_button=True)
                callback = _callback(_button(preview), origin)
                changed = app.authorized(replace(_AUTH, policy_version="2"))
                handler = app.new_handler(changed) if condition == "changed" else app.handler

                result = await handler.handle(_key(callback.update_id), callback, bot_id=_BOT)

                assert expected in result.text

            assert await queue.claim(execution_seconds=20) is None

    asyncio.run(run())


async def _run_until(poller: TelegramPoller, waiting: asyncio.Event) -> None:
    async with asyncio.timeout(5):
        task = asyncio.create_task(poller.run())
        try:
            await waiting.wait()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task


class _Bot:
    def __init__(self) -> None:
        self.offsets: list[object] = []
        self.replies: list[Object] = []
        self.acknowledging = asyncio.Event()

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[-1]
        args = object_value(parse_json(request.content.decode(), max_bytes=100000))
        match method:
            case "getMe":
                result = {"id": _BOT, "is_bot": True}
            case "getUpdates":
                offset = args.get("offset")
                self.offsets.append(offset)
                if offset is not None:
                    self.acknowledging.set()
                    await asyncio.Event().wait()

                result = [
                    {
                        "update_id": 10,
                        "message": {
                            "message_id": 10,
                            "date": 123,
                            "from": {"id": _USER},
                            "chat": {"id": _USER, "type": "private"},
                            "text": _TEXT,
                        },
                    }
                ]
            case "sendMessage":
                self.replies.append(args)
                result = {"message_id": 13}
            case _:
                pytest.fail(f"Unexpected Bot API method {method}")

        return httpx.Response(200, json={"ok": True, "result": result})


@pytest.mark.integration
def test_poller_replays_committed_turn_after_restart_and_failed_checkpoint(
    telegram_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        bot = _Bot()
        backoff = asyncio.Event()
        owner = TelegramOwner(_OWNER, _USER, _USER)
        transport = TelegramTransport(_BOT_PATH_SEGMENT, _USER, transport=httpx.MockTransport(bot))

        async def fail_advance(
            bot_id: int, generation: UUID, update_id: int, *, observed_at: datetime | None = None
        ) -> None:
            assert (bot_id, update_id) == (_BOT, 10)
            assert observed_at is not None
            assert isinstance(generation, UUID)
            await asyncio.sleep(0)
            msg = "test_checkpoint_unavailable"
            raise PersistenceError(msg, "Simulated failure before checkpoint commit")

        async def wait_on_failure(seconds: int) -> None:
            assert seconds == 1
            backoff.set()
            await asyncio.Event().wait()

        try:
            async with _app(telegram_dsn) as app:
                conversation = await app.conversation()
                await _message(app.handler, 1, f"/use {conversation}")
                with monkeypatch.context() as patch:
                    patch.setattr(app.store, "advance", fail_advance)
                    patch.setattr(polling, "sleep", wait_on_failure)

                    await _run_until(
                        TelegramPoller(transport, app.store, app.handler, owner=owner, replies=transport), backoff
                    )

                generation, offset, _, _ = await app.store.checkpoint(_BOT)
                key = RequestKey(_OWNER, "telegram", f"{_BOT}:{generation}:10")
                task_id = await app.service.replay_submit(key, _TEXT)
                assert task_id is not None
                assert offset is None
                assert not bot.replies

                restarted = TelegramPoller(transport, app.store, app.new_handler(), owner=owner, replies=transport)
                await _run_until(restarted, bot.acknowledging)

                assert bot.offsets == [None, None, 11]
                assert (await app.store.checkpoint(_BOT))[1] == 11
                assert bot.replies == [{"chat_id": _USER, "text": f"Submitted task {task_id}. Use /status {task_id}."}]
                async with app.store.worker_guard() as queue:
                    job = await queue.claim(execution_seconds=20)
                    assert isinstance(job, TurnJob)
                    assert job.scope.task_id == task_id
                    assert job.scope.conversation_id == conversation
                    assert await queue.claim(execution_seconds=20) is None
        finally:
            await transport.close()

    asyncio.run(run())


@pytest.mark.integration
def test_independent_proposals_and_cancel_share_the_runtime_queue(telegram_dsn: str) -> None:
    async def run() -> None:
        async with _app(telegram_dsn) as app, app.store.worker_guard() as queue:
            conversation = await app.conversation()
            await app.service.submit(RequestKey(_OWNER, "cli", "submitted"), conversation, _TEXT)
            job = await queue.claim(execution_seconds=30)
            assert isinstance(job, TurnJob)
            proposals = [
                await app.store.create_proposal(
                    job.scope,
                    tool_name="create_reminder",
                    arguments={**app.model.arguments, "message": f"Reminder {index}"},
                    preview={"message": f"Reminder {index}"},
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                )
                for index in (1, 2)
            ]
            ids = tuple(proposal.id for proposal in proposals)
            transcript = Transcript((TextMessage("user", job.text), AssistantMessage("Two proposals")))
            await app.store.finish(
                job.scope, TaskOutcome("completed", transcript.final_text, transcript=transcript, proposal_ids=ids)
            )
            handler = app.new_handler()

            for index, proposal_id in enumerate(ids, start=1):
                preview = await _message(handler, index, f"/confirm {proposal_id}")
                origin = CallbackMessage(_BOT, preview.text, has_button=True)
                callback = _callback(_button(preview), origin, id_=10 + index)

                receipt = await handler.handle(_key(callback.update_id), callback, bot_id=_BOT)
                task_id = int(receipt.text.split()[2].rstrip("."))
                assert (await app.service.status(_OWNER, task_id)).status == "queued"

                result = await _message(handler, 20 + index, f"/cancel {task_id}")

                assert f"Task {task_id}: cancelled" in result.text
                assert await _message(app.new_handler(), 20 + index, f"/cancel {task_id}") == result
                delivery = await app.store.claim_delivery()
                assert delivery is not None
                assert f"Task {task_id}: cancelled" in delivery.text

            assert await queue.claim(execution_seconds=20) is None
            assert await app.store.claim_delivery() is None

    asyncio.run(run())
