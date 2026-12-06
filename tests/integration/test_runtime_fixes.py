import asyncio
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest

from assistant.application.worker import Worker
from assistant.domain.errors import ConflictError, FatalExecutionError, PersistenceError
from assistant.domain.identity import Authorization, RequestKey, Scope
from assistant.domain.json import Object, encode_json
from assistant.domain.messages import AssistantMessage, TextMessage, Transcript
from assistant.domain.reminders import Reminder, ReminderDraft
from assistant.domain.tasks import ApplicationEvent, EffectJob, Proposal, TaskOutcome, TurnJob, TurnResult
from assistant.domain.time import Deadline
from assistant.domain.tools import (
    ApprovedResult,
    CleanupStatus,
    EffectObservation,
    OperationCancelledError,
    OperationResult,
    WorkspaceRequest,
)
from assistant.extensions.unavailable import UnavailableExtensions
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import ADVISORY_LOCK_CLASS_ID, ADVISORY_LOCK_OBJ_ID, PostgresStore
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import EffectObserver

_AUTH = Authorization("ws-1", frozenset({"file.write", "reminder.write"}), "1", "1")
_FILE_ARGS: Object = {
    "path": "notes.txt",
    "expected_version": "sha256:" + "a" * 64,
    "old_text": "old",
    "new_text": "new",
    "replace_all": False,
}
_OK_FILE_RESULT: Object = {
    "path": "notes.txt",
    "previous_version": "sha256:" + "a" * 64,
    "version": "sha256:" + "b" * 64,
    "replacements": 1,
}


def _test_dsn() -> str:
    dsn = os.environ.get("TEST_DATABASE_URL")
    assert dsn is not None, "Set TEST_DATABASE_URL to a disposable PostgreSQL 18 database"
    assert dsn, "TEST_DATABASE_URL must be nonempty"
    return dsn


def _reset_test_db(dsn: str) -> None:
    migration = (Path(__file__).resolve().parents[2] / "migrations" / "20261206120000_baseline.sql").read_text()
    ddl = migration.split("-- migrate:down", 1)[0]

    with psycopg.connect(dsn, autocommit=True) as admin_conn:
        name = admin_conn.execute("SELECT current_database()").fetchone()
        assert name is not None
        assert name[0].startswith("test_"), "Use a dedicated database named test_*"

        admin_conn.execute(
            "DROP TABLE IF EXISTS telegram_checkpoint, incoming_requests, deliveries, reminders, "
            "effects, proposals, memories, summaries, history_items, tasks, conversations CASCADE"
        )
        admin_conn.execute(ddl.encode("utf-8"))


async def _create_effect_job(
    store: PostgresStore,
    *,
    tool_name: str,
    arguments: Object,
    key_prefix: str,
) -> tuple[UUID, EffectJob]:
    conv = await store.create_conversation(
        RequestKey("owner-1", "telegram", f"{key_prefix}-conv"), title="Runtime fixes", workspace_id="ws-1"
    )
    turn_id = await store.submit(
        RequestKey("owner-1", "cli", f"{key_prefix}-turn"),
        conv.id,
        text="Propose action",
        authorization=_AUTH,
        queue_seconds=600,
    )

    async with store.worker_guard() as queue:
        turn_job = await queue.claim(execution_seconds=300)
        assert isinstance(turn_job, TurnJob)
        assert turn_job.scope.task_id == turn_id

        proposal = await store.create_proposal(
            turn_job.scope,
            tool_name=tool_name,
            arguments=arguments,
            preview=arguments,
            expires_at=datetime.now(UTC) + timedelta(minutes=10),
        )
        transcript = Transcript((TextMessage("user", "Propose action"), AssistantMessage("Proposed.")))
        await store.finish(
            turn_job.scope,
            TaskOutcome("completed", final_text="Proposed.", transcript=transcript, proposal_ids=(proposal.id,)),
        )

        eff_task_id = await store.confirm(
            RequestKey("owner-1", "telegram", f"{key_prefix}-confirm"),
            proposal.id,
            authorization=_AUTH,
            queue_seconds=600,
        )
        eff_job = await queue.claim(execution_seconds=300)
        assert isinstance(eff_job, EffectJob)
        assert eff_job.scope.task_id == eff_task_id

    return conv.id, eff_job


@pytest.mark.integration
def test_finish_preserves_known_succeeded_file_effect_on_cancel() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix="ok-cancel"
            )
            intent = await store.record_intent(job.scope, tool_name="file_replace", invocation_key=str(job.proposal.id))
            await store.record_outcome(intent.id, "succeeded", _OK_FILE_RESULT)
            await store.cancel(RequestKey("owner-1", "telegram", "cancel-ok"), job.scope.task_id)

            status = await store.finish(job.scope, TaskOutcome("cancelled", error_code="cancelled"))

            assert status == "cancelled"

            view = await store.task("owner-1", job.scope.task_id)

            assert view.status == "cancelled"
            assert view.known_effects == ("file_replace (notes.txt): succeeded",)

            history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
            eff_events = [
                item
                for item in history
                if item.task_id == job.scope.task_id and item.data.get("name") == "effect_result"
            ]

            assert len(eff_events) == 1
            assert eff_events[0].data["proposal_id"] == str(job.proposal.id)
            assert eff_events[0].data["effect"] == "succeeded"
            assert eff_events[0].data["result"] == _OK_FILE_RESULT

            delivery = await store.claim_delivery()

            assert delivery is not None
            assert f"Task {job.scope.task_id}" in delivery.text
            assert "file_replace (notes.txt): succeeded" in delivery.text
        finally:
            await pool.close()

    asyncio.run(_run())


@pytest.mark.integration
def test_finish_preserves_known_failed_file_effect_on_cancel() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix="fail-cancel"
            )
            intent = await store.record_intent(job.scope, tool_name="file_replace", invocation_key=str(job.proposal.id))
            fail_result: Object = {"code": "version_mismatch", "message": "File changed"}
            await store.record_outcome(intent.id, "failed", fail_result)
            await store.cancel(RequestKey("owner-1", "telegram", "cancel-fail"), job.scope.task_id)

            status = await store.finish(job.scope, TaskOutcome("cancelled", error_code="cancelled"))

            assert status == "cancelled"

            view = await store.task("owner-1", job.scope.task_id)

            assert view.known_effects == ("file_replace (version_mismatch): failed",)

            history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
            eff_events = [
                item
                for item in history
                if item.task_id == job.scope.task_id and item.data.get("name") == "effect_result"
            ]

            assert len(eff_events) == 1
            assert eff_events[0].data["effect"] == "failed"

            delivery = await store.claim_delivery()

            assert delivery is not None
            assert "file_replace (version_mismatch): failed" in delivery.text
        finally:
            await pool.close()

    asyncio.run(_run())


@pytest.mark.integration
def test_finish_cleanup_unconfirmed_deduplicates_effect_result() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix="unconf"
            )
            intent = await store.record_intent(job.scope, tool_name="file_replace", invocation_key=str(job.proposal.id))
            await store.record_outcome(intent.id, "succeeded", _OK_FILE_RESULT)
            worker_event = ApplicationEvent(
                "effect_result",
                {
                    "proposal_id": str(job.proposal.id),
                    "result": _OK_FILE_RESULT,
                    "effect": "succeeded",
                    "cleanup": "unconfirmed",
                },
            )

            status = await store.finish(
                job.scope,
                TaskOutcome("failed", error_code="cleanup_unconfirmed", events=(worker_event,)),
            )

            assert status == "failed"

            history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
            task_events = [item for item in history if item.task_id == job.scope.task_id]
            eff_events = [item for item in task_events if item.data.get("name") == "effect_result"]

            assert len(eff_events) == 1
            assert eff_events[0].data["proposal_id"] == str(job.proposal.id)
            assert eff_events[0].data["cleanup"] == "unconfirmed"
            assert eff_events[0].data["effect"] == "succeeded"
            assert any(item.data.get("name") == "task_failed" for item in task_events)

            view = await store.task("owner-1", job.scope.task_id)

            assert view.known_effects == ("file_replace (notes.txt): succeeded",)

            delivery = await store.claim_delivery()

            assert delivery is not None
            assert "cleanup_unconfirmed" in delivery.text
            assert "file_replace (notes.txt): succeeded" in delivery.text
        finally:
            await pool.close()

    asyncio.run(_run())


@pytest.mark.integration
def test_finish_completed_effect_deduplicates_worker_event() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix="done"
            )
            intent = await store.record_intent(job.scope, tool_name="file_replace", invocation_key=str(job.proposal.id))
            await store.record_outcome(intent.id, "succeeded", _OK_FILE_RESULT)
            worker_event = ApplicationEvent(
                "effect_result",
                {
                    "proposal_id": str(job.proposal.id),
                    "result": _OK_FILE_RESULT,
                    "effect": "succeeded",
                    "cleanup": "confirmed",
                },
            )

            status = await store.finish(
                job.scope,
                TaskOutcome("completed", final_text=encode_json(_OK_FILE_RESULT), events=(worker_event,)),
            )

            assert status == "completed"

            history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
            eff_events = [
                item
                for item in history
                if item.task_id == job.scope.task_id and item.data.get("name") == "effect_result"
            ]

            assert len(eff_events) == 1
            assert eff_events[0].data["cleanup"] == "confirmed"
        finally:
            await pool.close()

    asyncio.run(_run())


@pytest.mark.integration
def test_finish_reminder_effect_preserved_on_cancel() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)
        future_dt = datetime.now(UTC) + timedelta(hours=2)
        rem_args: Object = {"message": "Standup", "when": future_dt.isoformat(), "timezone": "UTC"}

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="create_reminder", arguments=rem_args, key_prefix="rem"
            )
            rem_res = await store.create_reminder_with_effect(
                job.scope, job.proposal.id, ReminderDraft("Standup", future_dt, "UTC")
            )

            assert rem_res.status == "ok"

            await store.cancel(RequestKey("owner-1", "telegram", "cancel-rem"), job.scope.task_id)
            status = await store.finish(job.scope, TaskOutcome("cancelled", error_code="cancelled"))

            assert status == "cancelled"

            view = await store.task("owner-1", job.scope.task_id)

            assert len(view.known_effects) == 1
            assert view.known_effects[0].startswith("create_reminder (")
            assert view.known_effects[0].endswith("): succeeded")

            reminders = await store.list_reminders("owner-1", limit=10)

            assert len(reminders) == 1
            assert reminders[0].state == "scheduled"

            history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
            eff_events = [
                item
                for item in history
                if item.task_id == job.scope.task_id and item.data.get("name") == "effect_result"
            ]

            assert len(eff_events) == 1
            assert eff_events[0].data["tool_name"] == "create_reminder"

            delivery = await store.claim_delivery()

            assert delivery is not None
            assert "create_reminder (" in delivery.text
        finally:
            await pool.close()

    asyncio.run(_run())


@pytest.mark.integration
def test_finish_mixed_known_and_pending_effects_and_terminal_idempotency() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix="mixed"
            )
            known_intent = await store.record_intent(job.scope, tool_name="file_replace", invocation_key="k1")
            await store.record_outcome(known_intent.id, "succeeded", {"path": "a.txt", "version": "sha256:new"})
            await store.record_intent(job.scope, tool_name="file_replace", invocation_key="k2")
            await store.cancel(RequestKey("owner-1", "telegram", "cancel-mixed"), job.scope.task_id)

            status = await store.finish(job.scope, TaskOutcome("cancelled", error_code="cancelled"))

            assert status == "uncertain"

            view = await store.task("owner-1", job.scope.task_id)

            assert view.status == "uncertain"
            assert view.known_effects == ("file_replace (a.txt): succeeded",)

            replay_outcome = TaskOutcome("uncertain", error_code="effect_uncertain")
            assert await store.finish(job.scope, replay_outcome) == "uncertain"

            with pytest.raises(ConflictError, match="already uncertain"):
                await store.finish(job.scope, TaskOutcome("failed", error_code="task_failed"))

            history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
            eff_events = [
                item
                for item in history
                if item.task_id == job.scope.task_id and item.data.get("name") == "effect_result"
            ]

            assert len(eff_events) == 1
        finally:
            await pool.close()

    asyncio.run(_run())

    with psycopg.connect(dsn) as conn:
        rows = conn.execute(
            "SELECT invocation_key, status FROM effects WHERE invocation_key IN ('k1', 'k2') ORDER BY invocation_key"
        ).fetchall()

        assert rows == [("k1", "succeeded"), ("k2", "uncertain")]


@pytest.mark.integration
def test_finish_atomic_rollback_on_delivery_error() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> int:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv_id, job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix="rollback"
            )
            await store.record_intent(job.scope, tool_name="file_replace", invocation_key=str(job.proposal.id))
            history_before = len(await store.history_page("owner-1", conv_id, after_seq=0, limit=100))

            with psycopg.connect(dsn, autocommit=True) as admin_conn:
                admin_conn.execute(
                    """
                    CREATE OR REPLACE FUNCTION fail_delivery_insert() RETURNS trigger AS $$
                    BEGIN
                        RAISE EXCEPTION 'simulated outbox failure' USING ERRCODE = '57014';
                    END;
                    $$ LANGUAGE plpgsql;
                    CREATE TRIGGER trg_fail_delivery BEFORE INSERT ON deliveries
                    FOR EACH ROW EXECUTE FUNCTION fail_delivery_insert();
                    """
                )

            with pytest.raises(PersistenceError, match=r"timed out|Database"):
                await store.finish(job.scope, TaskOutcome("failed", error_code="task_failed"))

            view = await store.task("owner-1", job.scope.task_id)
            history_after = len(await store.history_page("owner-1", conv_id, after_seq=0, limit=100))

            assert view.status == "running"
            assert history_after == history_before
            return job.scope.task_id
        finally:
            await pool.close()

    task_id = asyncio.run(_run())

    with psycopg.connect(dsn) as conn:
        eff_row = conn.execute("SELECT status FROM effects WHERE task_id = %s", (task_id,)).fetchone()
        del_count = conn.execute("SELECT count(*) FROM deliveries WHERE task_id = %s", (task_id,)).fetchone()

        assert eff_row == ("pending",)
        assert del_count == (0,)


class _UnusedTurnExecutor:
    @staticmethod
    async def run(scope: object, text: str, *, deadline: Deadline) -> TurnResult:
        _ = (scope, text, deadline)
        msg = "Blocked worker must not run turns"
        raise AssertionError(msg)


class _UnusedEffectExecutor:
    @staticmethod
    async def execute_approved(scope: object, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        _ = (scope, proposal, deadline)
        msg = "Blocked worker must not run effects"
        raise AssertionError(msg)


@pytest.mark.integration
def test_blocked_worker_expires_queued_tasks_without_claiming() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv = await store.create_conversation(
                RequestKey("owner-1", "telegram", "exp-conv"), title="Blocked Queue", workspace_id="ws-1"
            )
            expired_id = await store.submit(
                RequestKey("owner-1", "telegram", "exp-1"),
                conv.id,
                text="Will expire",
                authorization=_AUTH,
                queue_seconds=600,
            )
            fresh_id = await store.submit(
                RequestKey("owner-1", "telegram", "fresh-1"),
                conv.id,
                text="Still fresh",
                authorization=_AUTH,
                queue_seconds=600,
            )

            with psycopg.connect(dsn, autocommit=True) as admin_conn:
                admin_conn.execute(
                    """
                    UPDATE tasks
                    SET created_at = clock_timestamp() - INTERVAL '10 seconds',
                        queue_expires_at = clock_timestamp() - INTERVAL '5 seconds'
                    WHERE id = %s
                    """,
                    (expired_id,),
                )

            worker = Worker(
                store,
                _UnusedTurnExecutor(),
                _UnusedEffectExecutor(),
                owner_id="owner-1",
                authorization=_AUTH,
                is_blocked=lambda: "Leftover containers present",
            )
            worker_task = asyncio.create_task(worker.run())
            try:
                for _ in range(40):
                    view = await store.task("owner-1", expired_id)
                    if view.status == "failed":
                        break
                    await asyncio.sleep(0.05)

                expired_view = await store.task("owner-1", expired_id)
                fresh_view = await store.task("owner-1", fresh_id)

                assert expired_view.status == "failed"
                assert expired_view.error_code == "queue_expired"
                assert fresh_view.status == "queued"
                assert not worker_task.done()
            finally:
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)

            async with store.worker_guard() as queue:
                await queue.expire_queued()
                await queue.expire_queued()

            history = await store.history_page("owner-1", conv.id, after_seq=0, limit=100)
            expired_events = [item for item in history if item.task_id == expired_id]

            assert len(expired_events) == 1
            assert expired_events[0].data["name"] == "task_expired"

            delivery = await store.claim_delivery()

            assert delivery is not None
            assert f"Task {expired_id}" in delivery.text
            assert await store.claim_delivery() is None
        finally:
            await pool.close()

    asyncio.run(_run())


@pytest.mark.integration
def test_expire_queued_race_with_cancel_and_ownership_loss() -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            conv = await store.create_conversation(
                RequestKey("owner-1", "telegram", "race-conv"), title="Expire Race", workspace_id="ws-1"
            )
            race_id = await store.submit(
                RequestKey("owner-1", "telegram", "race-1"),
                conv.id,
                text="Race task",
                authorization=_AUTH,
                queue_seconds=600,
            )
            lock_id = await store.submit(
                RequestKey("owner-1", "telegram", "lock-1"),
                conv.id,
                text="Lock loss task",
                authorization=_AUTH,
                queue_seconds=600,
            )

            with psycopg.connect(dsn, autocommit=True) as admin_conn:
                admin_conn.execute(
                    """
                    UPDATE tasks
                    SET created_at = clock_timestamp() - INTERVAL '10 seconds',
                        queue_expires_at = clock_timestamp() - INTERVAL '5 seconds'
                    WHERE id = %s
                    """,
                    (race_id,),
                )

            async with store.worker_guard() as queue:
                await asyncio.gather(
                    queue.expire_queued(),
                    store.cancel(RequestKey("owner-1", "telegram", "race-cancel"), race_id),
                )

            race_view = await store.task("owner-1", race_id)

            assert race_view.status in {"failed", "cancelled"}

            history = await store.history_page("owner-1", conv.id, after_seq=0, limit=100)
            race_events = [item for item in history if item.task_id == race_id]

            assert len(race_events) == 1

            delivery = await store.claim_delivery()

            assert delivery is not None
            assert await store.claim_delivery() is None

            with psycopg.connect(dsn, autocommit=True) as admin_conn:
                admin_conn.execute(
                    """
                    UPDATE tasks
                    SET created_at = clock_timestamp() - INTERVAL '10 seconds',
                        queue_expires_at = clock_timestamp() - INTERVAL '5 seconds'
                    WHERE id = %s
                    """,
                    (lock_id,),
                )

            app_name = f"test_lock_loss_{uuid4().hex}"
            sep = "&" if "?" in dsn else "?"
            lock_store = PostgresStore(pool, f"{dsn}{sep}application_name={app_name}", telegram_chat_id=42)

            async with lock_store.worker_guard() as queue:
                with psycopg.connect(dsn, autocommit=True) as admin_conn:
                    pids = admin_conn.execute(
                        """
                        SELECT a.pid
                        FROM pg_stat_activity a
                        JOIN pg_locks l ON l.pid = a.pid
                        WHERE a.datname = current_database()
                          AND a.application_name = %s
                          AND l.locktype = 'advisory'
                          AND l.classid = %s
                          AND l.objid = %s
                          AND l.objsubid = 2
                          AND l.granted
                        """,
                        (app_name, ADVISORY_LOCK_CLASS_ID, ADVISORY_LOCK_OBJ_ID),
                    ).fetchall()

                    assert len(pids) == 1
                    admin_conn.execute("SELECT pg_terminate_backend(%s)", (pids[0][0],))

                with pytest.raises(FatalExecutionError, match="advisory lock"):
                    await queue.expire_queued()

            lock_view = await store.task("owner-1", lock_id)

            assert lock_view.status == "queued"
        finally:
            await pool.close()

    asyncio.run(_run())


class _CancellingWorkspace:
    def __init__(self, cleanup_status: CleanupStatus, observed_event: asyncio.Event) -> None:
        self._cleanup_status = cleanup_status
        self._observed_event = observed_event

    @property
    def available(self) -> bool:
        return True

    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        _ = (scope, request, deadline)
        if observe is not None:
            await observe("succeeded", _OK_FILE_RESULT)
        self._observed_event.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            result = OperationResult(
                "ok",
                _OK_FILE_RESULT,
                effect=EffectObservation("succeeded", _OK_FILE_RESULT),
                cleanup=self._cleanup_status,
            )
            raise OperationCancelledError(result) from None
        msg = "unreachable"
        raise AssertionError(msg)


class _DummyReminders:
    @property
    def configured(self) -> bool:
        return False

    @staticmethod
    async def list(owner_id: str) -> tuple[Reminder, ...]:
        _ = owner_id
        return ()

    @staticmethod
    async def preview(scope: Scope, name: str, arguments: Object) -> Object:
        _ = (scope, name, arguments)
        return {}

    @staticmethod
    async def apply(scope: Scope, proposal: Proposal) -> OperationResult:
        _ = (scope, proposal)
        msg = "unused"
        raise AssertionError(msg)


@pytest.mark.integration
@pytest.mark.parametrize(
    ("cleanup_status", "expected_error"), [("confirmed", "cancelled"), ("unconfirmed", "cleanup_unconfirmed")]
)
def test_cancelled_effect_preserves_cleanup_and_known_effect_in_postgres(
    cleanup_status: CleanupStatus, expected_error: str
) -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)
        observed_event = asyncio.Event()

        try:
            conv_id, eff_job = await _create_effect_job(
                store, tool_name="file_replace", arguments=_FILE_ARGS, key_prefix=f"cancel-{cleanup_status}"
            )
            with psycopg.connect(dsn, autocommit=True) as admin_conn:
                admin_conn.execute(
                    "UPDATE tasks SET status = 'queued', started_at = NULL, execution_deadline_at = NULL WHERE id = %s",
                    (eff_job.scope.task_id,),
                )

            dispatcher = ToolDispatcher(
                _CancellingWorkspace(cleanup_status, observed_event),
                UnavailableExtensions(),
                _DummyReminders(),
                store,
                store,
            )
            worker = Worker(
                store,
                _UnusedTurnExecutor(),
                dispatcher,
                owner_id="owner-1",
                authorization=_AUTH,
            )
            worker_task = asyncio.create_task(worker.run())
            try:
                await asyncio.wait_for(observed_event.wait(), timeout=5.0)
                await store.cancel(
                    RequestKey("owner-1", "telegram", f"cancel-req-{cleanup_status}"), eff_job.scope.task_id
                )

                for _ in range(60):
                    view = await store.task("owner-1", eff_job.scope.task_id)
                    if view.status == "cancelled":
                        break
                    await asyncio.sleep(0.05)

                final_view = await store.task("owner-1", eff_job.scope.task_id)

                assert final_view.status == "cancelled"
                assert final_view.error_code == expected_error
                assert final_view.known_effects == ("file_replace (notes.txt): succeeded",)
                assert (worker.blocked_reason is not None) is (cleanup_status == "unconfirmed")

                history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
                eff_events = [
                    item
                    for item in history
                    if item.task_id == eff_job.scope.task_id and item.data.get("name") == "effect_result"
                ]

                assert len(eff_events) == 1
                assert eff_events[0].data["proposal_id"] == str(eff_job.proposal.id)
                assert eff_events[0].data["effect"] == "succeeded"
                assert eff_events[0].data["cleanup"] == cleanup_status
            finally:
                worker_task.cancel()
                await asyncio.gather(worker_task, return_exceptions=True)
        finally:
            await pool.close()

    asyncio.run(_run())
