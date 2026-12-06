import asyncio
import os
from pathlib import Path
from typing import Literal
from uuid import UUID

import psycopg
import pytest

from assistant.domain.identity import Authorization, RequestKey
from assistant.domain.json import Object
from assistant.domain.messages import AssistantMessage, TextMessage, Transcript
from assistant.domain.tasks import TaskOutcome, TerminalStatus, TurnJob
from assistant.domain.tools import EffectStatus
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore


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


def _test_dsn() -> str:
    dsn = os.environ.get("TEST_DATABASE_URL")
    assert dsn is not None, "Set TEST_DATABASE_URL to a disposable PostgreSQL 18 database"
    assert dsn, "TEST_DATABASE_URL must be nonempty"
    return dsn


type _EffectSpec = tuple[str, EffectStatus]


async def _seed_interrupted_task(
    store: PostgresStore,
    effects: tuple[_EffectSpec, ...],
    *,
    cancel_requested: bool,
) -> tuple[UUID, int, int]:
    auth = Authorization("ws-1", frozenset({"file.write"}), "1", "1")
    conv = await store.create_conversation(
        RequestKey("owner-1", "telegram", "conv-1"), title="Recovery", workspace_id="ws-1"
    )
    done_id = await store.submit(
        RequestKey("owner-1", "cli", "done-1"), conv.id, text="Already done", authorization=auth, queue_seconds=600
    )
    target_id = await store.submit(
        RequestKey("owner-1", "telegram", "target-1"),
        conv.id,
        text="Apply change",
        authorization=auth,
        queue_seconds=600,
    )

    async with store.worker_guard() as queue:
        done_job = await queue.claim(execution_seconds=300)

        assert isinstance(done_job, TurnJob)
        assert done_job.scope.task_id == done_id

        transcript = Transcript((TextMessage("user", "Already done"), AssistantMessage("Done.")))
        await store.finish(done_job.scope, TaskOutcome("completed", final_text="Done.", transcript=transcript))

        running_job = await queue.claim(execution_seconds=300)

        assert isinstance(running_job, TurnJob)
        assert running_job.scope.task_id == target_id

        for key, status in effects:
            intent = await store.record_intent(running_job.scope, tool_name="file_replace", invocation_key=key)
            assert intent.created is True
            if status != "pending":
                payload: Object = (
                    {"path": f"{key}.txt", "version": f"sha256:{key}"}
                    if status == "succeeded"
                    else {"code": f"err_{key}", "message": f"failed {key}"}
                )
                known: Literal["succeeded", "failed", "uncertain"] = status
                await store.record_outcome(intent.id, known, payload)

        if cancel_requested:
            await store.cancel(RequestKey("owner-1", "telegram", "cancel-1"), target_id)

    return conv.id, done_id, target_id


async def _verify_recovered_state(
    store: PostgresStore,
    ids: tuple[UUID, int, int],
    effects: tuple[_EffectSpec, ...],
    *,
    expected_status: TerminalStatus,
    expected_error: str,
) -> None:
    conv_id, done_id, target_id = ids
    done_view = await store.task("owner-1", done_id)

    assert done_view.status == "completed"
    assert done_view.final_text == "Done."

    recovered = await store.task("owner-1", target_id)

    assert recovered.status == expected_status
    assert recovered.error_code == expected_error
    assert recovered.final_text is None

    history = await store.history_page("owner-1", conv_id, after_seq=0, limit=100)
    target_events = [item for item in history if item.task_id == target_id and item.kind == "event"]
    recovered_events = [item for item in target_events if item.data.get("name") == "task_recovered"]

    assert len(recovered_events) == 1
    assert recovered_events[0].data["status"] == expected_status
    assert recovered_events[0].data["error_code"] == expected_error

    known_specs = [(k, s) for k, s in effects if s in {"succeeded", "failed"}]
    effect_events = [item for item in target_events if item.data.get("name") == "effect_result"]

    assert len(effect_events) == len(known_specs)
    for ev, (key, orig_status) in zip(effect_events, known_specs, strict=True):
        assert ev.data["tool_name"] == "file_replace"
        assert ev.data["effect"] == orig_status
        assert ev.data["recovered"] is True
        result_obj = ev.data["result"]
        assert isinstance(result_obj, dict)
        if orig_status == "succeeded":
            assert result_obj["path"] == f"{key}.txt"

    delivery = await store.claim_delivery()

    assert delivery is not None
    assert f"Task {target_id}" in delivery.text
    assert expected_status in delivery.text
    for key, orig_status in known_specs:
        if orig_status == "succeeded":
            assert f"{key}.txt" in delivery.text


def _verify_effects_table(
    dsn: str,
    effects: tuple[_EffectSpec, ...],
    expected_effect_statuses: tuple[EffectStatus, ...],
) -> None:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute("SELECT invocation_key, status, result FROM effects ORDER BY created_at, id").fetchall()

        assert tuple(row[1] for row in rows) == expected_effect_statuses
        for (key, orig_status), row in zip(effects, rows, strict=True):
            if orig_status == "succeeded":
                assert row[2] == {"path": f"{key}.txt", "version": f"sha256:{key}"}
            elif orig_status == "failed":
                assert row[2] == {"code": f"err_{key}", "message": f"failed {key}"}
            elif orig_status == "pending":
                assert row[2] == {"code": "interrupted_effect"}


@pytest.mark.integration
@pytest.mark.parametrize(
    ("effects", "cancel_requested", "expected_status", "expected_error", "expected_effect_statuses"),
    [
        ((), False, "failed", "interrupted", ()),
        ((), True, "cancelled", "cancelled", ()),
        ((("e1", "failed"),), False, "failed", "interrupted", ("failed",)),
        ((("e1", "succeeded"),), False, "failed", "interrupted", ("succeeded",)),
        ((("e1", "succeeded"), ("e2", "failed")), False, "failed", "interrupted", ("succeeded", "failed")),
        ((("e1", "succeeded"),), True, "cancelled", "cancelled", ("succeeded",)),
        ((("e1", "pending"),), False, "uncertain", "interrupted_effects", ("uncertain",)),
        ((("e1", "uncertain"),), False, "uncertain", "interrupted_effects", ("uncertain",)),
        (
            (("e1", "succeeded"), ("e2", "pending")),
            False,
            "uncertain",
            "interrupted_effects",
            ("succeeded", "uncertain"),
        ),
        ((("e1", "pending"),), True, "uncertain", "interrupted_effects", ("uncertain",)),
    ],
)
def test_postgres_recovery_matrix(
    effects: tuple[_EffectSpec, ...],
    cancel_requested: bool,
    expected_status: TerminalStatus,
    expected_error: str,
    expected_effect_statuses: tuple[EffectStatus, ...],
) -> None:
    dsn = _test_dsn()
    _reset_test_db(dsn)

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)

        try:
            ids = await _seed_interrupted_task(store, effects, cancel_requested=cancel_requested)

            async with store.worker_guard() as queue:
                await queue.recover()
                await queue.recover()

                assert await queue.claim(execution_seconds=300) is None
            await _verify_recovered_state(
                store,
                ids,
                effects,
                expected_status=expected_status,
                expected_error=expected_error,
            )
        finally:
            await pool.close()

    asyncio.run(_run())

    _verify_effects_table(dsn, effects, expected_effect_statuses)
