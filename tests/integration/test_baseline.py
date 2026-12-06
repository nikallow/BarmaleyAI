import asyncio
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from assistant.application.ports import WorkerQueue
from assistant.domain.delivery import SendResult
from assistant.domain.errors import ConflictError
from assistant.domain.identity import Authorization, RequestKey
from assistant.domain.memory import Embedding, MessageRef, Summary
from assistant.domain.messages import AssistantMessage, TextMessage, Transcript
from assistant.domain.reminders import ReminderDraft
from assistant.domain.tasks import EffectJob, Proposal, TaskOutcome, TurnJob
from assistant.infrastructure.postgres.pool import PostgresPool
from assistant.infrastructure.postgres.store import PostgresStore


def _test_dsn() -> str:
    dsn = os.environ.get("TEST_DATABASE_URL")
    assert dsn is not None, "Set TEST_DATABASE_URL to a disposable PostgreSQL 18 database"
    assert dsn, "TEST_DATABASE_URL must be nonempty"
    return dsn


@pytest.mark.integration
def test_baseline_and_constraints() -> None:
    dsn = _test_dsn()
    migration = (Path(__file__).resolve().parents[2] / "migrations" / "20261206120000_baseline.sql").read_text()
    ddl = migration.split("-- migrate:down", 1)[0]
    schema = f"test_{uuid4().hex}"

    with psycopg.connect(dsn) as conn, conn.transaction(force_rollback=True):
        name = conn.execute("SELECT current_database()").fetchone()
        assert name is not None
        assert name[0].startswith("test_"), "Use a dedicated database named test_*"

        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        conn.execute(sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema)))
        conn.execute(ddl.encode("utf-8"))

        conversation = uuid4()
        conn.execute(
            "INSERT INTO conversations (id, owner_id, title, workspace_id) VALUES (%s, 'o', 't', 'w')",
            (conversation,),
        )

        task = conn.execute(
            """
            INSERT INTO tasks (conversation_id, owner_id, workspace_id, source, kind, text, policy_version,
                workspace_version, queue_expires_at)
            VALUES (%s, 'o', 'w', 'cli', 'turn', 'hello', '1', '1', now() + interval '10 minutes') RETURNING id
            """,
            (conversation,),
        ).fetchone()

        assert task is not None
        conn.execute(
            "UPDATE tasks SET status='failed', error_code='queue_expired', finished_at=clock_timestamp() WHERE id=%s",
            (task[0],),
        )

        with pytest.raises(psycopg.errors.CheckViolation), conn.transaction():
            conn.execute("UPDATE tasks SET status='completed', final_text='x', error_code=NULL WHERE id=%s", (task[0],))
        with pytest.raises(psycopg.errors.CheckViolation), conn.transaction():
            conn.execute("INSERT INTO deliveries (id, destination, text) VALUES (%s, 1, 'x')", (uuid4(),))


@pytest.mark.integration
def test_postgres_store_end_to_end_transactions() -> None:
    dsn = _test_dsn()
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

    async def _run() -> None:
        pool = PostgresPool(dsn)
        await pool.open()
        store = PostgresStore(pool, dsn, telegram_chat_id=42)
        auth = Authorization("ws-1", frozenset({"file.write", "reminder.write"}), "1", "1")

        try:
            task_id = await _submit_turn(store, auth)
            async with store.worker_guard() as queue:
                await queue.recover()
                job = await queue.claim(execution_seconds=300)

                assert isinstance(job, TurnJob)
                assert job.scope.task_id == task_id

                proposal = await _finish_turn(store, job)
                await _verify_history_and_memory(store, job)
                await _verify_confirm_and_remind(store, queue, proposal, auth)
                await _verify_outbox_and_checkpoint(store)
        finally:
            await pool.close()

    asyncio.run(_run())


async def _submit_turn(store: PostgresStore, auth: Authorization) -> int:
    # T01: idempotent conversation creation & conflict on different payload
    req_conv = RequestKey("owner-1", "cli", "conv-1")

    conv = await store.create_conversation(req_conv, title="Main", workspace_id="ws-1")
    conv_replay = await store.create_conversation(req_conv, title="Main", workspace_id="ws-1")

    assert conv_replay.id == conv.id

    with pytest.raises(ConflictError, match="different operation or payload"):
        await store.create_conversation(req_conv, title="Other", workspace_id="ws-1")

    # T01 + T02 + T03: submit, claim, proposal, finish with transcript
    req_sub = RequestKey("owner-1", "telegram", "sub-1")

    task_id = await store.submit(req_sub, conv.id, text="Remind me", authorization=auth, queue_seconds=600)
    assert await store.submit(req_sub, conv.id, text="Remind me", authorization=auth, queue_seconds=600) == task_id
    return task_id


async def _finish_turn(store: PostgresStore, job: TurnJob) -> Proposal:
    # Create proposal during running turn
    proposal = await store.create_proposal(
        job.scope,
        tool_name="create_reminder",
        arguments={"message": "Ping", "when": "2099-01-01T12:00:00+00:00", "timezone": "UTC"},
        preview={"message": "Ping"},
        expires_at=datetime.now(UTC) + timedelta(minutes=10),
    )

    transcript = Transcript((TextMessage("user", "Remind me"), AssistantMessage("Proposed reminder.")))
    status = await store.finish(
        job.scope,
        TaskOutcome("completed", final_text="Proposed reminder.", transcript=transcript, proposal_ids=(proposal.id,)),
    )

    assert status == "completed"
    return proposal


async def _verify_history_and_memory(store: PostgresStore, job: TurnJob) -> None:
    conversation_id = job.scope.conversation_id
    # T08: history snapshot + CAS compaction
    snap = await store.history("owner-1", conversation_id)

    assert snap.last_seq == 2
    assert snap.summary is None

    assert await store.save_summary(
        "owner-1",
        conversation_id,
        Summary(2, "User asked for reminder."),
        expected_history_seq=2,
        expected_summary_seq=0,
    )

    # Stale expected_summary_seq fails CAS
    assert not await store.save_summary(
        "owner-1", conversation_id, Summary(2, "Stale"), expected_history_seq=2, expected_summary_seq=0
    )

    # T01 + T08: explicit remember + pgvector search
    mem_req = RequestKey("owner-1", "cli", "mem-1")

    reserved = await store.reserve_remember(
        mem_req, MessageRef(conversation_id, 1), "conversation", embedding_space="test-space"
    )

    assert reserved == "Remind me"

    emb = Embedding("test-space", (1.0, 0.0, 0.0))

    record = await store.finish_remember(
        mem_req, MessageRef(conversation_id, 1), "conversation", content="Remind me", embedding=emb
    )

    hits = await store.search_memories(job.scope, emb, limit=5)

    assert len(hits) == 1
    assert hits[0].id == record.id


async def _verify_confirm_and_remind(
    store: PostgresStore, queue: WorkerQueue, proposal: Proposal, auth: Authorization
) -> None:
    # T04: confirm proposal -> unique effect task
    req_conf = RequestKey("owner-1", "telegram", "conf-1")

    eff_task_id = await store.confirm(req_conf, proposal.id, authorization=auth, queue_seconds=600)

    assert (
        await store.confirm(
            RequestKey("owner-1", "telegram", "conf-2"), proposal.id, authorization=auth, queue_seconds=600
        )
        == eff_task_id
    )

    eff_job = await queue.claim(execution_seconds=300)

    assert isinstance(eff_job, EffectJob)
    assert eff_job.scope.task_id == eff_task_id

    # T06: create reminder
    future_dt = datetime.now(UTC) + timedelta(hours=1)

    rem_res = await store.create_reminder_with_effect(
        eff_job.scope, proposal.id, ReminderDraft("Ping", future_dt, "UTC")
    )

    assert rem_res.status == "ok"

    reminders = await store.list_reminders("owner-1", limit=10)

    assert len(reminders) == 1
    assert reminders[0].state == "scheduled"

    eff_status = await store.finish(eff_job.scope, TaskOutcome("completed", final_text="Reminder created"))

    assert eff_status == "completed"


async def _verify_outbox_and_checkpoint(store: PostgresStore) -> None:
    # T07: outbox claim & finish
    delivery = await store.claim_delivery()

    assert delivery is not None
    assert delivery.attempt_count == 1

    await store.finish_delivery(delivery, SendResult("sent", external_message_id=999))

    # T09: telegram checkpoint
    gen, offset, _, _ = await store.checkpoint(12345)

    assert offset is None

    await store.advance(12345, gen, 100)
    _, offset2, _, _ = await store.checkpoint(12345)

    assert offset2 == 101

    new_gen = await store.reset_offset(12345, gen)

    assert new_gen != gen
