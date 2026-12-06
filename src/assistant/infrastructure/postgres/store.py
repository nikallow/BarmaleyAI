from collections.abc import AsyncGenerator, Generator, Mapping, Sequence
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID, uuid4
from zoneinfo import ZoneInfo

from pgvector import Vector
from pgvector.psycopg import register_vector_async
from psycopg import AsyncConnection, errors
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import PoolTimeout

from assistant.application.ports import WorkerQueue
from assistant.domain.delivery import TELEGRAM_TEXT_LIMIT, Delivery, SendResult, clip_message
from assistant.domain.errors import AssistantError, ConflictError, FatalExecutionError, PersistenceError
from assistant.domain.identity import Authorization, Channel, Grant, RequestKey, Scope
from assistant.domain.json import Object, encode_json, fingerprint, object_value
from assistant.domain.memory import (
    Embedding,
    HistoryItem,
    HistorySnapshot,
    MemoryHit,
    MemoryRecord,
    MessageRef,
    Summary,
    Visibility,
)
from assistant.domain.reminders import Reminder, ReminderDraft, ReminderState
from assistant.domain.tasks import (
    ApplicationEvent,
    Conversation,
    EffectJob,
    Job,
    Proposal,
    TaskOutcome,
    TaskStatus,
    TaskView,
    TerminalStatus,
    TurnJob,
    format_known_effect_summary,
    reconcile_status,
)
from assistant.domain.tools import EffectIntent, EffectObservation, EffectStatus, KnownEffectStatus, OperationResult
from assistant.infrastructure.postgres import queries
from assistant.infrastructure.postgres.pool import PostgresPool

ADVISORY_LOCK_CLASS_ID = 0x4241524D
ADVISORY_LOCK_OBJ_ID = 0x574F524B


def _map_pg_error(exc: BaseException) -> PersistenceError:
    if isinstance(exc, PoolTimeout):
        return PersistenceError("store_unavailable", "Database connection pool timed out")
    if isinstance(exc, (errors.QueryCanceled, TimeoutError)):
        return PersistenceError("store_unavailable", "Database operation timed out")
    if isinstance(exc, (errors.OperationalError, errors.InterfaceError)):
        return PersistenceError("store_unavailable", "Database connection failed")
    return PersistenceError("store_unavailable", f"Database error: {exc}")


@contextmanager
def _translate_store_errors() -> Generator[None]:
    try:
        yield
    except (PoolTimeout, errors.OperationalError, errors.InterfaceError, errors.QueryCanceled, TimeoutError) as exc:
        raise _map_pg_error(exc) from exc


def _str(row: Mapping[str, object], key: str) -> str:
    val = row[key]
    if not isinstance(val, str):
        msg = f"Expected str for column {key}"
        raise TypeError(msg)

    return val


def _opt_str(row: Mapping[str, object], key: str) -> str | None:
    val = row[key]
    if val is None:
        return None
    if not isinstance(val, str):
        msg = f"Expected str | None for column {key}"
        raise TypeError(msg)

    return val


def _int(row: Mapping[str, object], key: str) -> int:
    val = row[key]
    if isinstance(val, bool) or not isinstance(val, int):
        msg = f"Expected int for column {key}"
        raise TypeError(msg)

    return val


def _bool(row: Mapping[str, object], key: str) -> bool:
    val = row[key]
    if not isinstance(val, bool):
        msg = f"Expected bool for column {key}"
        raise TypeError(msg)

    return val


def _float(row: Mapping[str, object], key: str) -> float:
    val = row[key]
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        msg = f"Expected float for column {key}"
        raise TypeError(msg)

    return float(val)


def _uuid(row: Mapping[str, object], key: str) -> UUID:
    val = row[key]
    if isinstance(val, UUID):
        return val
    if isinstance(val, str):
        return UUID(val)

    msg = f"Expected UUID for column {key}"
    raise TypeError(msg)


def _opt_uuid(row: Mapping[str, object], key: str) -> UUID | None:
    val = row[key]
    if val is None:
        return None
    if isinstance(val, UUID):
        return val
    if isinstance(val, str):
        return UUID(val)

    msg = f"Expected UUID | None for column {key}"
    raise TypeError(msg)


def _dt(row: Mapping[str, object], key: str) -> datetime:
    val = row[key]
    if not isinstance(val, datetime):
        msg = f"Expected datetime for column {key}"
        raise TypeError(msg)

    return val


def _opt_dt(row: Mapping[str, object], key: str) -> datetime | None:
    val = row[key]
    if val is None:
        return None
    if not isinstance(val, datetime):
        msg = f"Expected datetime | None for column {key}"
        raise TypeError(msg)

    return val


def _channel(raw: str) -> Channel:
    if raw == "cli":
        return "cli"
    if raw == "telegram":
        return "telegram"

    msg = f"Invalid channel: {raw}"
    raise ValueError(msg)


def _task_kind(raw: str) -> Literal["turn", "effect"]:
    if raw == "turn":
        return "turn"
    if raw == "effect":
        return "effect"

    msg = f"Invalid task kind: {raw}"
    raise ValueError(msg)


def _task_status(raw: str) -> TaskStatus:
    if raw == "queued":
        return "queued"
    if raw == "running":
        return "running"
    if raw == "completed":
        return "completed"
    if raw == "failed":
        return "failed"
    if raw == "cancelled":
        return "cancelled"
    if raw == "uncertain":
        return "uncertain"

    msg = f"Invalid task status: {raw}"
    raise ValueError(msg)


def _effect_status(raw: str) -> EffectStatus:
    if raw == "pending":
        return "pending"
    if raw == "succeeded":
        return "succeeded"
    if raw == "failed":
        return "failed"
    if raw == "uncertain":
        return "uncertain"

    msg = f"Invalid effect status: {raw}"
    raise ValueError(msg)


def _visibility(raw: str) -> Visibility:
    if raw == "conversation":
        return "conversation"
    if raw == "owner":
        return "owner"

    msg = f"Invalid visibility: {raw}"
    raise ValueError(msg)


def _grants(raw: object) -> frozenset[Grant]:
    if not isinstance(raw, list):
        msg = "Expected grants list"
        raise TypeError(msg)

    result: set[Grant] = set()
    for item in raw:
        if item == "file.write":
            result.add("file.write")
        elif item == "shell.execute":
            result.add("shell.execute")
        elif item == "reminder.write":
            result.add("reminder.write")
        else:
            msg = f"Unknown grant: {item!r}"
            raise ValueError(msg)

    return frozenset(result)


def _conversation_from_row(row: Mapping[str, object]) -> Conversation:
    return Conversation(
        id=_uuid(row, "id"),
        owner_id=_str(row, "owner_id"),
        title=_str(row, "title"),
        workspace_id=_str(row, "workspace_id"),
        last_seq=_int(row, "last_seq"),
        created_at=_dt(row, "created_at"),
    )


def _task_view_from_row(row: Mapping[str, object], *, known_effects: tuple[str, ...] = ()) -> TaskView:
    return TaskView(
        id=_int(row, "id"),
        owner_id=_str(row, "owner_id"),
        conversation_id=_uuid(row, "conversation_id"),
        source=_channel(_str(row, "source")),
        kind=_task_kind(_str(row, "kind")),
        status=_task_status(_str(row, "status")),
        queue_expires_at=_dt(row, "queue_expires_at"),
        execution_deadline_at=_opt_dt(row, "execution_deadline_at"),
        cancel_requested=_bool(row, "cancel_requested"),
        final_text=_opt_str(row, "final_text"),
        error_code=_opt_str(row, "error_code"),
        known_effects=known_effects,
    )


def _proposal_from_row(row: Mapping[str, object]) -> Proposal:
    return Proposal(
        id=_uuid(row, "id"),
        origin_task_id=_int(row, "origin_task_id"),
        conversation_id=_uuid(row, "conversation_id"),
        owner_id=_str(row, "owner_id"),
        tool_name=_str(row, "tool_name"),
        arguments_json=encode_json(object_value(row["arguments"])),
        preview_json=encode_json(object_value(row["preview"])),
        authorization=Authorization(
            workspace_id=_str(row, "workspace_id"),
            grants=_grants(row["grants"]),
            policy_version=_str(row, "policy_version"),
            workspace_version=_str(row, "workspace_version"),
        ),
        expires_at=_dt(row, "expires_at"),
    )


def _history_item_from_row(row: Mapping[str, object]) -> HistoryItem:
    raw_kind = _str(row, "kind")
    kind: Literal["message", "event"] = "message" if raw_kind == "message" else "event"

    return HistoryItem(
        seq=_int(row, "seq"),
        task_id=_int(row, "task_id"),
        kind=kind,
        data=object_value(row["data"]),
    )


def _reminder_from_row(row: Mapping[str, object]) -> Reminder:
    status = _str(row, "status")
    delivery_status = _opt_str(row, "delivery_status")
    state: ReminderState
    if status == "scheduled":
        state = "scheduled"
    elif status == "cancelled":
        state = "cancelled"
    elif delivery_status == "sent":
        state = "delivered"
    elif delivery_status == "failed":
        state = "failed"
    elif delivery_status == "uncertain":
        state = "uncertain"
    else:
        state = "delivering"

    return Reminder(
        id=_uuid(row, "id"),
        message=_str(row, "message"),
        scheduled_at=_dt(row, "scheduled_at"),
        timezone=_str(row, "timezone"),
        state=state,
    )


async def _replay_request(conn: AsyncConnection[DictRow], request: RequestKey, operation: str) -> DictRow | None:
    row = await (
        await conn.execute(
            queries.READ_REQUEST,
            {"owner_id": request.owner_id, "channel": request.channel, "request_key": request.key},
        )
    ).fetchone()

    if row is not None and _str(row, "operation") != operation:
        msg = "request_conflict"
        raise ConflictError(msg, "Request key was already used for a different operation")

    return row


def _recorded_request_result(row: DictRow) -> Object:
    if _str(row, "status") != "completed" or not isinstance(row["result"], dict):
        msg = "request_incomplete"
        raise ConflictError(msg, "Request has no confirmed result")

    return object_value(row["result"])


def _verify_fingerprint(row: DictRow, expected: str) -> None:
    if _str(row, "payload_fingerprint") != expected:
        msg = "request_conflict"
        raise ConflictError(msg, "Request key was already used for a different payload")


def _submit_fingerprint(conversation_id: UUID, text: str, authorization: Authorization) -> str:
    return fingerprint(
        {
            "conversation_id": str(conversation_id),
            "text": text,
            "workspace_id": authorization.workspace_id,
            "grants": [*sorted(authorization.grants)],
            "policy_version": authorization.policy_version,
            "workspace_version": authorization.workspace_version,
        }
    )


def _remember_fingerprint(source: MessageRef, visibility: Visibility, embedding_space: str) -> str:
    return fingerprint(
        {
            "conversation_id": str(source.conversation_id),
            "seq": source.seq,
            "visibility": visibility,
            "embedding_space": embedding_space,
        }
    )


async def _reserve_or_load_request(
    conn: AsyncConnection[DictRow],
    request: RequestKey,
    *,
    operation: str,
    payload_fingerprint: str,
) -> tuple[bool, str, Object | None]:
    params = {
        "owner_id": request.owner_id,
        "channel": request.channel,
        "request_key": request.key,
        "operation": operation,
        "fingerprint": payload_fingerprint,
    }

    inserted = await (await conn.execute(queries.RESERVE_REQUEST, params)).fetchone()
    row = await (await conn.execute(queries.LOCK_REQUEST, params)).fetchone()

    if row is None:
        msg = "store_unavailable"
        raise PersistenceError(msg, "Failed to lock incoming request row")
    if inserted is not None:
        return True, "reserved", None
    if _str(row, "operation") != operation or _str(row, "payload_fingerprint") != payload_fingerprint:
        msg = "request_conflict"
        raise ConflictError(msg, "Request key was already used for a different operation or payload")

    status = _str(row, "status")
    raw_result = row["result"]
    result = object_value(raw_result) if raw_result is not None else None
    return False, status, result


async def _finish_request(
    conn: AsyncConnection[DictRow],
    request: RequestKey,
    *,
    status: Literal["completed", "uncertain"],
    result: Object,
) -> None:
    updated = await (
        await conn.execute(
            queries.FINISH_REQUEST,
            {
                "owner_id": request.owner_id,
                "channel": request.channel,
                "request_key": request.key,
                "status": status,
                "result": Jsonb(result),
            },
        )
    ).fetchone()

    if updated is None:
        msg = "request_conflict"
        raise ConflictError(msg, "Incoming request was not in reserved state")


async def _append_history_items(
    conn: AsyncConnection[DictRow],
    *,
    owner_id: str,
    conversation_id: UUID,
    task_id: int,
    entries: Sequence[tuple[Literal["message", "event"], Object]],
) -> int:
    if not entries:
        return 0

    row = await (
        await conn.execute(
            queries.APPEND_HISTORY,
            {"conversation_id": conversation_id, "owner_id": owner_id, "count": len(entries)},
        )
    ).fetchone()

    if row is None:
        msg = "conversation_not_found"
        raise ConflictError(msg, "Conversation does not exist for owner")

    end_seq = _int(row, "last_seq")
    start_seq = end_seq - len(entries) + 1

    for offset, (kind, data) in enumerate(entries):
        await conn.execute(
            """
            INSERT INTO history_items (conversation_id, seq, task_id, kind, data)
            VALUES (%(conversation_id)s, %(seq)s, %(task_id)s, %(kind)s, %(data)s)
            """,
            {
                "conversation_id": conversation_id,
                "seq": start_seq + offset,
                "task_id": task_id,
                "kind": kind,
                "data": Jsonb(data),
            },
        )

    return end_seq


async def _enqueue_task_delivery(
    conn: AsyncConnection[DictRow],
    *,
    task_id: int,
    destination: int,
    text: str,
    buttons: Sequence[Object] = (),
) -> None:
    footer = f"\n\n/status {task_id} · Full result in CLI"
    clean_text = clip_message(text, TELEGRAM_TEXT_LIMIT - len(footer)) + footer

    await conn.execute(
        """
        INSERT INTO deliveries (id, task_id, destination, text, buttons)
        VALUES (%(id)s, %(task_id)s, %(destination)s, %(text)s, %(buttons)s)
        ON CONFLICT (task_id) DO NOTHING
        """,
        {
            "id": uuid4(),
            "task_id": task_id,
            "destination": destination,
            "text": clean_text,
            "buttons": Jsonb(list(buttons)),
        },
    )


def _known_effect_status(raw: str) -> Literal["succeeded", "failed"]:
    if raw == "succeeded":
        return "succeeded"
    if raw == "failed":
        return "failed"

    msg = f"Expected known effect status, got: {raw}"
    raise ValueError(msg)


def _known_effect_summaries(known_rows: Sequence[Mapping[str, object]]) -> tuple[str, ...]:
    return tuple(
        format_known_effect_summary(
            _str(eff, "tool_name"),
            _known_effect_status(_str(eff, "status")),
            object_value(eff["result"]),
        )
        for eff in known_rows
    )


def _known_effect_entries(
    known_rows: Sequence[Mapping[str, object]],
    *,
    proposal_id: UUID | None = None,
    worker_events: Sequence[ApplicationEvent] = (),
    recovered: bool = False,
) -> tuple[list[tuple[Literal["message", "event"], Object]], list[str], set[int]]:
    worker_by_key: dict[str, tuple[int, ApplicationEvent]] = {}
    for idx, event in enumerate(worker_events):
        if event.name == "effect_result" and isinstance(pid := event.data.get("proposal_id"), str):
            worker_by_key[pid] = (idx, event)

    entries: list[tuple[Literal["message", "event"], Object]] = []
    summaries: list[str] = []
    consumed: set[int] = set()
    proposal_str = str(proposal_id) if proposal_id is not None else None

    for eff in known_rows:
        eff_status = _known_effect_status(_str(eff, "status"))
        tool_name = _str(eff, "tool_name")
        invocation_key = _str(eff, "invocation_key")
        eff_result = object_value(eff["result"])

        data: Object = {
            "name": "effect_result",
            "effect_id": str(_uuid(eff, "id")),
            "tool_name": tool_name,
            "effect": eff_status,
            "result": eff_result,
        }
        if proposal_str is not None and invocation_key == proposal_str:
            data["proposal_id"] = proposal_str
        if (matched := worker_by_key.get(invocation_key)) is not None:
            idx, worker_event = matched
            consumed.add(idx)
            if isinstance(cleanup := worker_event.data.get("cleanup"), str):
                data["cleanup"] = cleanup
            if "proposal_id" not in data and isinstance(matched_pid := worker_event.data.get("proposal_id"), str):
                data["proposal_id"] = matched_pid
        if recovered:
            data["recovered"] = True

        entries.append(("event", data))
        summaries.append(format_known_effect_summary(tool_name, eff_status, eff_result))

    return entries, summaries, consumed


def _format_terminal_delivery(
    task_id: int,
    status: TerminalStatus,
    error_code: str | None,
    known_summaries: Sequence[str],
    *,
    recovered: bool = False,
) -> str:
    base = (
        f"Task {task_id} ended with status {status} ({error_code}) after restart."
        if recovered
        else f"Task {task_id} finished with status {status} ({error_code})."
    )
    if status == "uncertain":
        base += "\nWarning: External actions may have occurred. Check their outcome before repeating the request."
    if known_summaries:
        base += "\nKnown effects: " + ", ".join(known_summaries)

    return base


async def _load_known_effects(conn: AsyncConnection[DictRow], task_id: int) -> list[DictRow]:
    return await (await conn.execute(queries.KNOWN_EFFECTS, {"task_id": task_id})).fetchall()


async def _expire_queued_tasks(conn: AsyncConnection[DictRow], *, telegram_chat_id: int | None) -> None:
    expired_rows = await (await conn.execute(queries.EXPIRE_QUEUED)).fetchall()

    for exp_row in expired_rows:
        exp_id = _int(exp_row, "id")
        updated = await (await conn.execute(queries.EXPIRE_TASK, {"task_id": exp_id})).fetchone()

        if updated is None:
            continue

        await _append_history_items(
            conn,
            owner_id=_str(exp_row, "owner_id"),
            conversation_id=_uuid(exp_row, "conversation_id"),
            task_id=exp_id,
            entries=[("event", {"name": "task_expired", "error_code": "queue_expired"})],
        )

        if _channel(_str(exp_row, "source")) == "telegram" and telegram_chat_id is not None:
            await _enqueue_task_delivery(
                conn,
                task_id=exp_id,
                destination=telegram_chat_id,
                text=f"Task {exp_id}: failed (queue_expired)\nExpired while waiting in the queue.",
            )


class _PostgresWorkerQueue:
    def __init__(self, conn: AsyncConnection[DictRow], *, telegram_chat_id: int | None) -> None:
        self._conn = conn
        self._telegram_chat_id = telegram_chat_id

    async def check_ownership(self) -> None:
        try:
            row = await (
                await self._conn.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1 FROM pg_locks
                        WHERE locktype = 'advisory'
                          AND classid = %(class_id)s
                          AND objid = %(obj_id)s
                          AND objsubid = 2
                          AND pid = pg_backend_pid()
                          AND granted
                    ) AS held
                    """,
                    {"class_id": ADVISORY_LOCK_CLASS_ID, "obj_id": ADVISORY_LOCK_OBJ_ID},
                )
            ).fetchone()
        except (errors.OperationalError, errors.QueryCanceled, TimeoutError) as exc:
            msg = "worker_ownership_lost"
            raise FatalExecutionError(msg, f"Lost worker advisory lock connection: {exc}") from exc

        if row is None or not _bool(row, "held"):
            msg = "worker_ownership_lost"
            raise FatalExecutionError(msg, "Worker advisory lock is no longer held")

    async def recover(self) -> None:
        await self.check_ownership()

        with _translate_store_errors():
            async with self._conn.transaction():
                running_rows = await (
                    await self._conn.execute("SELECT * FROM tasks WHERE status = 'running' ORDER BY id FOR UPDATE")
                ).fetchall()

                if not running_rows:
                    return

                await self._conn.execute(queries.RECOVER_PENDING_EFFECTS)
                for row in running_rows:
                    await self._recover_running_task(row)

    async def _recover_running_task(self, row: Mapping[str, object]) -> None:
        task_id = _int(row, "id")
        owner_id = _str(row, "owner_id")
        conv_id = _uuid(row, "conversation_id")
        source = _channel(_str(row, "source"))
        cancel_req = _bool(row, "cancel_requested")

        status = await _reconcile_task_outcome(self._conn, task_id, "failed", cancel_req)
        if status == "uncertain":
            error_code = "interrupted_effects"
        elif status == "cancelled":
            error_code = "cancelled"
        else:
            error_code = "interrupted"

        known_rows = await _load_known_effects(self._conn, task_id)
        entries, known_summaries, _ = _known_effect_entries(
            known_rows, proposal_id=_opt_uuid(row, "proposal_id"), recovered=True
        )
        entries.append(("event", {"name": "task_recovered", "status": status, "error_code": error_code}))

        await _append_history_items(
            self._conn,
            owner_id=owner_id,
            conversation_id=conv_id,
            task_id=task_id,
            entries=entries,
        )

        await self._conn.execute(
            queries.FINISH_TASK,
            {
                "task_id": task_id,
                "status": status,
                "final_text": None,
                "error_code": error_code,
                "cancel_requested": cancel_req,
            },
        )

        if source == "telegram" and self._telegram_chat_id is not None:
            delivery_text = _format_terminal_delivery(task_id, status, error_code, known_summaries, recovered=True)
            await _enqueue_task_delivery(
                self._conn,
                task_id=task_id,
                destination=self._telegram_chat_id,
                text=delivery_text,
            )

    async def expire_queued(self) -> None:
        await self.check_ownership()

        with _translate_store_errors():
            async with self._conn.transaction():
                await _expire_queued_tasks(self._conn, telegram_chat_id=self._telegram_chat_id)

    async def claim(self, *, execution_seconds: float) -> Job | None:
        await self.check_ownership()

        with _translate_store_errors():
            async with self._conn.transaction():
                await _expire_queued_tasks(self._conn, telegram_chat_id=self._telegram_chat_id)

                next_row = await (await self._conn.execute(queries.LOCK_NEXT_TASK)).fetchone()

                if next_row is None:
                    return None

                next_id = _int(next_row, "id")
                claimed = await (
                    await self._conn.execute(
                        queries.CLAIM,
                        {"task_id": next_id, "seconds": execution_seconds},
                    )
                ).fetchone()

                if claimed is None:
                    return None

                scope = Scope(
                    owner_id=_str(claimed, "owner_id"),
                    conversation_id=_uuid(claimed, "conversation_id"),
                    task_id=_int(claimed, "id"),
                    authorization=Authorization(
                        workspace_id=_str(claimed, "workspace_id"),
                        grants=_grants(claimed["grants"]),
                        policy_version=_str(claimed, "policy_version"),
                        workspace_version=_str(claimed, "workspace_version"),
                    ),
                )
                source = _channel(_str(claimed, "source"))
                deadline_at = _dt(claimed, "execution_deadline_at")
                kind = _task_kind(_str(claimed, "kind"))

                if kind == "turn":
                    return TurnJob(
                        scope=scope, source=source, text=_str(claimed, "text"), execution_deadline_at=deadline_at
                    )

                prop_id = _uuid(claimed, "proposal_id")
                prop_row = await (
                    await self._conn.execute(
                        """
                        SELECT p.*, c.workspace_id
                        FROM proposals p
                        JOIN conversations c ON c.id = p.conversation_id
                        WHERE p.id = %(id)s
                        """,
                        {"id": prop_id},
                    )
                ).fetchone()

                if prop_row is None:
                    msg = "proposal_not_found"
                    raise ConflictError(msg, f"Proposal {prop_id} missing for effect task {scope.task_id}")

                return EffectJob(
                    scope=scope,
                    source=source,
                    proposal=_proposal_from_row(prop_row),
                    execution_deadline_at=deadline_at,
                )


async def _append_completed_turn(
    conn: AsyncConnection[DictRow], scope: Scope, outcome: TaskOutcome, *, user_text: str
) -> list[Object]:
    delivery_buttons: list[Object] = []
    if outcome.transcript is None:
        msg = "missing_transcript"
        raise ConflictError(msg, "Completed turn requires a transcript")

    first_msg = outcome.transcript.messages[0].to_json()
    if first_msg.get("content") != user_text:
        msg = "transcript_mismatch"
        raise ConflictError(msg, "Transcript user message differs from task")

    if outcome.proposal_ids:
        prop_rows = await (
            await conn.execute(
                """
                    SELECT id, tool_name FROM proposals
                    WHERE id = ANY(%(ids)s)
                      AND origin_task_id = %(task_id)s
                      AND conversation_id = %(conversation_id)s
                      AND owner_id = %(owner_id)s
                    """,
                {
                    "ids": list(outcome.proposal_ids),
                    "task_id": scope.task_id,
                    "conversation_id": scope.conversation_id,
                    "owner_id": scope.owner_id,
                },
            )
        ).fetchall()

        if len(prop_rows) != len(set(outcome.proposal_ids)):
            msg = "proposal_mismatch"
            raise ConflictError(msg, "Proposal IDs do not belong to this turn")

        for prow in prop_rows:
            pid = str(_uuid(prow, "id"))
            tool = _str(prow, "tool_name")
            delivery_buttons.append({"text": f"Review {tool}", "callback_data": f"review:{pid}"})

    entries: list[tuple[Literal["message", "event"], Object]] = [
        ("message", msg.to_json()) for msg in outcome.transcript.messages
    ]
    await _append_history_items(
        conn,
        owner_id=scope.owner_id,
        conversation_id=scope.conversation_id,
        task_id=scope.task_id,
        entries=entries,
    )

    return delivery_buttons


async def _reconcile_task_outcome(
    conn: AsyncConnection[DictRow], task_id: int, proposed: TerminalStatus, cancel_requested: bool
) -> TerminalStatus:
    row = await (await conn.execute(queries.UNRESOLVED_EFFECTS, {"task_id": task_id})).fetchone()
    return reconcile_status(
        proposed=proposed,
        cancel_requested=cancel_requested,
        unresolved_effect=row is not None and _bool(row, "exists"),
    )


def _extra_task_events(
    worker_events: Sequence[ApplicationEvent],
    consumed: set[int],
    status: TerminalStatus,
    error_code: str | None,
) -> list[tuple[Literal["message", "event"], Object]]:
    events: list[tuple[Literal["message", "event"], Object]] = [
        ("event", {"name": event.name, **event.data}) for idx, event in enumerate(worker_events) if idx not in consumed
    ]
    task_event_name = f"task_{status}"
    if status != "completed" and not any(data.get("name") == task_event_name for _, data in events):
        events.append(("event", {"name": task_event_name, "error_code": error_code}))

    return events


class PostgresStore:
    """PostgreSQL adapter shared by the application, agent and tool ports."""

    def __init__(
        self,
        pool: PostgresPool,
        database_url: str,
        *,
        telegram_chat_id: int | None = None,
    ) -> None:
        self._pool = pool
        self._database_url = database_url
        self._telegram_chat_id = telegram_chat_id

    # --- ServiceStore ---

    async def create_conversation(self, request: RequestKey, *, title: str, workspace_id: str) -> Conversation:
        fp = fingerprint({"title": title, "workspace_id": workspace_id})

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                created, status, result = await _reserve_or_load_request(
                    conn, request, operation="create_conversation", payload_fingerprint=fp
                )

                if not created:
                    conv_id_val = result.get("conversation_id") if result is not None else None
                    if status != "completed" or not isinstance(conv_id_val, str):
                        msg = "request_incomplete"
                        raise ConflictError(msg, "Conversation creation is not completed")

                    existing = await (
                        await conn.execute(
                            "SELECT * FROM conversations WHERE id = %(id)s AND owner_id = %(owner_id)s",
                            {"id": UUID(conv_id_val), "owner_id": request.owner_id},
                        )
                    ).fetchone()

                    if existing is None:
                        msg = "conversation_not_found"
                        raise ConflictError(msg, "Recorded conversation no longer exists")

                    return _conversation_from_row(existing)

                conv_id = uuid4()
                row = await (
                    await conn.execute(
                        """
                        INSERT INTO conversations (id, owner_id, title, workspace_id)
                        VALUES (%(id)s, %(owner_id)s, %(title)s, %(workspace_id)s)
                        RETURNING *
                        """,
                        {
                            "id": conv_id,
                            "owner_id": request.owner_id,
                            "title": title,
                            "workspace_id": workspace_id,
                        },
                    )
                ).fetchone()

                if row is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Failed to create conversation")

                await _finish_request(conn, request, status="completed", result={"conversation_id": str(conv_id)})

                return _conversation_from_row(row)

    async def list_conversations(self, owner_id: str) -> tuple[Conversation, ...]:
        with _translate_store_errors():
            async with self._pool.connection() as conn:
                rows = await (
                    await conn.execute(
                        """
                        SELECT * FROM conversations
                        WHERE owner_id = %(owner_id)s
                        ORDER BY created_at DESC, id
                        """,
                        {"owner_id": owner_id},
                    )
                ).fetchall()

                return tuple(_conversation_from_row(row) for row in rows)

    async def replay_conversation(self, request: RequestKey, *, title: str) -> Conversation | None:
        with _translate_store_errors():
            async with self._pool.connection() as conn:
                recorded = await _replay_request(conn, request, "create_conversation")
                if recorded is None:
                    return None

                result = _recorded_request_result(recorded)
                row = await (
                    await conn.execute(
                        "SELECT * FROM conversations WHERE id = %(id)s AND owner_id = %(owner_id)s",
                        {"id": _uuid(result, "conversation_id"), "owner_id": request.owner_id},
                    )
                ).fetchone()

                if row is None:
                    msg = "store_inconsistent"
                    raise PersistenceError(msg, "Recorded conversation is missing")

                conversation = _conversation_from_row(row)
                if conversation.title != title:
                    msg = "request_conflict"
                    raise ConflictError(msg, "Request key was already used for a different payload")

                _verify_fingerprint(recorded, fingerprint({"title": title, "workspace_id": conversation.workspace_id}))

                return conversation

    async def replay_submit(self, request: RequestKey, *, text: str) -> int | None:
        with _translate_store_errors():
            async with self._pool.connection() as conn:
                recorded = await _replay_request(conn, request, "submit")
                if recorded is None:
                    return None

                result = _recorded_request_result(recorded)
                task_id = _int(result, "task_id")
                row = await (
                    await conn.execute(
                        """SELECT * FROM tasks WHERE id = %(id)s AND owner_id = %(owner_id)s
                        AND source = %(channel)s AND kind = 'turn'""",
                        {"id": task_id, "owner_id": request.owner_id, "channel": request.channel},
                    )
                ).fetchone()

                if row is None:
                    msg = "store_inconsistent"
                    raise PersistenceError(msg, "Recorded Turn is missing")
                if _str(row, "text") != text:
                    msg = "request_conflict"
                    raise ConflictError(msg, "Request key was already used for a different Turn text")

                authorization = Authorization(
                    workspace_id=_str(row, "workspace_id"),
                    grants=_grants(row["grants"]),
                    policy_version=_str(row, "policy_version"),
                    workspace_version=_str(row, "workspace_version"),
                )
                _verify_fingerprint(recorded, _submit_fingerprint(_uuid(row, "conversation_id"), text, authorization))

                return task_id

    async def submit(
        self,
        request: RequestKey,
        conversation_id: UUID,
        *,
        text: str,
        authorization: Authorization,
        queue_seconds: float,
    ) -> int:
        fp = _submit_fingerprint(conversation_id, text, authorization)

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                created, status, result = await _reserve_or_load_request(
                    conn, request, operation="submit", payload_fingerprint=fp
                )

                if not created:
                    task_id_val = result.get("task_id") if result is not None else None
                    if status != "completed" or isinstance(task_id_val, bool) or not isinstance(task_id_val, int):
                        msg = "request_incomplete"
                        raise ConflictError(msg, "Task submission is not completed")

                    return task_id_val

                conv = await (
                    await conn.execute(
                        """
                            SELECT id, workspace_id FROM conversations
                            WHERE id = %(id)s AND owner_id = %(owner_id)s
                            FOR NO KEY UPDATE
                            """,
                        {"id": conversation_id, "owner_id": request.owner_id},
                    )
                ).fetchone()
                if conv is None:
                    msg = "conversation_not_found"
                    raise AssistantError(msg, "Conversation not found")
                if _str(conv, "workspace_id") != authorization.workspace_id:
                    msg = "workspace_mismatch"
                    raise ConflictError(msg, "Conversation belongs to a different workspace")

                row = await (
                    await conn.execute(
                        """
                            INSERT INTO tasks (
                                conversation_id, owner_id, workspace_id, source, kind, text,
                                grants, policy_version, workspace_version, queue_expires_at
                            )
                            VALUES (
                                %(conversation_id)s, %(owner_id)s, %(workspace_id)s, %(source)s, 'turn', %(text)s,
                                %(grants)s, %(policy_version)s, %(workspace_version)s,
                                clock_timestamp() + %(seconds)s * INTERVAL '1 second'
                            )
                            RETURNING id
                            """,
                        {
                            "conversation_id": conversation_id,
                            "owner_id": request.owner_id,
                            "workspace_id": authorization.workspace_id,
                            "source": request.channel,
                            "text": text,
                            "grants": sorted(authorization.grants),
                            "policy_version": authorization.policy_version,
                            "workspace_version": authorization.workspace_version,
                            "seconds": queue_seconds,
                        },
                    )
                ).fetchone()

                if row is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Failed to insert task")

                task_id = _int(row, "id")
                await _finish_request(conn, request, status="completed", result={"task_id": task_id})

                return task_id

    async def task(self, owner_id: str, task_id: int) -> TaskView:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")

                row = await (
                    await conn.execute(
                        "SELECT * FROM tasks WHERE id = %(task_id)s AND owner_id = %(owner_id)s",
                        {"task_id": task_id, "owner_id": owner_id},
                    )
                ).fetchone()
                if row is None:
                    msg = "task_not_found"
                    raise AssistantError(msg, f"Task {task_id} not found")

                known_rows = await _load_known_effects(conn, task_id)
                return _task_view_from_row(row, known_effects=_known_effect_summaries(known_rows))

    async def history_page(
        self, owner_id: str, conversation_id: UUID, *, after_seq: int, limit: int
    ) -> tuple[HistoryItem, ...]:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn:
                async with raw_conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        "SELECT id FROM conversations WHERE id = %(id)s AND owner_id = %(owner_id)s",
                        {"id": conversation_id, "owner_id": owner_id},
                    )
                    if await cur.fetchone() is None:
                        msg = "conversation_not_found"
                        raise AssistantError(msg, "Conversation not found")

                    await cur.execute(
                        """
                        SELECT seq, task_id, kind, data FROM history_items
                        WHERE conversation_id = %(conversation_id)s AND seq > %(after_seq)s
                        ORDER BY seq ASC LIMIT %(limit)s
                        """,
                        {"conversation_id": conversation_id, "after_seq": after_seq, "limit": limit},
                    )
                    rows = await cur.fetchall()

                return tuple(_history_item_from_row(row) for row in rows)

    async def cancel(self, request: RequestKey, task_id: int) -> TaskView:
        fp = fingerprint({"task_id": task_id})

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                created, status, _ = await _reserve_or_load_request(
                    conn, request, operation="cancel", payload_fingerprint=fp
                )

                row = await (
                    await conn.execute(
                        queries.LOCK_TASK,
                        {"task_id": task_id, "owner_id": request.owner_id},
                    )
                ).fetchone()

                if row is None:
                    msg = "task_not_found"
                    raise AssistantError(msg, f"Task {task_id} not found")

                if not created:
                    if status != "completed":
                        msg = "request_incomplete"
                        raise ConflictError(msg, "Cancel request is not completed")
                    known_rows = await _load_known_effects(conn, task_id)
                    return _task_view_from_row(row, known_effects=_known_effect_summaries(known_rows))

                current_status = _task_status(_str(row, "status"))
                if current_status == "queued":
                    updated = await (
                        await conn.execute(
                            queries.CANCEL_QUEUED,
                            {"task_id": task_id, "owner_id": request.owner_id},
                        )
                    ).fetchone()

                    if updated is not None:
                        await _append_history_items(
                            conn,
                            owner_id=request.owner_id,
                            conversation_id=_uuid(row, "conversation_id"),
                            task_id=task_id,
                            entries=[("event", {"name": "task_cancelled", "error_code": "cancelled"})],
                        )

                        if _channel(_str(row, "source")) == "telegram" and self._telegram_chat_id is not None:
                            await _enqueue_task_delivery(
                                conn,
                                task_id=task_id,
                                destination=self._telegram_chat_id,
                                text=f"Task {task_id}: cancelled\nCancelled before execution.",
                            )
                elif current_status == "running":
                    await conn.execute(
                        queries.REQUEST_CANCEL,
                        {"task_id": task_id, "owner_id": request.owner_id},
                    )

                refreshed = await (
                    await conn.execute(
                        "SELECT * FROM tasks WHERE id = %(task_id)s AND owner_id = %(owner_id)s",
                        {"task_id": task_id, "owner_id": request.owner_id},
                    )
                ).fetchone()

                if refreshed is None:
                    msg = "task_not_found"
                    raise AssistantError(msg, f"Task {task_id} not found")

                known_rows = await _load_known_effects(conn, task_id)
                view = _task_view_from_row(refreshed, known_effects=_known_effect_summaries(known_rows))
                await _finish_request(
                    conn, request, status="completed", result={"task_id": task_id, "status": view.status}
                )

                return view

    async def proposal(self, owner_id: str, proposal_id: UUID) -> Proposal:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn:
                async with raw_conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        """
                        SELECT p.*, c.workspace_id
                        FROM proposals p
                        JOIN conversations c ON c.id = p.conversation_id
                        WHERE p.id = %(id)s AND p.owner_id = %(owner_id)s
                        """,
                        {"id": proposal_id, "owner_id": owner_id},
                    )
                    row = await cur.fetchone()

                if row is None:
                    msg = "proposal_not_found"
                    raise AssistantError(msg, f"Proposal {proposal_id} not found")

                return _proposal_from_row(row)

    async def confirm(
        self,
        request: RequestKey,
        proposal_id: UUID,
        *,
        authorization: Authorization,
        queue_seconds: float,
    ) -> int:
        fp = fingerprint({"proposal_id": str(proposal_id)})

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                created, status, result = await _reserve_or_load_request(
                    conn, request, operation="confirm", payload_fingerprint=fp
                )

                if not created:
                    task_id_val = result.get("task_id") if result is not None else None
                    if status != "completed" or isinstance(task_id_val, bool) or not isinstance(task_id_val, int):
                        msg = "request_incomplete"
                        raise ConflictError(msg, "Confirmation request is not completed")

                    return task_id_val

                origin = await (
                    await conn.execute(
                        queries.LOCK_PROPOSAL_ORIGIN,
                        {"proposal_id": proposal_id, "owner_id": request.owner_id},
                    )
                ).fetchone()

                if origin is None:
                    msg = "proposal_not_found"
                    raise AssistantError(msg, f"Proposal {proposal_id} not found")

                existing_effect = await (
                    await conn.execute(
                        "SELECT id FROM tasks WHERE proposal_id = %(proposal_id)s",
                        {"proposal_id": proposal_id},
                    )
                ).fetchone()

                if existing_effect is not None:
                    existing_id = _int(existing_effect, "id")
                    await _finish_request(conn, request, status="completed", result={"task_id": existing_id})

                    return existing_id

                if _task_status(_str(origin, "status")) != "completed":
                    msg = "proposal_not_confirmed"
                    raise ConflictError(msg, "Origin turn did not complete")

                now_row = await (await conn.execute("SELECT clock_timestamp() AS now_ts")).fetchone()
                if now_row is None or _dt(origin, "expires_at") <= _dt(now_row, "now_ts"):
                    msg = "proposal_expired"
                    raise ConflictError(msg, "Proposal has expired")

                if (
                    _str(origin, "workspace_id") != authorization.workspace_id
                    or _str(origin, "proposal_policy_version") != authorization.policy_version
                    or _str(origin, "proposal_workspace_version") != authorization.workspace_version
                ):
                    msg = "authorization_changed"
                    raise ConflictError(msg, "Proposal authorization is no longer current")

                proposal_grants = _grants(origin["proposal_grants"])
                if not proposal_grants.issubset(authorization.grants):
                    msg = "authorization_changed"
                    raise ConflictError(msg, "Required grants are no longer permitted")

                conv_id = _uuid(origin, "conversation_id")
                effect_row = await (
                    await conn.execute(
                        """
                            INSERT INTO tasks (
                                conversation_id, owner_id, workspace_id, source, kind, proposal_id,
                                grants, policy_version, workspace_version, queue_expires_at
                            )
                            VALUES (
                                %(conversation_id)s, %(owner_id)s, %(workspace_id)s, %(source)s, 'effect',
                                %(proposal_id)s, %(grants)s, %(policy_version)s, %(workspace_version)s,
                                clock_timestamp() + %(seconds)s * INTERVAL '1 second'
                            )
                            RETURNING id
                            """,
                        {
                            "conversation_id": conv_id,
                            "owner_id": request.owner_id,
                            "workspace_id": authorization.workspace_id,
                            "source": request.channel,
                            "proposal_id": proposal_id,
                            "grants": sorted(proposal_grants),
                            "policy_version": authorization.policy_version,
                            "workspace_version": authorization.workspace_version,
                            "seconds": queue_seconds,
                        },
                    )
                ).fetchone()

                if effect_row is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Failed to create effect task")

                effect_task_id = _int(effect_row, "id")
                await _append_history_items(
                    conn,
                    owner_id=request.owner_id,
                    conversation_id=conv_id,
                    task_id=effect_task_id,
                    entries=[
                        (
                            "event",
                            {
                                "name": "confirmed",
                                "proposal_id": str(proposal_id),
                                "tool_name": _str(origin, "tool_name"),
                            },
                        ),
                    ],
                )

                await _finish_request(conn, request, status="completed", result={"task_id": effect_task_id})

                return effect_task_id

    # --- MemoryStore ---

    async def replay_remember(self, request: RequestKey, *, seq: int, visibility: Visibility) -> MemoryRecord | None:
        with _translate_store_errors():
            async with self._pool.connection() as conn:
                recorded = await _replay_request(conn, request, "remember")
                if recorded is None:
                    return None

                match _str(recorded, "status"):
                    case "reserved":
                        msg = "remember_in_progress"
                        raise ConflictError(msg, "The previous memory request has no confirmed result")
                    case "uncertain":
                        msg = "remember_uncertain"
                        raise ConflictError(msg, "The previous memory request had an uncertain result")

                result = _recorded_request_result(recorded)
                if "memory_id" not in result:
                    msg = "remember_failed"
                    raise AssistantError(msg, "The previous memory request failed")

                row = await (
                    await conn.execute(
                        """SELECT m.* FROM memories m JOIN conversations c ON c.id = m.source_conversation_id
                        WHERE m.id = %(id)s AND c.owner_id = %(owner_id)s""",
                        {"id": _uuid(result, "memory_id"), "owner_id": request.owner_id},
                    )
                ).fetchone()

                if row is None:
                    msg = "store_inconsistent"
                    raise PersistenceError(msg, "Recorded memory is missing")

                record = self._memory_from_row(row)
                if record.source.seq != seq or record.visibility != visibility:
                    msg = "request_conflict"
                    raise ConflictError(msg, "Request key was already used for a different payload")

                _verify_fingerprint(recorded, _remember_fingerprint(record.source, record.visibility, record.space))

                return record

    async def reserve_remember(
        self,
        request: RequestKey,
        source: MessageRef,
        visibility: Visibility,
        *,
        embedding_space: str,
    ) -> str | MemoryRecord:
        fp = _remember_fingerprint(source, visibility, embedding_space)

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                created, status, result = await _reserve_or_load_request(
                    conn, request, operation="remember", payload_fingerprint=fp
                )

                if not created:
                    if status == "reserved":
                        msg = "remember_in_progress"
                        raise ConflictError(msg, "Remember request is already in progress")
                    if status == "uncertain":
                        msg = "remember_uncertain"
                        raise ConflictError(msg, "Previous remember request had uncertain outcome")
                    if result is None:
                        msg = "request_incomplete"
                        raise ConflictError(msg, "Missing recorded remember result")

                    mem_id_val = result.get("memory_id")
                    if isinstance(mem_id_val, str):
                        return await self._load_memory(conn, UUID(mem_id_val))

                    code = result.get("code")
                    raise AssistantError(
                        code if isinstance(code, str) else "remember_failed",
                        "Recorded remember request failed",
                    )

                item = await (
                    await conn.execute(
                        """
                            SELECT h.data->>'content' AS content, h.rememberable
                            FROM history_items h
                            JOIN conversations c ON c.id = h.conversation_id
                            WHERE h.conversation_id = %(conversation_id)s
                              AND h.seq = %(seq)s
                              AND c.owner_id = %(owner_id)s
                            """,
                        {
                            "conversation_id": source.conversation_id,
                            "seq": source.seq,
                            "owner_id": request.owner_id,
                        },
                    )
                ).fetchone()

                if item is None or not _bool(item, "rememberable"):
                    msg = "message_not_rememberable"
                    raise AssistantError(msg, "Referenced history item cannot be remembered")

                existing = await (
                    await conn.execute(
                        """
                            SELECT * FROM memories
                            WHERE source_conversation_id = %(conversation_id)s
                              AND source_seq = %(seq)s
                              AND visibility = %(visibility)s
                              AND embedding_model = %(space)s
                            """,
                        {
                            "conversation_id": source.conversation_id,
                            "seq": source.seq,
                            "visibility": visibility,
                            "space": embedding_space,
                        },
                    )
                ).fetchone()

                if existing is not None:
                    record = self._memory_from_row(existing)
                    await _finish_request(conn, request, status="completed", result={"memory_id": str(record.id)})

                    return record

                return _str(item, "content")

    async def finish_remember(
        self,
        request: RequestKey,
        source: MessageRef,
        visibility: Visibility,
        *,
        content: str,
        embedding: Embedding,
    ) -> MemoryRecord:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                mem_id = uuid4()
                vec = Vector(list(embedding.values))

                row = await (
                    await conn.execute(
                        """
                            INSERT INTO memories (
                                id, source_conversation_id, source_seq, visibility,
                                content, embedding_model, embedding_dim, embedding
                            )
                            VALUES (
                                %(id)s, %(conversation_id)s, %(seq)s, %(visibility)s,
                                %(content)s, %(space)s, %(dim)s, %(embedding)s
                            )
                            ON CONFLICT ON CONSTRAINT memories_dedup_key DO NOTHING
                            RETURNING *
                            """,
                        {
                            "id": mem_id,
                            "conversation_id": source.conversation_id,
                            "seq": source.seq,
                            "visibility": visibility,
                            "content": content,
                            "space": embedding.space,
                            "dim": len(embedding.values),
                            "embedding": vec,
                        },
                    )
                ).fetchone()

                if row is None:
                    row = await (
                        await conn.execute(
                            """
                                SELECT * FROM memories
                                WHERE source_conversation_id = %(conversation_id)s
                                  AND source_seq = %(seq)s
                                  AND visibility = %(visibility)s
                                  AND embedding_model = %(space)s
                                  AND embedding_dim = %(dim)s
                                """,
                            {
                                "conversation_id": source.conversation_id,
                                "seq": source.seq,
                                "visibility": visibility,
                                "space": embedding.space,
                                "dim": len(embedding.values),
                            },
                        )
                    ).fetchone()

                if row is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Failed to save memory record")

                record = self._memory_from_row(row)
                await _finish_request(conn, request, status="completed", result={"memory_id": str(record.id)})

                return record

    async def fail_remember(self, request: RequestKey, *, code: str, uncertain: bool) -> None:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                await _finish_request(
                    conn,
                    request,
                    status="uncertain" if uncertain else "completed",
                    result={"code": code},
                )

    # --- WorkerStore ---

    @asynccontextmanager
    async def worker_guard(self) -> AsyncGenerator[WorkerQueue]:
        try:
            conn = await AsyncConnection[DictRow].connect(
                self._database_url,
                autocommit=True,
                connect_timeout=5,
                row_factory=dict_row,
            )
        except (errors.OperationalError, TimeoutError) as exc:
            raise _map_pg_error(exc) from exc

        try:
            await conn.execute("SET statement_timeout = '5s'")
            await conn.execute("SET lock_timeout = '3s'")
            await register_vector_async(conn)

            row = await (
                await conn.execute(
                    "SELECT pg_try_advisory_lock(%(class_id)s, %(obj_id)s) AS acquired",
                    {"class_id": ADVISORY_LOCK_CLASS_ID, "obj_id": ADVISORY_LOCK_OBJ_ID},
                )
            ).fetchone()

            if row is None or not _bool(row, "acquired"):
                msg = "worker_running"
                raise ConflictError(msg, "Another worker holds the PostgreSQL advisory lock")

            yield _PostgresWorkerQueue(conn, telegram_chat_id=self._telegram_chat_id)
        finally:
            await conn.close()

    async def cancel_requested(self, scope: Scope) -> bool:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn:
                async with raw_conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        "SELECT cancel_requested FROM tasks WHERE id = %(task_id)s AND owner_id = %(owner_id)s",
                        {"task_id": scope.task_id, "owner_id": scope.owner_id},
                    )
                    row = await cur.fetchone()

                return row is not None and _bool(row, "cancel_requested")

    async def finish(self, scope: Scope, outcome: TaskOutcome) -> TerminalStatus:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                task_row = await (
                    await conn.execute(
                        queries.LOCK_TASK,
                        {"task_id": scope.task_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if task_row is None:
                    msg = "task_not_found"
                    raise AssistantError(msg, f"Task {scope.task_id} not found")
                if (
                    _uuid(task_row, "conversation_id") != scope.conversation_id
                    or _str(task_row, "workspace_id") != scope.authorization.workspace_id
                ):
                    msg = "scope_mismatch"
                    raise ConflictError(msg, "Task scope does not match stored task")

                current_status = _task_status(_str(task_row, "status"))
                if current_status != "running":
                    if current_status == outcome.status:
                        return current_status
                    raise ConflictError(
                        code="task_already_finished",
                        message=f"Task {scope.task_id} is already {current_status}",
                    )

                return await self._finish_running_task(conn, scope, task_row, outcome)

    async def _finish_running_task(
        self,
        conn: AsyncConnection[DictRow],
        scope: Scope,
        task_row: Mapping[str, object],
        outcome: TaskOutcome,
    ) -> TerminalStatus:
        await conn.execute(queries.FINALIZE_PENDING_EFFECTS, {"task_id": scope.task_id})

        row_cancel_requested = _bool(task_row, "cancel_requested")
        final_status = await _reconcile_task_outcome(conn, scope.task_id, outcome.status, row_cancel_requested)
        kind = _task_kind(_str(task_row, "kind"))
        source = _channel(_str(task_row, "source"))
        final_text: str | None = outcome.final_text if final_status == "completed" else None
        error_code = self._resolve_error_code(final_status, outcome.error_code)
        delivery_buttons: list[Object] = []
        known_summaries: list[str] = []

        if final_status == "completed" and kind == "turn":
            delivery_buttons = await _append_completed_turn(conn, scope, outcome, user_text=_str(task_row, "text"))
        else:
            known_rows = await _load_known_effects(conn, scope.task_id)
            events, known_summaries, consumed = _known_effect_entries(
                known_rows,
                proposal_id=_opt_uuid(task_row, "proposal_id"),
                worker_events=outcome.events,
            )
            events.extend(_extra_task_events(outcome.events, consumed, final_status, error_code))
            await _append_history_items(
                conn,
                owner_id=scope.owner_id,
                conversation_id=scope.conversation_id,
                task_id=scope.task_id,
                entries=events,
            )

        updated = await (
            await conn.execute(
                queries.FINISH_TASK,
                {
                    "task_id": scope.task_id,
                    "status": final_status,
                    "final_text": final_text,
                    "error_code": error_code,
                    "cancel_requested": row_cancel_requested,
                },
            )
        ).fetchone()

        if updated is None:
            msg = "task_already_finished"
            raise ConflictError(msg, f"Task {scope.task_id} could not be finished")

        if source == "telegram" and self._telegram_chat_id is not None:
            delivery_text = (
                f"Task {scope.task_id}: completed\n\n{final_text}"
                if final_text is not None
                else _format_terminal_delivery(scope.task_id, final_status, error_code, known_summaries)
            )
            await _enqueue_task_delivery(
                conn,
                task_id=scope.task_id,
                destination=self._telegram_chat_id,
                text=delivery_text,
                buttons=delivery_buttons,
            )

        return final_status

    @staticmethod
    def _resolve_error_code(status: TerminalStatus, error_code: str | None) -> str | None:
        if status == "completed":
            return None
        if error_code not in {None, ""}:
            return error_code

        fallback = {"uncertain": "effect_uncertain", "failed": "task_failed", "cancelled": "cancelled"}
        return fallback[status]

    # --- ContextStore ---

    async def history(self, owner_id: str, conversation_id: UUID) -> HistorySnapshot:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")

                conv = await (
                    await conn.execute(
                        "SELECT last_seq FROM conversations WHERE id = %(id)s AND owner_id = %(owner_id)s",
                        {"id": conversation_id, "owner_id": owner_id},
                    )
                ).fetchone()

                if conv is None:
                    msg = "conversation_not_found"
                    raise AssistantError(msg, "Conversation not found")

                sum_row = await (
                    await conn.execute(
                        "SELECT through_seq, text FROM summaries WHERE conversation_id = %(id)s",
                        {"id": conversation_id},
                    )
                ).fetchone()
                summary = (
                    Summary(through_seq=_int(sum_row, "through_seq"), text=_str(sum_row, "text"))
                    if sum_row is not None
                    else None
                )

                item_rows = await (
                    await conn.execute(
                        """
                            SELECT seq, task_id, kind, data FROM history_items
                            WHERE conversation_id = %(id)s
                            ORDER BY seq ASC
                            """,
                        {"id": conversation_id},
                    )
                ).fetchall()

                return HistorySnapshot(
                    last_seq=_int(conv, "last_seq"),
                    summary=summary,
                    items=tuple(_history_item_from_row(row) for row in item_rows),
                )

    async def save_summary(
        self,
        owner_id: str,
        conversation_id: UUID,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                conv = await (
                    await conn.execute(
                        queries.LOCK_SUMMARY_SNAPSHOT,
                        {"conversation_id": conversation_id, "owner_id": owner_id},
                    )
                ).fetchone()

                if conv is None or _int(conv, "last_seq") != expected_history_seq:
                    return False

                existing = await (
                    await conn.execute(
                        "SELECT through_seq FROM summaries WHERE conversation_id = %(id)s FOR UPDATE",
                        {"id": conversation_id},
                    )
                ).fetchone()
                current_through = _int(existing, "through_seq") if existing is not None else 0
                if current_through != expected_summary_seq or summary.through_seq <= current_through:
                    return False

                updated = await (
                    await conn.execute(
                        queries.SAVE_SUMMARY,
                        {
                            "conversation_id": conversation_id,
                            "through_seq": summary.through_seq,
                            "text": summary.text,
                            "expected_summary_seq": expected_summary_seq,
                        },
                    )
                ).fetchone()

                return updated is not None

    async def search_memories(self, scope: Scope, embedding: Embedding, *, limit: int) -> tuple[MemoryHit, ...]:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn:
                async with raw_conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        queries.SEARCH_MEMORIES,
                        {
                            "embedding": Vector(list(embedding.values)),
                            "owner_id": scope.owner_id,
                            "conversation_id": scope.conversation_id,
                            "space": embedding.space,
                            "dimension": len(embedding.values),
                            "limit": limit,
                        },
                    )
                    rows = await cur.fetchall()

                return tuple(
                    MemoryHit(id=_uuid(row, "id"), content=_str(row, "content"), distance=_float(row, "distance"))
                    for row in rows
                )

    # --- ProposalStore ---

    async def create_proposal(
        self,
        scope: Scope,
        *,
        tool_name: str,
        arguments: Object,
        preview: Object,
        expires_at: datetime,
    ) -> Proposal:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                task_row = await (
                    await conn.execute(
                        queries.LOCK_TASK,
                        {"task_id": scope.task_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if (
                    task_row is None
                    or _task_status(_str(task_row, "status")) != "running"
                    or _task_kind(_str(task_row, "kind")) != "turn"
                    or _bool(task_row, "cancel_requested")
                ):
                    msg = "task_not_running"
                    raise ConflictError(msg, "Cannot create proposal for non-running or cancelled turn")

                prop_id = uuid4()
                row = await (
                    await conn.execute(
                        """
                            INSERT INTO proposals (
                                id, origin_task_id, conversation_id, owner_id, tool_name,
                                arguments, preview, grants, policy_version, workspace_version, expires_at
                            )
                            VALUES (
                                %(id)s, %(origin_task_id)s, %(conversation_id)s, %(owner_id)s, %(tool_name)s,
                                %(arguments)s, %(preview)s, %(grants)s, %(policy_version)s,
                                %(workspace_version)s, %(expires_at)s
                            )
                            RETURNING *, %(workspace_id)s AS workspace_id
                            """,
                        {
                            "id": prop_id,
                            "origin_task_id": scope.task_id,
                            "conversation_id": scope.conversation_id,
                            "owner_id": scope.owner_id,
                            "tool_name": tool_name,
                            "arguments": Jsonb(arguments),
                            "preview": Jsonb(preview),
                            "grants": sorted(scope.authorization.grants),
                            "policy_version": scope.authorization.policy_version,
                            "workspace_version": scope.authorization.workspace_version,
                            "expires_at": expires_at,
                            "workspace_id": scope.authorization.workspace_id,
                        },
                    )
                ).fetchone()

                if row is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Failed to create proposal")

                return _proposal_from_row(row)

    # --- EffectJournal ---

    async def record_intent(self, scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                task_row = await (
                    await conn.execute(
                        queries.LOCK_TASK,
                        {"task_id": scope.task_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if (
                    task_row is None
                    or _task_status(_str(task_row, "status")) != "running"
                    or _bool(task_row, "cancel_requested")
                ):
                    msg = "task_not_running"
                    raise ConflictError(msg, "Cannot record effect intent for non-running task")

                effect_id = uuid4()
                inserted = await (
                    await conn.execute(
                        queries.RECORD_INTENT,
                        {
                            "id": effect_id,
                            "task_id": scope.task_id,
                            "invocation_key": invocation_key,
                            "tool_name": tool_name,
                        },
                    )
                ).fetchone()

                if inserted is not None:
                    return EffectIntent(id=effect_id, created=True, status="pending", result=None)

                existing = await (
                    await conn.execute(
                        """
                            SELECT id, tool_name, status, result FROM effects
                            WHERE task_id = %(task_id)s AND invocation_key = %(invocation_key)s
                            """,
                        {"task_id": scope.task_id, "invocation_key": invocation_key},
                    )
                ).fetchone()

                if existing is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Existing effect intent disappeared")
                if _str(existing, "tool_name") != tool_name:
                    msg = "effect_conflict"
                    raise ConflictError(msg, "Existing intent has a different tool name")

                raw_res = existing["result"]
                return EffectIntent(
                    id=_uuid(existing, "id"),
                    created=False,
                    status=_effect_status(_str(existing, "status")),
                    result=object_value(raw_res) if raw_res is not None else None,
                )

    async def record_outcome(self, effect_id: UUID, status: KnownEffectStatus, result: Object) -> None:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                updated = await (
                    await conn.execute(
                        queries.RECORD_OUTCOME,
                        {"effect_id": effect_id, "status": status, "result": Jsonb(result)},
                    )
                ).fetchone()

                if updated is not None:
                    return

                existing = await (
                    await conn.execute(
                        "SELECT status, result FROM effects WHERE id = %(id)s",
                        {"id": effect_id},
                    )
                ).fetchone()

                if existing is None:
                    msg = "effect_not_found"
                    raise AssistantError(msg, f"Effect {effect_id} not found")

                existing_status = _effect_status(_str(existing, "status"))
                existing_res = object_value(existing["result"]) if existing["result"] is not None else None
                if (
                    existing_status == status
                    and existing_res is not None
                    and encode_json(existing_res) == encode_json(result)
                ):
                    return

                msg = "effect_outcome_conflict"
                raise ConflictError(msg, "Effect outcome was already recorded with different data")

    # --- ReminderStore ---

    async def list_reminders(self, owner_id: str, *, limit: int) -> tuple[Reminder, ...]:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn:
                async with raw_conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        """
                        SELECT r.id, r.message, r.scheduled_at, r.timezone, r.status,
                               d.status AS delivery_status
                        FROM reminders r
                        LEFT JOIN deliveries d ON d.reminder_id = r.id
                        WHERE r.owner_id = %(owner_id)s
                        ORDER BY r.scheduled_at ASC, r.id ASC
                        LIMIT %(limit)s
                        """,
                        {"owner_id": owner_id, "limit": limit},
                    )
                    rows = await cur.fetchall()

                return tuple(_reminder_from_row(row) for row in rows)

    async def get_reminder(self, owner_id: str, reminder_id: UUID) -> Reminder:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn:
                async with raw_conn.cursor(row_factory=dict_row) as cur:
                    await cur.execute(
                        """
                        SELECT r.id, r.message, r.scheduled_at, r.timezone, r.status,
                               d.status AS delivery_status
                        FROM reminders r
                        LEFT JOIN deliveries d ON d.reminder_id = r.id
                        WHERE r.id = %(id)s AND r.owner_id = %(owner_id)s
                        """,
                        {"id": reminder_id, "owner_id": owner_id},
                    )
                    row = await cur.fetchone()

                if row is None:
                    msg = "reminder_not_found"
                    raise AssistantError(msg, f"Reminder {reminder_id} not found")

                return _reminder_from_row(row)

    async def create_reminder_with_effect(
        self, scope: Scope, proposal_id: UUID, draft: ReminderDraft
    ) -> OperationResult:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                task_row = await (
                    await conn.execute(
                        queries.LOCK_TASK,
                        {"task_id": scope.task_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if (
                    task_row is None
                    or _task_status(_str(task_row, "status")) != "running"
                    or _task_kind(_str(task_row, "kind")) != "effect"
                    or _bool(task_row, "cancel_requested")
                ):
                    msg = "task_not_running"
                    raise ConflictError(msg, "Effect task is not running")

                effect_id = uuid4()
                inserted = await (
                    await conn.execute(
                        queries.RECORD_INTENT,
                        {
                            "id": effect_id,
                            "task_id": scope.task_id,
                            "invocation_key": str(proposal_id),
                            "tool_name": "create_reminder",
                        },
                    )
                ).fetchone()

                if inserted is None:
                    msg = "effect_already_recorded"
                    raise FatalExecutionError(msg, "Reminder creation intent already exists")

                now_row = await (await conn.execute("SELECT clock_timestamp() AS now_ts")).fetchone()

                if now_row is None or draft.scheduled_at <= _dt(now_row, "now_ts"):
                    err_content: Object = {
                        "code": "reminder_in_past",
                        "message": "Reminder time is no longer in the future",
                    }

                    await conn.execute(
                        queries.RECORD_OUTCOME,
                        {"effect_id": effect_id, "status": "failed", "result": Jsonb(err_content)},
                    )

                    return OperationResult("failed", err_content, effect=EffectObservation("failed", err_content))

                reminder_id = uuid4()
                await conn.execute(
                    """
                        INSERT INTO reminders (
                            id, origin_task_id, conversation_id, owner_id, message, scheduled_at, timezone
                        )
                        VALUES (
                            %(id)s, %(origin_task_id)s, %(conversation_id)s, %(owner_id)s,
                            %(message)s, %(scheduled_at)s, %(timezone)s
                        )
                        """,
                    {
                        "id": reminder_id,
                        "origin_task_id": scope.task_id,
                        "conversation_id": scope.conversation_id,
                        "owner_id": scope.owner_id,
                        "message": draft.message,
                        "scheduled_at": draft.scheduled_at,
                        "timezone": draft.timezone,
                    },
                )

                content: Object = {
                    "id": str(reminder_id),
                    "message": draft.message,
                    "scheduled_at": draft.scheduled_at.isoformat(),
                    "timezone": draft.timezone,
                    "status": "scheduled",
                }

                await conn.execute(
                    queries.RECORD_OUTCOME,
                    {"effect_id": effect_id, "status": "succeeded", "result": Jsonb(content)},
                )

                return OperationResult("ok", content, effect=EffectObservation("succeeded", content))

    async def cancel_reminder_with_effect(self, scope: Scope, proposal_id: UUID, reminder_id: UUID) -> OperationResult:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                task_row = await (
                    await conn.execute(
                        queries.LOCK_TASK,
                        {"task_id": scope.task_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if (
                    task_row is None
                    or _task_status(_str(task_row, "status")) != "running"
                    or _task_kind(_str(task_row, "kind")) != "effect"
                    or _bool(task_row, "cancel_requested")
                ):
                    msg = "task_not_running"
                    raise ConflictError(msg, "Effect task is not running")

                effect_id = uuid4()
                inserted = await (
                    await conn.execute(
                        queries.RECORD_INTENT,
                        {
                            "id": effect_id,
                            "task_id": scope.task_id,
                            "invocation_key": str(proposal_id),
                            "tool_name": "cancel_reminder",
                        },
                    )
                ).fetchone()

                if inserted is None:
                    msg = "effect_already_recorded"
                    raise FatalExecutionError(msg, "Reminder cancel intent already exists")

                cancelled = await (
                    await conn.execute(
                        queries.CANCEL_REMINDER,
                        {"id": reminder_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if cancelled is not None:
                    content: Object = {"id": str(reminder_id), "status": "cancelled"}

                    await conn.execute(
                        queries.RECORD_OUTCOME,
                        {"effect_id": effect_id, "status": "succeeded", "result": Jsonb(content)},
                    )

                    return OperationResult("ok", content, effect=EffectObservation("succeeded", content))

                existing = await (
                    await conn.execute(
                        "SELECT status FROM reminders WHERE id = %(id)s AND owner_id = %(owner_id)s FOR UPDATE",
                        {"id": reminder_id, "owner_id": scope.owner_id},
                    )
                ).fetchone()

                if existing is not None and _str(existing, "status") == "cancelled":
                    content = {"id": str(reminder_id), "status": "cancelled"}

                    await conn.execute(
                        queries.RECORD_OUTCOME,
                        {"effect_id": effect_id, "status": "succeeded", "result": Jsonb(content)},
                    )

                    return OperationResult("ok", content, effect=EffectObservation("succeeded", content))

                err_code = "reminder_not_cancellable" if existing is not None else "reminder_not_found"
                err_msg = "Reminder has already entered delivery" if existing is not None else "Reminder not found"
                err_content: Object = {"code": err_code, "message": err_msg}

                await conn.execute(
                    queries.RECORD_OUTCOME,
                    {"effect_id": effect_id, "status": "failed", "result": Jsonb(err_content)},
                )

                return OperationResult("failed", err_content, effect=EffectObservation("failed", err_content))

    # --- ReminderSchedule ---

    async def enqueue_due(self, *, destination: int, limit: int) -> int:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                due_rows = await (await conn.execute(queries.DUE_REMINDERS, {"limit": limit})).fetchall()

                count = 0
                for row in due_rows:
                    reminder_id = _uuid(row, "id")
                    message = _str(row, "message")
                    timezone = _str(row, "timezone")
                    scheduled_at = _dt(row, "scheduled_at").astimezone(ZoneInfo(timezone))
                    text = f"Reminder {reminder_id}\nScheduled: {scheduled_at.isoformat()} ({timezone})\n\n{message}"

                    await conn.execute(
                        """
                            INSERT INTO deliveries (id, reminder_id, destination, text, buttons)
                            VALUES (%(id)s, %(reminder_id)s, %(destination)s, %(text)s, '[]'::JSONB)
                            ON CONFLICT (reminder_id) DO NOTHING
                            """,
                        {
                            "id": uuid4(),
                            "reminder_id": reminder_id,
                            "destination": destination,
                            "text": text,
                        },
                    )
                    enqueued = await (await conn.execute(queries.ENQUEUE_REMINDER, {"id": reminder_id})).fetchone()

                    if enqueued is not None:
                        count += 1

                return count

    # --- Outbox ---

    async def recover_deliveries(self) -> int:
        with _translate_store_errors():
            async with self._pool.connection() as raw_conn, raw_conn.transaction():
                cur = await raw_conn.execute(queries.RECOVER_DELIVERIES)

                return max(0, cur.rowcount)

    async def claim_delivery(self) -> Delivery | None:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                row = await (await conn.execute(queries.CLAIM_DELIVERY)).fetchone()

                if row is None:
                    return None

                raw_buttons = row["buttons"]
                buttons: list[Object] = []
                if isinstance(raw_buttons, list):
                    buttons.extend(object_value(item) for item in raw_buttons)

                return Delivery(
                    id=_uuid(row, "id"),
                    destination=_int(row, "destination"),
                    text=_str(row, "text"),
                    buttons=tuple(buttons),
                    attempt_count=_int(row, "attempt_count"),
                )

    async def finish_delivery(self, delivery: Delivery, result: SendResult) -> None:
        status: str
        next_attempt_at: datetime | None = None

        if result.status == "sent":
            status = "sent"
        elif result.status == "rejected_temporary" and delivery.attempt_count < 3:
            status = "pending"
            next_attempt_at = result.retry_at or (datetime.now(UTC) + timedelta(seconds=5))
        elif result.status in {"rejected_temporary", "rejected_permanent"}:
            status = "failed"
        else:
            status = "uncertain"

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                updated = await (
                    await conn.execute(
                        queries.FINISH_DELIVERY,
                        {
                            "id": delivery.id,
                            "status": status,
                            "external_message_id": result.external_message_id,
                            "error_code": result.error_code,
                            "next_attempt_at": next_attempt_at,
                            "attempt_count": delivery.attempt_count,
                        },
                    )
                ).fetchone()

                if updated is None:
                    msg = "delivery_conflict"
                    raise ConflictError(msg, f"Delivery {delivery.id} was not in sending state")

    # --- TelegramUpdates ---

    async def checkpoint(self, bot_id: int) -> tuple[UUID, int | None, datetime | None, datetime]:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                row = await (
                    await conn.execute(
                        (
                            "SELECT generation, next_offset, last_update_at, clock_timestamp() AS observed_at "
                            "FROM telegram_checkpoint WHERE bot_id = %(bot_id)s"
                        ),
                        {"bot_id": bot_id},
                    )
                ).fetchone()

                if row is None:
                    gen = uuid4()
                    await conn.execute(
                        """
                        INSERT INTO telegram_checkpoint (bot_id, generation)
                        VALUES (%(bot_id)s, %(generation)s)
                        ON CONFLICT (bot_id) DO NOTHING
                        """,
                        {"bot_id": bot_id, "generation": gen},
                    )

                    row = await (
                        await conn.execute(
                            (
                                "SELECT generation, next_offset, last_update_at, clock_timestamp() AS observed_at "
                                "FROM telegram_checkpoint WHERE bot_id = %(bot_id)s"
                            ),
                            {"bot_id": bot_id},
                        )
                    ).fetchone()

                if row is None:
                    msg = "store_unavailable"
                    raise PersistenceError(msg, "Failed to read telegram checkpoint")

                raw_offset = row["next_offset"]
                next_offset = _int(row, "next_offset") if raw_offset is not None else None
                return _uuid(row, "generation"), next_offset, _opt_dt(row, "last_update_at"), _dt(row, "observed_at")

    async def advance(
        self, bot_id: int, generation: UUID, update_id: int, *, observed_at: datetime | None = None
    ) -> None:
        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                updated = await (
                    await conn.execute(
                        """
                            UPDATE telegram_checkpoint
                            SET next_offset = %(next_offset)s,
                                last_update_at = CASE WHEN next_offset = %(next_offset)s THEN last_update_at
                                    ELSE LEAST(%(observed_at)s::timestamptz, clock_timestamp()) END,
                                updated_at = CASE WHEN next_offset = %(next_offset)s THEN updated_at
                                    ELSE clock_timestamp() END
                            WHERE bot_id = %(bot_id)s
                              AND generation = %(generation)s
                              AND (next_offset IS NULL OR next_offset <= %(next_offset)s)
                            RETURNING bot_id
                            """,
                        {
                            "bot_id": bot_id,
                            "generation": generation,
                            "next_offset": update_id + 1,
                            "observed_at": observed_at,
                        },
                    )
                ).fetchone()

                if updated is None:
                    msg = "checkpoint_conflict"
                    raise ConflictError(msg, "Telegram checkpoint generation or offset mismatch")

    async def reset_offset(self, bot_id: int, generation: UUID) -> UUID:
        new_generation = uuid4()

        with _translate_store_errors():
            async with self._pool.connection() as conn, conn.transaction():
                updated = await (
                    await conn.execute(
                        """
                            UPDATE telegram_checkpoint
                            SET generation = %(new_generation)s,
                                next_offset = NULL,
                                last_update_at = NULL,
                                updated_at = clock_timestamp()
                            WHERE bot_id = %(bot_id)s AND generation = %(generation)s
                            RETURNING generation
                            """,
                        {
                            "bot_id": bot_id,
                            "generation": generation,
                            "new_generation": new_generation,
                        },
                    )
                ).fetchone()

                if updated is None:
                    msg = "checkpoint_conflict"
                    raise ConflictError(msg, "Telegram checkpoint generation mismatch")

                return _uuid(updated, "generation")

    # --- Helpers ---

    @staticmethod
    def _memory_from_row(row: Mapping[str, object]) -> MemoryRecord:
        return MemoryRecord(
            id=_uuid(row, "id"),
            source=MessageRef(conversation_id=_uuid(row, "source_conversation_id"), seq=_int(row, "source_seq")),
            visibility=_visibility(_str(row, "visibility")),
            content=_str(row, "content"),
            space=_str(row, "embedding_model"),
            dimension=_int(row, "embedding_dim"),
            created_at=_dt(row, "created_at"),
        )

    async def _load_memory(self, conn: AsyncConnection[DictRow], memory_id: UUID) -> MemoryRecord:
        row = await (await conn.execute("SELECT * FROM memories WHERE id = %(id)s", {"id": memory_id})).fetchone()

        if row is None:
            msg = "memory_not_found"
            raise ConflictError(msg, f"Recorded memory {memory_id} no longer exists")

        return self._memory_from_row(row)
