from asyncio import CancelledError, shield
from dataclasses import dataclass
from datetime import datetime
from json import dumps
from uuid import UUID, uuid4

from psycopg import AsyncConnection, IsolationLevel
from psycopg.rows import TupleRow, class_row
from psycopg.sql import SQL
from psycopg.types.json import Json
from psycopg_pool import AsyncConnectionPool

from .ports import StoreConflictError, StoreNotFoundError
from .types import (
    Actor,
    Conversation,
    DeliveryRequest,
    MessageRecord,
    Obj,
    Scope,
    SubmitRequest,
    TargetOS,
    TaskOutcome,
    TaskRef,
    TaskStatus,
    TaskView,
    TurnJob,
)

_CONVERSATION_COLUMNS = SQL("id::text, owner_id, title, workspace_id, target_os, last_seq, created_at")
_TASK_VIEW_COLUMNS = SQL(
    "id::text, conversation_id::text, text, status, cancel_requested, final_text, error_code, "
    "created_at, deadline_at, started_at, finished_at"
)


@dataclass(frozen=True)
class _TaskInput:
    id: str
    conversation_id: UUID
    text: str
    grants: list[str]


@dataclass(frozen=True)
class _ClaimedTask:
    id: str
    conversation_id: str
    owner_id: str
    workspace_id: str
    target_os: TargetOS
    grants: list[str]
    text: str
    deadline_at: datetime


class PostgresStore:
    def __init__(self, database_url: str) -> None:
        self._pool = AsyncConnectionPool[AsyncConnection[TupleRow]](
            database_url,
            kwargs={"autocommit": True},
            configure=_configure_connection,
            min_size=1,
            max_size=4,
            open=False,
        )

    async def open(self) -> None:
        try:
            await self._pool.open(wait=True)
        except CancelledError:
            await shield(self.close())
            raise

    async def close(self) -> None:
        await self._pool.close()

    async def create_conversation(
        self, actor: Actor, *, title: str, workspace_id: str, target_os: TargetOS
    ) -> Conversation:
        async with self._pool.connection() as conn, conn.cursor(row_factory=class_row(Conversation)) as cursor:
            await cursor.execute(
                SQL("""
                    INSERT INTO conversations (id, owner_id, title, workspace_id, target_os)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING {}
                """).format(_CONVERSATION_COLUMNS),
                (uuid4(), actor.owner_id, title, workspace_id, target_os),
            )
            conversation = await cursor.fetchone()
            assert conversation is not None
            return conversation

    async def list_conversations(self, actor: Actor) -> tuple[Conversation, ...]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=class_row(Conversation)) as cursor:
            await cursor.execute(
                SQL("SELECT {} FROM conversations WHERE owner_id = %s ORDER BY created_at DESC, id DESC").format(
                    _CONVERSATION_COLUMNS
                ),
                (actor.owner_id,),
            )
            return tuple(await cursor.fetchall())

    async def get_conversation(self, actor: Actor, conversation_id: str) -> Conversation | None:
        async with self._pool.connection() as conn:
            return await _get_conversation(conn, actor, _conversation_id(conversation_id))

    async def enqueue(self, actor: Actor, request: SubmitRequest) -> TaskRef:
        conversation_id = _conversation_id(request.conversation_id)
        if request.deadline_at.utcoffset() is None:
            raise ValueError("The task deadline must be timezone-aware")

        async with self._pool.connection() as conn, conn.transaction():
            conversation = await _get_conversation(conn, actor, conversation_id)
            if conversation is None:
                raise StoreNotFoundError("Conversation not found")

            args = (
                conversation_id,
                actor.owner_id,
                request.source,
                request.delivery_key,
                Json(request.text),
                conversation.workspace_id,
                conversation.target_os,
                sorted(request.grants),
                request.deadline_at,
            )
            cursor = await conn.execute(
                """
                INSERT INTO tasks (
                    conversation_id, owner_id, source, delivery_key, text, workspace_id, target_os, grants, deadline_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (owner_id, source, delivery_key) DO NOTHING
                RETURNING id::text
                """,
                args,
            )
            inserted = await cursor.fetchone()
            if inserted is not None:
                return TaskRef(inserted[0], actor.owner_id)

            # The next statement gets a fresh snapshot after a concurrent insert commits.
            async with conn.cursor(row_factory=class_row(_TaskInput)) as previous_cursor:
                await previous_cursor.execute(
                    """
                    SELECT id::text, conversation_id, text, grants FROM tasks
                    WHERE owner_id = %s AND source = %s AND delivery_key = %s
                    """,
                    (actor.owner_id, request.source, request.delivery_key),
                )
                previous = await previous_cursor.fetchone()

            # The deadline is set by the first submission, even when a retry supplies a new deadline.
            if (
                previous is None
                or previous.conversation_id != conversation_id
                or previous.text != request.text
                or frozenset(previous.grants) != request.grants
            ):
                raise StoreConflictError("Delivery key already used for different input")

            return TaskRef(previous.id, actor.owner_id)

    async def get_task(self, actor: Actor, task_id: str) -> TaskView | None:
        async with self._pool.connection() as conn:
            return await _get_task(conn, TaskRef(task_id, actor.owner_id))

    async def claim_next(self) -> TurnJob | None:
        async with (
            self._pool.connection() as conn,
            conn.transaction(),
            conn.cursor(row_factory=class_row(_ClaimedTask)) as cursor,
        ):
            await cursor.execute("""
                WITH next_task AS (
                    SELECT id FROM tasks WHERE status = 'queued' ORDER BY id LIMIT 1 FOR UPDATE
                )
                UPDATE tasks SET status = 'running', started_at = clock_timestamp()
                WHERE id = (SELECT id FROM next_task)
                RETURNING id::text, conversation_id::text, owner_id, workspace_id, target_os, grants, text, deadline_at
                """)
            task = await cursor.fetchone()
            if task is None:
                return None

            scope = Scope(
                owner=task.owner_id,
                conversation=task.conversation_id,
                task=task.id,
                workspace=task.workspace_id,
                target_os=task.target_os,
                grants=frozenset(task.grants),
            )
            return TurnJob(scope, task.text, task.deadline_at)

    async def list_history(self, actor: Actor, conversation_id: str) -> tuple[MessageRecord, ...] | None:
        parsed_id = _conversation_id(conversation_id)
        async with self._pool.connection() as conn, conn.transaction():
            authorized = await conn.execute(
                "SELECT 1 FROM conversations WHERE id = %s AND owner_id = %s FOR KEY SHARE",
                (parsed_id, actor.owner_id),
            )
            if await authorized.fetchone() is None:
                return None

            async with conn.cursor(row_factory=class_row(MessageRecord)) as cursor:
                await cursor.execute(
                    "SELECT seq, task_id::text, data, created_at FROM history_items WHERE conversation_id = %s "
                    "ORDER BY seq",
                    (parsed_id,),
                )
                return tuple(await cursor.fetchall())

    async def request_cancel(self, actor: Actor, task_id: str) -> TaskStatus | None:
        async with self._pool.connection() as conn, conn.transaction():
            task = await _get_task(conn, TaskRef(task_id, actor.owner_id), lock=True)
            if task is None:
                return None

            if task.status == "queued":
                await conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at = clock_timestamp() WHERE id = %s",
                    (int(task.id),),
                )
                return "cancelled"

            if task.status == "running" and not task.cancel_requested:
                await conn.execute("UPDATE tasks SET cancel_requested = TRUE WHERE id = %s", (int(task.id),))

            return task.status

    async def is_cancel_requested(self, task: TaskRef) -> bool:
        async with self._pool.connection() as conn:
            view = await _get_task(conn, task)
            if view is None:
                raise StoreNotFoundError("Task not found")

            return view.cancel_requested

    async def finish(self, task: TaskRef, outcome: TaskOutcome) -> None:
        async with self._pool.connection() as conn, conn.transaction():
            view = await _get_task(conn, task, lock=True)
            if view is None:
                raise StoreNotFoundError("Task not found")

            if view.status == "queued":
                raise StoreConflictError("A queued task must be claimed before it can finish")

            if view.status == "running" and view.cancel_requested and outcome.status != "cancelled":
                raise StoreConflictError("The task has a pending cancellation")

            # Store and compare the same JSON text, including escapes and numeric representations.
            messages = tuple(
                dumps(message, sort_keys=True, separators=(",", ":"), allow_nan=False)
                for message in _validate_outcome(view, outcome)
            )
            if view.status != "running":
                await _check_replay(conn, view, outcome, messages)
                return

            if messages:
                await _append_history(conn, view, messages)

            final_text = Json(outcome.final_text) if outcome.final_text is not None else None
            await conn.execute(
                """
                UPDATE tasks SET status = %s, final_text = %s, error_code = %s, finished_at = clock_timestamp()
                WHERE id = %s
                """,
                (outcome.status, final_text, outcome.error_code, int(view.id)),
            )

            if outcome.delivery is not None:
                await conn.execute(
                    "INSERT INTO deliveries (task_id, channel, text) VALUES (%s, %s, %s)",
                    (int(view.id), outcome.delivery.channel, Json(outcome.delivery.text)),
                )


async def _configure_connection(conn: AsyncConnection[TupleRow]) -> None:
    await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)


def _conversation_id(value: str) -> UUID | None:
    try:
        return UUID(value)
    except ValueError:
        return None


def _task_id(value: str) -> int | None:
    if len(value) > 19 or not (value.isascii() and value.isdecimal()):
        return None

    number = int(value)
    return number if 0 < number <= 2**63 - 1 else None


async def _get_conversation(
    conn: AsyncConnection[TupleRow], actor: Actor, conversation_id: UUID | None
) -> Conversation | None:
    async with conn.cursor(row_factory=class_row(Conversation)) as cursor:
        await cursor.execute(
            SQL("SELECT {} FROM conversations WHERE id = %s AND owner_id = %s").format(_CONVERSATION_COLUMNS),
            (conversation_id, actor.owner_id),
        )
        return await cursor.fetchone()


async def _get_task(conn: AsyncConnection[TupleRow], task: TaskRef, *, lock: bool = False) -> TaskView | None:
    query = SQL("SELECT {} FROM tasks WHERE id = %s AND owner_id = %s").format(_TASK_VIEW_COLUMNS)
    if lock:
        query += SQL(" FOR NO KEY UPDATE")

    async with conn.cursor(row_factory=class_row(TaskView)) as cursor:
        await cursor.execute(query, (_task_id(task.id), task.owner_id))
        return await cursor.fetchone()


def _validate_outcome(view: TaskView, outcome: TaskOutcome) -> tuple[Obj, ...]:
    if outcome.status == "completed":
        if outcome.output is None or outcome.final_text is None or outcome.error_code is not None:
            raise ValueError("A completed task requires a transcript and final text")

        messages = outcome.output.messages
        if len(messages) < 2:
            raise ValueError("A completed transcript requires an initial user message and a final assistant message")

        first, last = messages[0], messages[-1]
        if first.get("role") != "user" or first.get("content") != view.text:
            raise ValueError("The initial user message does not match the task text")

        if last.get("role") != "assistant" or last.get("content") != outcome.final_text:
            raise ValueError("The final assistant message does not match the final text")

        return messages

    if outcome.output is not None or outcome.final_text is not None:
        raise ValueError("Only completed tasks can publish a transcript or final text")

    if outcome.status in ("failed", "uncertain") and outcome.error_code is None:
        raise ValueError("A failed or uncertain task requires an error code")

    return ()


async def _append_history(conn: AsyncConnection[TupleRow], view: TaskView, messages: tuple[str, ...]) -> None:
    conversation_id = UUID(view.conversation_id)
    cursor = await conn.execute(
        "UPDATE conversations SET last_seq = last_seq + %s WHERE id = %s RETURNING last_seq",
        (len(messages), conversation_id),
    )
    row = await cursor.fetchone()
    assert row is not None  # The locked task's foreign key guarantees the conversation exists.
    first_seq: int = row[0] - len(messages) + 1
    task_id = int(view.id)

    async with conn.cursor() as history:
        await history.executemany(
            "INSERT INTO history_items (conversation_id, seq, task_id, data) VALUES (%s, %s, %s, %s::json)",
            [(conversation_id, seq, task_id, message) for seq, message in enumerate(messages, first_seq)],
        )


async def _check_replay(
    conn: AsyncConnection[TupleRow], view: TaskView, outcome: TaskOutcome, messages: tuple[str, ...]
) -> None:
    if (view.status, view.final_text, view.error_code) != (outcome.status, outcome.final_text, outcome.error_code):
        raise StoreConflictError("Task already finished with a different result")

    if messages:
        cursor = await conn.execute(
            """
            SELECT data::text FROM history_items
            WHERE conversation_id = %s AND task_id = %s ORDER BY seq
            """,
            (UUID(view.conversation_id), int(view.id)),
        )
        if tuple(row[0] for row in await cursor.fetchall()) != messages:
            raise StoreConflictError("Task already finished with a different transcript")

    async with conn.cursor(row_factory=class_row(DeliveryRequest)) as delivery:
        await delivery.execute("SELECT channel, text FROM deliveries WHERE task_id = %s", (int(view.id),))
        if await delivery.fetchone() != outcome.delivery:
            raise StoreConflictError("Task already finished with a different delivery")
