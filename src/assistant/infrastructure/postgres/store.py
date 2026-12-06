from asyncio import CancelledError, Task, create_task, gather, shield, timeout, wait
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from json import dumps
from math import isfinite
from uuid import UUID, uuid4

from pgvector import Vector
from pgvector.psycopg import register_vector_async
from psycopg import AsyncConnection, Error, IsolationLevel, OperationalError
from psycopg.errors import QueryCanceled
from psycopg.rows import TupleRow, class_row
from psycopg.sql import SQL, Composable
from psycopg.types.json import Json as PgJson
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from ...application.ports import (
    StoreConflictError,
    StoreNotFoundError,
    StoreUnavailableError,
    WorkerGuardError,
    WorkerQueue,
)
from ...domain import (
    CANCELLED_AFTER_EFFECTS,
    COMPLETED_EFFECTS_WARNING,
    Actor,
    ApplicationEvent,
    ApprovedEffect,
    Channel,
    Conversation,
    ConversationItem,
    DeliveryRequest,
    EffectAuthorization,
    EffectEventName,
    EffectIntent,
    EffectJob,
    EffectOutcome,
    EffectRecord,
    EffectStatus,
    Embedding,
    HistorySnapshot,
    Job,
    Json,
    MemoryHit,
    MemoryRecord,
    MemoryVisibility,
    MessageRecord,
    MessageRef,
    Obj,
    Proposal,
    Scope,
    SubmitRequest,
    Summary,
    TargetOS,
    TaskKind,
    TaskOutcome,
    TaskRef,
    TaskStatus,
    TaskView,
    TerminalStatus,
    TurnJob,
)

_CONVERSATION_COLUMNS = SQL("id::text, owner_id, title, workspace_id, target_os, last_seq, created_at")
_TASK_VIEW_COLUMNS = SQL(
    "id::text, conversation_id::text, text, status, cancel_requested, final_text, error_code, "
    "created_at, deadline_at, started_at, finished_at, kind, source, proposal_id::text"
)
_SCOPED_TASK_COLUMNS = SQL(
    "id::text, conversation_id::text, owner_id, workspace_id, target_os, grants, text, deadline_at, "
    "source, kind, proposal_id::text, status, cancel_requested"
)
_EFFECT_COLUMNS = SQL("id::text, task_id::text, invocation_key, tool_name, status, created_at, finished_at")
_WORKER_LOCK = (0x4241524D, 0x574F524B)  # BARM / WORK
_POOL_TIMEOUT = 5
_SQL_TIMEOUT = 3
_UNRESOLVED_EFFECTS: tuple[EffectStatus, ...] = ("pending", "uncertain")


@dataclass(frozen=True)
class _TaskInput:
    id: str
    conversation_id: UUID
    text: str | None
    grants: list[str]


@dataclass(frozen=True)
class _ScopedTask:
    id: str
    conversation_id: str
    owner_id: str
    workspace_id: str
    target_os: TargetOS
    grants: list[str]
    text: str | None
    deadline_at: datetime
    source: Channel
    kind: TaskKind
    proposal_id: str | None
    status: TaskStatus
    cancel_requested: bool

    @property
    def scope(self) -> Scope:
        return Scope(
            owner=self.owner_id,
            conversation=self.conversation_id,
            task=self.id,
            workspace=self.workspace_id,
            target_os=self.target_os,
            grants=frozenset(self.grants),
        )


@dataclass(frozen=True)
class _ProposalAuthorization:
    policy_version: str
    workspace_version: str
    grants: list[str]


class PostgresStore:
    def __init__(self, database_url: str, *, database_name: str | None = None) -> None:
        self._database_url = database_url
        self._database_name = database_name
        self._pool = AsyncConnectionPool[AsyncConnection[TupleRow]](
            database_url,
            kwargs={"autocommit": True, "connect_timeout": _POOL_TIMEOUT},
            configure=self._configure_connection,
            min_size=1,
            max_size=4,
            timeout=_POOL_TIMEOUT,
            open=False,
        )

    async def open(self) -> None:
        try:
            await self._pool.open(wait=True, timeout=_POOL_TIMEOUT)
        except CancelledError:
            await shield(self.close())
            raise

    async def close(self) -> None:
        await self._pool.close(timeout=_POOL_TIMEOUT)

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[AsyncConnection[TupleRow]]:
        # Include transaction finalization in the client-side budget. PostgreSQL separately
        # enforces a timeout for each statement, including time spent waiting for locks.
        try:
            async with timeout(_POOL_TIMEOUT + _SQL_TIMEOUT), self._pool.connection() as conn:
                yield conn
        except PoolTimeout:
            raise StoreUnavailableError("pool_acquisition_timeout", retryable=True) from None
        except QueryCanceled:
            raise StoreUnavailableError("sql_execution_timeout", retryable=True) from None
        except TimeoutError:
            raise StoreUnavailableError("database_operation_timeout", retryable=True) from None
        except Error as exc:
            raise StoreUnavailableError("database_error", retryable=isinstance(exc, OperationalError)) from None

    async def _configure_session(self, conn: AsyncConnection[TupleRow]) -> None:
        await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)
        await conn.execute("SELECT set_config('statement_timeout', %s, false)", (f"{_SQL_TIMEOUT}s",))
        if self._database_name is not None:
            cursor = await conn.execute("SELECT current_database()")
            row = await cursor.fetchone()
            if row != (self._database_name,):
                raise StoreConflictError("Connected database does not match the configured database name")

    async def _configure_connection(self, conn: AsyncConnection[TupleRow]) -> None:
        async with timeout(_SQL_TIMEOUT):
            await self._configure_session(conn)
            await register_vector_async(conn)

    @asynccontextmanager
    async def worker_guard(self, timeout_seconds: float) -> AsyncIterator[WorkerQueue]:
        try:
            async with timeout(timeout_seconds):
                conn = await AsyncConnection.connect(self._database_url, autocommit=True)
        except Error, TimeoutError:
            raise WorkerGuardError("Could not open the worker ownership session") from None

        probe: Task[bool] | None = None

        async def verify(query: str, message: str) -> None:
            nonlocal probe

            if probe is not None:
                raise WorkerGuardError("Worker ownership could not be verified")

            probe = create_task(_check_worker_lock(conn, query))
            done, _ = await wait({probe}, timeout=timeout_seconds)
            if not done:
                # Keep the session open until the caller has stopped its execution.
                raise WorkerGuardError("Timed out verifying worker ownership")

            try:
                held = probe.result()
            except Error:
                raise WorkerGuardError("Could not verify worker ownership") from None

            if not held:
                raise WorkerGuardError(message)

            probe = None

        async def check() -> None:
            await verify(
                """
                SELECT EXISTS (
                    SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()
                      AND classid = %s::oid AND objid = %s::oid AND objsubid = 2 AND granted AND mode = 'ExclusiveLock'
                )
                """,
                "The worker no longer owns the daemon lock",
            )

        try:
            try:
                async with timeout(timeout_seconds):
                    await self._configure_session(conn)
            except Error, TimeoutError, StoreConflictError:
                raise WorkerGuardError("Could not configure the worker ownership session") from None

            await verify("SELECT pg_try_advisory_lock(%s, %s)", "Another worker already owns the daemon lock")
            # Recovery and claims use the owning session so a lost session cannot commit either operation.
            yield WorkerQueue(check, partial(_recover_interrupted, conn), partial(_claim_next, conn))
        finally:
            await conn.close()
            if probe is not None:
                probe.cancel()
                await gather(probe, return_exceptions=True)

    async def create_conversation(
        self, actor: Actor, *, title: str, workspace_id: str, target_os: TargetOS
    ) -> Conversation:
        async with self._connection() as conn, conn.cursor(row_factory=class_row(Conversation)) as cursor:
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
        async with self._connection() as conn, conn.cursor(row_factory=class_row(Conversation)) as cursor:
            await cursor.execute(
                SQL("SELECT {} FROM conversations WHERE owner_id = %s ORDER BY created_at DESC, id DESC").format(
                    _CONVERSATION_COLUMNS
                ),
                (actor.owner_id,),
            )
            return tuple(await cursor.fetchall())

    async def get_conversation(self, actor: Actor, conversation_id: str) -> Conversation | None:
        async with self._connection() as conn:
            return await _get_conversation(conn, actor, _uuid(conversation_id))

    async def enqueue(
        self, actor: Actor, request: SubmitRequest, *, expected_binding: tuple[str, TargetOS] | None = None
    ) -> TaskRef:
        conversation_id = _uuid(request.conversation_id)
        if request.deadline_at.utcoffset() is None:
            raise ValueError("The task deadline must be timezone-aware")

        async with self._connection() as conn, conn.transaction():
            conversation = await _get_conversation(conn, actor, conversation_id, lock=expected_binding is not None)
            if conversation is None:
                raise StoreNotFoundError("Conversation not found")

            if expected_binding is not None and (conversation.workspace_id, conversation.target_os) != expected_binding:
                raise StoreConflictError("Conversation workspace binding changed")

            args = (
                conversation_id,
                actor.owner_id,
                request.source,
                request.delivery_key,
                PgJson(request.text),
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
        async with self._connection() as conn:
            return await _get_task(conn, TaskRef(task_id, actor.owner_id))

    async def claim_next(self) -> Job | None:
        async with self._connection() as conn:
            return await _claim_next(conn)

    async def list_history(
        self, actor: Actor, conversation_id: str, after_seq: int = 0
    ) -> tuple[ConversationItem, ...] | None:
        parsed_id = _uuid(conversation_id)
        async with self._connection() as conn, conn.transaction():
            authorized = await conn.execute(
                "SELECT 1 FROM conversations WHERE id = %s AND owner_id = %s FOR KEY SHARE",
                (parsed_id, actor.owner_id),
            )
            if await authorized.fetchone() is None:
                return None

            return await _read_history(conn, parsed_id, after_seq)

    async def history(self, actor: Actor, conversation_id: str) -> HistorySnapshot:
        parsed_id = _uuid(conversation_id)
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            conversation = await _get_conversation(conn, actor, parsed_id)
            if conversation is None:
                raise StoreNotFoundError("Conversation not found")

            summary = await _get_summary(conn, parsed_id)
            boundary = summary.through_seq if summary is not None else 0
            return HistorySnapshot(summary, conversation.last_seq, await _read_history(conn, parsed_id, boundary))

    async def save_summary_if_current(
        self,
        actor: Actor,
        conversation_id: str,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        parsed_id = _uuid(conversation_id)
        async with self._connection() as conn, conn.transaction():
            cursor = await conn.execute(
                "SELECT last_seq FROM conversations WHERE id = %s AND owner_id = %s FOR NO KEY UPDATE",
                (parsed_id, actor.owner_id),
            )
            row = await cursor.fetchone()
            if row is None:
                raise StoreNotFoundError("Conversation not found")

            last_seq: int = row[0]
            current = await _get_summary(conn, parsed_id)
            current_seq = current.through_seq if current is not None else 0
            if last_seq != expected_history_seq or current_seq != expected_summary_seq:
                return False

            if not current_seq < summary.through_seq <= last_seq:
                raise ValueError("The summary must advance through existing history")

            boundary = await conn.execute(
                """
                SELECT 1 FROM history_items AS boundary
                WHERE boundary.conversation_id = %s AND boundary.seq = %s
                  AND (boundary.kind = 'event' OR NOT EXISTS (
                    SELECT 1 FROM history_items AS later
                    WHERE later.conversation_id = boundary.conversation_id AND later.task_id = boundary.task_id
                      AND later.seq > boundary.seq AND later.kind = 'message'
                  ))
                """,
                (parsed_id, summary.through_seq),
            )
            if await boundary.fetchone() is None:
                raise ValueError("The summary boundary must exist and cannot split a turn")

            await conn.execute(
                """
                INSERT INTO summaries (conversation_id, through_seq, text) VALUES (%s, %s, %s)
                ON CONFLICT (conversation_id) DO UPDATE
                SET through_seq = EXCLUDED.through_seq, text = EXCLUDED.text, updated_at = clock_timestamp()
                """,
                (parsed_id, summary.through_seq, summary.text),
            )
            return True

    async def get_message(self, actor: Actor, source: MessageRef) -> MessageRecord | None:
        async with self._connection() as conn, conn.cursor(row_factory=class_row(MessageRecord)) as cursor:
            await cursor.execute(
                """
                SELECT h.seq, h.task_id::text, h.data, h.created_at
                FROM history_items AS h JOIN conversations AS c ON c.id = h.conversation_id
                WHERE c.id = %s AND c.owner_id = %s AND h.seq = %s AND h.kind = 'message'
                """,
                (_uuid(source.conversation), actor.owner_id, source.seq),
            )
            return await cursor.fetchone()

    async def insert_memory(
        self,
        actor: Actor,
        source: MessageRef,
        *,
        visibility: MemoryVisibility,
        content: str,
        embedding: Embedding,
    ) -> MemoryRecord:
        vector = _as_vector(embedding)
        async with self._connection() as conn:
            cursor = await conn.execute(
                """
                INSERT INTO memories (
                    id, source_conversation_id, source_seq, visibility, content, embedding_model, embedding_dim, embedding
                )
                SELECT %s, h.conversation_id, h.seq, %s, %s, %s, %s, %b
                FROM history_items AS h JOIN conversations AS c ON c.id = h.conversation_id
                WHERE c.id = %s AND c.owner_id = %s AND h.seq = %s AND h.kind = 'message'
                RETURNING id::text, source_conversation_id::text
                """,
                (
                    uuid4(),
                    visibility,
                    content,
                    embedding.model,
                    vector.dimensions(),
                    vector,
                    _uuid(source.conversation),
                    actor.owner_id,
                    source.seq,
                ),
            )
            row = await cursor.fetchone()
            if row is None:
                raise StoreNotFoundError("Source message not found")

            return MemoryRecord(
                row[0],
                actor.owner_id,
                MessageRef(row[1], source.seq),
                visibility,
                content,
                Embedding(embedding.model, tuple(vector.to_list())),
            )

    async def search_memories(
        self, actor: Actor, conversation_id: str, embedding: Embedding, *, limit: int
    ) -> tuple[MemoryHit, ...]:
        if not 1 <= limit <= 100:
            raise ValueError("The memory search limit must be between 1 and 100")

        vector = _as_vector(embedding)
        parsed_id = _uuid(conversation_id)
        async with self._connection() as conn, conn.transaction():
            authorized = await conn.execute(
                "SELECT 1 FROM conversations WHERE id = %s AND owner_id = %s FOR KEY SHARE",
                (parsed_id, actor.owner_id),
            )
            if await authorized.fetchone() is None:
                raise StoreNotFoundError("Conversation not found")

            # Normalize at comparison time to keep cosine's float32 accumulation in range.
            cursor = await conn.execute(
                """
                WITH candidates AS MATERIALIZED (
                    SELECT m.id, m.content, m.source_conversation_id, m.source_seq, m.embedding
                    FROM memories AS m JOIN conversations AS c ON c.id = m.source_conversation_id
                    WHERE c.owner_id = %s AND (c.id = %s OR m.visibility = 'owner')
                      AND m.embedding_model = %s AND m.embedding_dim = %s
                )
                SELECT id::text, content, l2_normalize(embedding) <=> l2_normalize(%b) AS distance,
                       source_conversation_id::text, source_seq
                FROM candidates ORDER BY distance, candidates.id LIMIT %s
                """,
                (actor.owner_id, parsed_id, embedding.model, vector.dimensions(), vector, limit),
            )
            return tuple(
                MemoryHit(memory_id, content, distance, MessageRef(conversation, seq))
                for memory_id, content, distance, conversation, seq in await cursor.fetchall()
            )

    async def create_proposal(
        self,
        scope: Scope,
        *,
        tool_name: str,
        arguments_json: str,
        preview: Json,
        policy_version: str,
        workspace_version: str,
        expires_at: datetime,
    ) -> Proposal:
        if expires_at.utcoffset() is None:
            raise ValueError("The proposal expiry must be timezone-aware")

        proposal_id = uuid4()
        preview_json = dumps(preview, allow_nan=False)
        async with self._connection() as conn, conn.transaction():
            task = await _lock_running_scope(conn, scope)
            if task.cancel_requested:
                raise StoreConflictError("The task has a pending cancellation")

            cursor = await conn.execute(
                """
                INSERT INTO proposals (
                    id, origin_task_id, tool_name, arguments_json, preview, policy_version, workspace_version,
                    grants, expires_at
                )
                VALUES (%s, %s, %s, %s, %s::json, %s, %s, %s, %s)
                RETURNING created_at
                """,
                (
                    proposal_id,
                    int(task.id),
                    tool_name,
                    arguments_json,
                    preview_json,
                    policy_version,
                    workspace_version,
                    sorted(scope.grants),
                    expires_at,
                ),
            )
            row = await cursor.fetchone()
            assert row is not None
            return Proposal(
                str(proposal_id),
                scope,
                tool_name,
                arguments_json,
                preview,
                EffectAuthorization(policy_version, workspace_version, scope.grants),
                expires_at,
                row[0],
            )

    async def get_proposal(self, actor: Actor, proposal_id: str) -> Proposal | None:
        async with self._connection() as conn:
            cursor = await conn.execute(
                """
                SELECT p.id::text, t.conversation_id::text, t.id::text, t.workspace_id, t.target_os,
                       p.grants, p.tool_name, p.arguments_json, p.preview, p.policy_version, p.workspace_version,
                       p.expires_at, p.created_at
                FROM proposals AS p JOIN tasks AS t ON t.id = p.origin_task_id
                WHERE p.id = %s AND t.owner_id = %s
                """,
                (_uuid(proposal_id), actor.owner_id),
            )
            row = await cursor.fetchone()
            if row is None:
                return None

            grants = frozenset(row[5])
            return Proposal(
                row[0],
                Scope(actor.owner_id, row[1], row[2], row[3], row[4], grants),
                row[6],
                row[7],
                row[8],
                EffectAuthorization(row[9], row[10], grants),
                row[11],
                row[12],
            )

    async def confirm_and_enqueue(
        self,
        actor: Actor,
        proposal_id: str,
        *,
        source: Channel,
        delivery_key: str,
        deadline_at: datetime,
        authorization: EffectAuthorization | None,
    ) -> TaskRef:
        if deadline_at.utcoffset() is None:
            raise ValueError("The task deadline must be timezone-aware")

        parsed_id = _uuid(proposal_id)
        async with self._connection() as conn, conn.transaction():
            async with conn.cursor(row_factory=class_row(_ScopedTask)) as cursor:
                await cursor.execute(
                    SQL("""
                        SELECT {} FROM tasks WHERE owner_id = %s
                          AND id = (SELECT origin_task_id FROM proposals WHERE id = %s)
                        FOR NO KEY UPDATE
                    """).format(_SCOPED_TASK_COLUMNS),
                    (actor.owner_id, parsed_id),
                )
                origin = await cursor.fetchone()

            if origin is None or parsed_id is None:
                raise StoreNotFoundError("Proposal not found")

            if origin.status != "completed":
                raise StoreConflictError("The proposal's origin task must complete successfully")

            async with conn.cursor(row_factory=class_row(_ProposalAuthorization)) as cursor:
                await cursor.execute(
                    "SELECT policy_version, workspace_version, grants FROM proposals WHERE id = %s FOR NO KEY UPDATE",
                    (parsed_id,),
                )
                approved = await cursor.fetchone()
            assert approved is not None

            previous = await conn.execute(
                "SELECT id::text, source, delivery_key FROM tasks WHERE proposal_id = %s",
                (parsed_id,),
            )
            row = await previous.fetchone()
            if row is not None:
                # The original delivery is replayable even after the approval expires.
                if (row[1], row[2]) != (source, delivery_key):
                    raise StoreConflictError("Proposal already confirmed by a different delivery")

                return TaskRef(row[0], actor.owner_id)

            if authorization is None:
                raise StoreConflictError("Proposal authorization is no longer current")

            conversation = await _get_conversation(conn, actor, UUID(origin.conversation_id), lock=True)
            if conversation is None or (conversation.workspace_id, conversation.target_os) != (
                origin.workspace_id,
                origin.target_os,
            ):
                raise StoreConflictError("Proposal workspace binding changed")

            original_grants = frozenset(approved.grants)
            if (approved.policy_version, approved.workspace_version) != (
                authorization.policy_version,
                authorization.workspace_version,
            ):
                raise StoreConflictError("Proposal policy or workspace version is stale")

            if not (original_grants <= authorization.grants and original_grants <= frozenset(origin.grants)):
                raise StoreConflictError("Proposal permissions are no longer authorized")

            inserted = await conn.execute(
                """
                INSERT INTO tasks (
                    conversation_id, owner_id, source, delivery_key, workspace_id, target_os, grants,
                    deadline_at, kind, proposal_id
                )
                SELECT %s, %s, %s, %s, %s, %s, %s, %s, 'effect', id
                FROM proposals WHERE id = %s AND expires_at > clock_timestamp()
                ON CONFLICT (owner_id, source, delivery_key) DO NOTHING
                RETURNING id::text
                """,
                (
                    UUID(origin.conversation_id),
                    actor.owner_id,
                    source,
                    delivery_key,
                    origin.workspace_id,
                    origin.target_os,
                    approved.grants,
                    deadline_at,
                    parsed_id,
                ),
            )
            row = await inserted.fetchone()
            if row is None:
                raise StoreConflictError("The proposal expired or the delivery key is already in use")

            task_id: str = row[0]
            await _append_effect_event(conn, task_id, "confirmed")
            return TaskRef(task_id, actor.owner_id)

    async def record_intent(self, scope: Scope, tool_name: str, invocation_key: str) -> EffectIntent:
        async with self._connection() as conn, conn.transaction():
            task = await _lock_running_scope(conn, scope)
            async with conn.cursor(row_factory=class_row(EffectRecord)) as cursor:
                await cursor.execute(
                    SQL("SELECT {} FROM effects WHERE task_id = %s AND invocation_key = %s").format(_EFFECT_COLUMNS),
                    (int(task.id), invocation_key),
                )
                existing = await cursor.fetchone()
                if existing is not None:
                    if existing.tool_name != tool_name:
                        raise StoreConflictError("Invocation key already used for a different tool")

                    return EffectIntent(existing, created=False)

                if task.cancel_requested:
                    raise StoreConflictError("The task has a pending cancellation")

                await cursor.execute(
                    SQL("""
                        INSERT INTO effects (id, task_id, invocation_key, tool_name)
                        VALUES (%s, %s, %s, %s)
                        RETURNING {}
                    """).format(_EFFECT_COLUMNS),
                    (uuid4(), int(task.id), invocation_key, tool_name),
                )
                effect = await cursor.fetchone()
                assert effect is not None
                return EffectIntent(effect, created=True)

    async def record_outcome(self, effect_id: str, status: EffectOutcome) -> None:
        if status not in ("succeeded", "failed", "uncertain"):
            raise ValueError("The effect outcome must be terminal")

        parsed_id = _uuid(effect_id)
        async with self._connection() as conn, conn.transaction():
            task = await conn.execute(
                "SELECT 1 FROM tasks WHERE id = (SELECT task_id FROM effects WHERE id = %s) FOR NO KEY UPDATE",
                (parsed_id,),
            )
            if await task.fetchone() is None:
                raise StoreNotFoundError("Effect not found")

            cursor = await conn.execute("SELECT status FROM effects WHERE id = %s", (parsed_id,))
            row = await cursor.fetchone()
            assert row is not None
            if row[0] == status:
                return

            if row[0] != "pending":
                raise StoreConflictError("Effect already finished with a different outcome")

            # A late observation can resolve an intent after the job itself finished as uncertain.
            await conn.execute(
                "UPDATE effects SET status = %s, finished_at = clock_timestamp() WHERE id = %s",
                (status, parsed_id),
            )

    async def has_unresolved_effects(self, task_id: str) -> bool:
        async with self._connection() as conn:
            return await _has_effects(conn, _task_id(task_id), _UNRESOLVED_EFFECTS)

    async def has_effects(self, task_id: str) -> bool:
        async with self._connection() as conn:
            return await _has_effects(conn, _task_id(task_id))

    async def request_cancel(self, actor: Actor, task_id: str) -> TaskStatus | None:
        async with self._connection() as conn, conn.transaction():
            task = await _get_task(conn, TaskRef(task_id, actor.owner_id), lock=True)
            if task is None:
                return None

            if task.status == "queued":
                await _persist_outcome(conn, task, _with_telegram_delivery(task, TaskOutcome("cancelled")), ())
                return "cancelled"

            if task.status == "running" and not task.cancel_requested:
                await conn.execute("UPDATE tasks SET cancel_requested = TRUE WHERE id = %s", (int(task.id),))

            return task.status

    async def is_cancel_requested(self, task: TaskRef) -> bool:
        async with self._connection() as conn:
            cursor = await conn.execute(
                "SELECT cancel_requested FROM tasks WHERE id = %s AND owner_id = %s",
                (_task_id(task.id), task.owner_id),
            )
            row = await cursor.fetchone()
            if row is None:
                raise StoreNotFoundError("Task not found")

            flag: bool = row[0]
            return flag

    async def finish(self, task: TaskRef, outcome: TaskOutcome, *, reconcile: bool = False) -> TerminalStatus:
        async with self._connection() as conn, conn.transaction():
            view = await _get_task(conn, task, lock=True)
            if view is None:
                raise StoreNotFoundError("Task not found")

            if view.status == "queued":
                raise StoreConflictError("A queued task must be claimed before it can finish")

            if view.status == "running" and outcome.status != "uncertain":
                if await _has_effects(conn, int(view.id), _UNRESOLVED_EFFECTS):
                    if not reconcile:
                        raise StoreConflictError("A task with unresolved effects must finish as uncertain")

                    outcome = TaskOutcome("uncertain", error_code="unresolved_effects")
                elif view.cancel_requested and outcome.status != "cancelled":
                    if not reconcile:
                        raise StoreConflictError("The task has a pending cancellation")

                    outcome = TaskOutcome("cancelled", error_code="cancelled")

            # Keep cancellation outcomes written by earlier versions replayable.
            if outcome.status == "cancelled" and view.error_code == CANCELLED_AFTER_EFFECTS:
                outcome = replace(outcome, error_code=CANCELLED_AFTER_EFFECTS)

            if reconcile or outcome.error_code == CANCELLED_AFTER_EFFECTS:
                outcome = _with_telegram_delivery(view, outcome)

            # Store and compare the same JSON text, including escapes and numeric representations.
            messages = tuple(
                dumps(message, sort_keys=True, separators=(",", ":"), allow_nan=False)
                for message in _validate_outcome(view, outcome)
            )
            if view.status != "running":
                await _check_replay(conn, view, outcome, messages)
                return outcome.status

            if outcome.delivery is not None and outcome.delivery.channel != view.source:
                raise ValueError("The delivery channel must match the task source")

            if outcome.status != "completed" and await _has_effects(conn, int(view.id), ("succeeded",)):
                outcome = _with_telegram_delivery(view, outcome, completed_effects=True)

            await _persist_outcome(conn, view, outcome, messages)
            return outcome.status


async def _check_worker_lock(conn: AsyncConnection[TupleRow], query: str) -> bool:
    cursor = await conn.execute(query, _WORKER_LOCK)
    row = await cursor.fetchone()
    assert row is not None
    held: bool = row[0]
    return held


async def _claim_next(conn: AsyncConnection[TupleRow]) -> Job | None:
    async with conn.transaction(), conn.cursor(row_factory=class_row(_ScopedTask)) as cursor:
        await cursor.execute(
            SQL("""
            WITH next_task AS (
                SELECT id FROM tasks WHERE status = 'queued' ORDER BY id LIMIT 1 FOR UPDATE
            )
            UPDATE tasks SET status = 'running', started_at = clock_timestamp()
            WHERE id = (SELECT id FROM next_task)
            RETURNING {}
            """).format(_SCOPED_TASK_COLUMNS)
        )
        task = await cursor.fetchone()
        if task is None:
            return None

        if task.kind == "turn":
            assert task.text is not None
            return TurnJob(task.scope, task.text, task.deadline_at, task.source)

        assert task.proposal_id is not None
        effect = await _get_approved_effect(conn, task.proposal_id)
        return EffectJob(task.scope, effect, task.deadline_at, task.source)


async def _recover_interrupted(conn: AsyncConnection[TupleRow]) -> int:
    async with conn.transaction(), conn.cursor(row_factory=class_row(TaskView)) as cursor:
        await cursor.execute(
            SQL("SELECT {} FROM tasks WHERE status = 'running' ORDER BY id FOR NO KEY UPDATE").format(
                _TASK_VIEW_COLUMNS
            )
        )
        interrupted = await cursor.fetchall()
        for view in interrupted:
            if view.cancel_requested:
                if await _has_effects(conn, int(view.id), _UNRESOLVED_EFFECTS):
                    outcome = TaskOutcome("uncertain", error_code="interrupted_effects")
                else:
                    outcome = TaskOutcome("cancelled", error_code="cancelled")
            elif await _has_effects(conn, int(view.id)):
                outcome = TaskOutcome("uncertain", error_code="interrupted_effects")
            else:
                outcome = TaskOutcome("failed", error_code="interrupted")

            completed_effects = await _has_effects(conn, int(view.id), ("succeeded",))
            await _persist_outcome(
                conn, view, _with_telegram_delivery(view, outcome, completed_effects=completed_effects), ()
            )

        return len(interrupted)


def _uuid(value: str) -> UUID | None:
    try:
        return UUID(value)
    except ValueError:
        return None


def _task_id(value: str) -> int | None:
    if len(value) > 19 or not (value.isascii() and value.isdecimal()):
        return None

    number = int(value)
    return number if 0 < number <= 2**63 - 1 else None


def _as_vector(embedding: Embedding) -> Vector:
    if not embedding.model.strip():
        raise ValueError("The embedding model must identify a compatible embedding space")

    if not 1 <= len(embedding.vector) <= 16_000:
        raise ValueError("The embedding dimension must be between 1 and 16000")

    if any(isinstance(value, bool) or not isinstance(value, (int, float)) for value in embedding.vector):
        raise ValueError("Embedding components must be real numbers")

    try:
        vector = Vector(list(embedding.vector))
    except OverflowError as exc:
        raise ValueError("Embedding components must fit in float32") from exc

    # Conversion can overflow to infinity or round every component to zero.
    components = vector.to_list()
    if not all(map(isfinite, components)) or not any(components):
        raise ValueError("The embedding must be finite and nonzero in float32")

    return vector


async def _get_conversation(
    conn: AsyncConnection[TupleRow], actor: Actor, conversation_id: UUID | None, *, lock: bool = False
) -> Conversation | None:
    query = SQL("SELECT {} FROM conversations WHERE id = %s AND owner_id = %s").format(_CONVERSATION_COLUMNS)
    if lock:
        query += SQL(" FOR NO KEY UPDATE")

    async with conn.cursor(row_factory=class_row(Conversation)) as cursor:
        await cursor.execute(query, (conversation_id, actor.owner_id))
        return await cursor.fetchone()


async def _get_task(conn: AsyncConnection[TupleRow], task: TaskRef, *, lock: bool = False) -> TaskView | None:
    columns: Composable = _TASK_VIEW_COLUMNS
    if not lock:
        columns += SQL("""
            , EXISTS (SELECT 1 FROM effects WHERE task_id = tasks.id AND status = 'succeeded') AS completed_effects
        """)

    query = SQL("SELECT {} FROM tasks WHERE id = %s AND owner_id = %s").format(columns)
    if lock:
        query += SQL(" FOR NO KEY UPDATE")

    async with conn.cursor(row_factory=class_row(TaskView)) as cursor:
        await cursor.execute(query, (_task_id(task.id), task.owner_id))
        return await cursor.fetchone()


async def _get_summary(conn: AsyncConnection[TupleRow], conversation_id: UUID | None) -> Summary | None:
    async with conn.cursor(row_factory=class_row(Summary)) as cursor:
        await cursor.execute("SELECT through_seq, text FROM summaries WHERE conversation_id = %s", (conversation_id,))
        return await cursor.fetchone()


async def _read_history(
    conn: AsyncConnection[TupleRow], conversation_id: UUID | None, after_seq: int
) -> tuple[ConversationItem, ...]:
    cursor = await conn.execute(
        """
        SELECT seq, task_id::text, data, created_at, kind FROM history_items
        WHERE conversation_id = %s AND seq > %s ORDER BY seq
        """,
        (conversation_id, after_seq),
    )
    items: list[ConversationItem] = []
    async for seq, task_id, data, created_at, kind in cursor:
        if kind == "message":
            items.append(MessageRecord(seq, task_id, data, created_at))
        else:
            items.append(
                ApplicationEvent(
                    seq,
                    task_id,
                    data["name"],
                    data["proposal_id"],
                    data["tool_name"],
                    data["result"],
                    data["error_code"],
                    created_at,
                )
            )

    return tuple(items)


async def _lock_running_scope(conn: AsyncConnection[TupleRow], scope: Scope) -> _ScopedTask:
    async with conn.cursor(row_factory=class_row(_ScopedTask)) as cursor:
        await cursor.execute(
            SQL("SELECT {} FROM tasks WHERE id = %s AND owner_id = %s FOR NO KEY UPDATE").format(_SCOPED_TASK_COLUMNS),
            (_task_id(scope.task), scope.owner),
        )
        task = await cursor.fetchone()

    if task is None:
        raise StoreNotFoundError("Task not found")

    if task.status != "running":
        raise StoreConflictError("The task must be running")

    if (scope.conversation, scope.workspace, scope.target_os) != (
        task.conversation_id,
        task.workspace_id,
        task.target_os,
    ) or not scope.grants <= frozenset(task.grants):
        raise StoreConflictError("Scope does not match the persisted task")

    return task


async def _get_approved_effect(conn: AsyncConnection[TupleRow], proposal_id: str) -> ApprovedEffect:
    async with conn.cursor(row_factory=class_row(ApprovedEffect)) as cursor:
        await cursor.execute(
            """
            SELECT id::text AS proposal_id, tool_name, arguments_json, policy_version, workspace_version
            FROM proposals WHERE id = %s
            """,
            (UUID(proposal_id),),
        )
        effect = await cursor.fetchone()
        assert effect is not None  # The job holds a foreign key to the proposal.
        return effect


async def _has_effects(
    conn: AsyncConnection[TupleRow], task_id: int | None, statuses: tuple[EffectStatus, ...] = ()
) -> bool:
    cursor = await conn.execute(
        """
        SELECT EXISTS (
            SELECT 1 FROM effects WHERE task_id = %s AND (%s OR status = ANY(%s))
        )
        """,
        (task_id, not statuses, list(statuses)),
    )
    row = await cursor.fetchone()
    assert row is not None
    exists: bool = row[0]
    return exists


def _validate_outcome(view: TaskView, outcome: TaskOutcome) -> tuple[Obj, ...]:
    if outcome.status == "completed":
        if outcome.final_text is None or outcome.error_code is not None:
            raise ValueError("A completed task requires final text and no error code")

        if view.kind == "effect":
            if outcome.output is not None:
                raise ValueError("An approved effect cannot publish a transcript")

            return ()

        if outcome.output is None:
            raise ValueError("A completed turn requires a transcript")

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


def _with_telegram_delivery(view: TaskView, outcome: TaskOutcome, *, completed_effects: bool = False) -> TaskOutcome:
    if view.source != "telegram":
        return outcome

    if outcome.status == "cancelled" and outcome.error_code == CANCELLED_AFTER_EFFECTS:
        return replace(
            outcome, delivery=DeliveryRequest("telegram", f"The task was cancelled. {COMPLETED_EFFECTS_WARNING}")
        )

    if outcome.delivery is not None:
        if not completed_effects or outcome.delivery.channel != "telegram":
            return outcome

        text = outcome.delivery.text
    else:
        default = {
            "completed": outcome.final_text,
            "failed": "The task failed.",
            "cancelled": "The task was cancelled.",
            "uncertain": "The task stopped with uncertain external effects.",
        }[outcome.status]
        if default is None:
            raise ValueError("A completed task requires final text")

        text = default

    if completed_effects:
        text = f"{text}\n\n{COMPLETED_EFFECTS_WARNING}"

    return replace(outcome, delivery=DeliveryRequest("telegram", text))


async def _persist_outcome(
    conn: AsyncConnection[TupleRow], view: TaskView, outcome: TaskOutcome, messages: tuple[str, ...]
) -> None:
    if view.proposal_id is not None:
        await _append_effect_event(
            conn,
            view.id,
            outcome.status,
            result=outcome.final_text,
            error_code=outcome.error_code,
        )
    elif messages:
        await _append_history(conn, view.conversation_id, view.id, "message", messages)

    final_text = PgJson(outcome.final_text) if outcome.final_text is not None else None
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
            (int(view.id), outcome.delivery.channel, PgJson(outcome.delivery.text)),
        )


async def _append_effect_event(
    conn: AsyncConnection[TupleRow],
    task: str,
    name: EffectEventName,
    *,
    result: str | None = None,
    error_code: str | None = None,
) -> None:
    cursor = await conn.execute(
        """
        SELECT t.conversation_id::text, p.id::text, p.tool_name
        FROM tasks AS t JOIN proposals AS p ON p.id = t.proposal_id
        WHERE t.id = %s
        """,
        (int(task),),
    )
    row = await cursor.fetchone()
    assert row is not None
    conversation, proposal_id, tool_name = row

    data = dumps(
        {
            "name": name,
            "proposal_id": proposal_id,
            "tool_name": tool_name,
            "result": result,
            "error_code": error_code,
        }
    )
    await _append_history(conn, conversation, task, "event", (data,))


async def _append_history(
    conn: AsyncConnection[TupleRow], conversation: str, task: str, kind: str, items: tuple[str, ...]
) -> None:
    conversation_id = UUID(conversation)
    cursor = await conn.execute(
        "UPDATE conversations SET last_seq = last_seq + %s WHERE id = %s RETURNING last_seq",
        (len(items), conversation_id),
    )
    row = await cursor.fetchone()
    assert row is not None  # The locked task's foreign key guarantees the conversation exists.
    first_seq: int = row[0] - len(items) + 1
    task_id = int(task)

    async with conn.cursor() as history:
        await history.executemany(
            "INSERT INTO history_items (conversation_id, seq, task_id, kind, data) VALUES (%s, %s, %s, %s, %s::json)",
            [(conversation_id, seq, task_id, kind, item) for seq, item in enumerate(items, first_seq)],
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
            WHERE conversation_id = %s AND task_id = %s AND kind = 'message' ORDER BY seq
            """,
            (UUID(view.conversation_id), int(view.id)),
        )
        if tuple(row[0] for row in await cursor.fetchall()) != messages:
            raise StoreConflictError("Task already finished with a different transcript")

    async with conn.cursor(row_factory=class_row(DeliveryRequest)) as delivery:
        await delivery.execute("SELECT channel, text FROM deliveries WHERE task_id = %s", (int(view.id),))
        previous = await delivery.fetchone()

    if previous == outcome.delivery:
        return

    # Late journal observations and older deliveries need no rewrite on a replay.
    if (
        view.source == "telegram"
        and outcome.status != "completed"
        and previous == _with_telegram_delivery(view, outcome, completed_effects=True).delivery
        and await _has_effects(conn, int(view.id), ("succeeded",))
    ):
        return

    raise StoreConflictError("Task already finished with a different delivery")
