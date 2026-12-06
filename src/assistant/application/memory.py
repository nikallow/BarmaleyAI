import asyncio

from opentelemetry.trace import Span, Tracer

from assistant.agent.ports import ModelGateway
from assistant.application.ports import MemoryStore
from assistant.domain.errors import AssistantError
from assistant.domain.identity import RequestKey
from assistant.domain.memory import MemoryRecord, MessageRef, Visibility
from assistant.domain.time import Deadline
from assistant.tracing import get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_MEMORY_ERROR_CODES = frozenset(
    {
        "budget_exceeded",
        "gateway_forbidden",
        "gateway_rate_limit",
        "gateway_rejected",
        "gateway_unauthorized",
        "gateway_unavailable",
        "invalid_embedding",
        "invalid_model_response",
        "memory_unavailable",
        "message_not_rememberable",
        "remember_failed",
        "remember_in_progress",
        "remember_uncertain",
        "request_conflict",
        "store_unavailable",
        "unauthorized",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.application.memory")


class MemoryService:
    def __init__(
        self, store: MemoryStore, gateway: ModelGateway, *, owner_id: str, model: str | None, space: str | None
    ) -> None:
        self._store = store
        self._gateway = gateway
        self._owner_id = owner_id
        self._model = model
        self._space = space

    async def replay_remember(self, request: RequestKey, seq: int, visibility: Visibility) -> MemoryRecord | None:
        if request.owner_id != self._owner_id:
            msg = "unauthorized"
            raise AssistantError(msg, "Owner is not authorized")

        return await self._store.replay_remember(request, seq=seq, visibility=visibility)

    async def remember(
        self, request: RequestKey, source: MessageRef, visibility: Visibility = "conversation"
    ) -> MemoryRecord:
        with safe_span(
            _tracer(),
            "memory.remember",
            attributes={"assistant.memory.visibility": visibility, "assistant.task.source": request.channel},
        ) as span:
            try:
                return await self._remember_inner(request, source, visibility, span=span)
            except AssistantError as exc:
                mark_span_error(
                    span, error_code=sanitize_code(exc.failure.code, _MEMORY_ERROR_CODES, fallback="memory_error")
                )
                raise
            except asyncio.CancelledError:
                mark_span_error(span, error_code="cancelled")
                raise

    async def _remember_inner(
        self,
        request: RequestKey,
        source: MessageRef,
        visibility: Visibility,
        *,
        span: Span,
    ) -> MemoryRecord:
        if request.owner_id != self._owner_id:
            msg = "unauthorized"
            raise AssistantError(msg, "Owner is not authorized")
        if self._model is None or self._space is None:
            msg = "memory_unavailable"
            raise AssistantError(msg, "Embedding route is not configured")

        reserved = await self._store.reserve_remember(request, source, visibility, embedding_space=self._space)
        if isinstance(reserved, MemoryRecord):
            set_span_attributes(
                span,
                {"assistant.memory.replayed": True, "assistant.memory.dimension": reserved.dimension},
            )
            return reserved

        try:
            embedding = await self._gateway.embed(
                text=reserved, model=self._model, space=self._space, deadline=Deadline.after(15)
            )
        except AssistantError as exc:
            await self._store.fail_remember(request, code=exc.failure.code, uncertain=True)
            raise

        record = await self._store.finish_remember(request, source, visibility, content=reserved, embedding=embedding)
        set_span_attributes(
            span,
            {"assistant.memory.replayed": False, "assistant.memory.dimension": record.dimension},
        )
        return record
