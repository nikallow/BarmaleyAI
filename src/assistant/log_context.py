from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True, slots=True)
class LogContext:
    """Immutable correlation identifiers attached to structured log records."""

    task_id: int | None = None
    conversation_id: UUID | None = None


_CURRENT_CONTEXT: ContextVar[LogContext | None] = ContextVar("assistant_log_context", default=None)


def current_log_context() -> LogContext | None:
    """Return the active execution log context for the current task, if any."""
    return _CURRENT_CONTEXT.get()


@contextmanager
def bind_log_context(*, task_id: int | None = None, conversation_id: UUID | None = None) -> Generator[LogContext]:
    """Bind task correlation identifiers for the current execution context and reset on exit.

    Yields:
        The active immutable LogContext for the block.
    """
    context = LogContext(task_id=task_id, conversation_id=conversation_id)
    token = _CURRENT_CONTEXT.set(context)

    try:
        yield context
    finally:
        _CURRENT_CONTEXT.reset(token)
