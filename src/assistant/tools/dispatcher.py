import asyncio
import logging
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import TypeIs
from uuid import UUID

from opentelemetry.trace import Span, Tracer, get_current_span

from assistant.domain.errors import AssistantError, FatalExecutionError, PersistenceError
from assistant.domain.extensions import ExtensionState
from assistant.domain.identity import Scope
from assistant.domain.json import Object, encode_json
from assistant.domain.messages import ToolCall
from assistant.domain.tasks import Proposal
from assistant.domain.time import Deadline
from assistant.domain.tools import (
    ApprovedResult,
    CleanupStatus,
    EffectIntent,
    KnownEffectStatus,
    OperationCancelledError,
    OperationResult,
    ToolResult,
    ToolStatus,
    WorkspaceOperation,
    WorkspaceRequest,
)
from assistant.tools.catalog import BUILTINS, ToolDefinition, string_arg
from assistant.tools.ports import EffectJournal, Extensions, ProposalStore, ReminderBackend, WorkspaceBackend
from assistant.tracing import elapsed_ms, get_tracer, mark_span_error, safe_span, sanitize_code, set_span_attributes

_log = logging.getLogger(__name__)

_TRUSTED_TOOL_ERROR_CODES = frozenset(
    {
        "ambiguous_match",
        "authorization_changed",
        "cancelled",
        "cleanup_unconfirmed",
        "deadline_exceeded",
        "docker_blocked",
        "docker_unavailable",
        "effect_already_recorded",
        "effect_conflict",
        "effect_not_found",
        "effect_outcome_conflict",
        "effect_record_unconfirmed",
        "effect_uncertain",
        "file_too_large",
        "forbidden_path",
        "input_limit",
        "instructions_required",
        "invalid_argument",
        "invalid_args",
        "invalid_backend_result",
        "invalid_helper_result",
        "invalid_proposal",
        "invalid_request",
        "invalid_utf8",
        "line_too_large",
        "mcp_blocked",
        "mcp_unavailable",
        "nonzero_exit",
        "not_found",
        "output_limit",
        "proposal_expired",
        "proposal_not_found",
        "reminder_not_cancellable",
        "reminder_not_found",
        "request_too_large",
        "resource_limit",
        "runner_error",
        "scope_mismatch",
        "skills_unavailable",
        "store_unavailable",
        "task_not_running",
        "telegram_unavailable",
        "text_not_found",
        "timeout",
        "tool_budget_exceeded",
        "tool_unavailable",
        "unavailable",
        "version_mismatch",
        "workspace_unavailable",
    }
)


def _tracer() -> Tracer:
    return get_tracer("assistant.tools.dispatcher")


def _safe_tool_error_code(raw: object, *, fallback: str = "tool_error") -> str:
    return sanitize_code(raw, _TRUSTED_TOOL_ERROR_CODES, fallback=fallback)


def _is_workspace_operation(name: str) -> TypeIs[WorkspaceOperation]:
    return name in {"file_tree", "file_read", "file_replace", "shell_run"}


def _error(call_id: str, status: ToolStatus, code: str, message: str) -> ToolResult:
    return ToolResult(call_id, status, {"code": code, "message": message})


def _result(call_id: str, result: OperationResult) -> ToolResult:
    if result.effect is not None and result.effect.status == "uncertain":
        msg = "effect_uncertain"
        raise FatalExecutionError(msg, "An effect may have been committed")
    if result.cleanup == "unconfirmed":
        msg = "cleanup_unconfirmed"
        raise FatalExecutionError(msg, "Container cleanup was not confirmed")

    status: ToolStatus = "failed" if result.status == "unavailable" else result.status
    return ToolResult(call_id, status, result.content, result.truncated)


class ToolDispatcher:
    def __init__(
        self,
        workspace: WorkspaceBackend,
        extensions: Extensions,
        reminders: ReminderBackend,
        proposals: ProposalStore,
        journal: EffectJournal,
    ) -> None:
        self._workspace = workspace
        self._extensions = extensions
        self._reminders = reminders
        self._proposals = proposals
        self._journal = journal

        definitions = (*BUILTINS, *extensions.mcp_definitions())
        self._definitions = {definition.name: definition for definition in definitions}
        if len(self._definitions) != len(definitions):
            msg = "Duplicate tool names"
            raise ValueError(msg)

    def _available(self, scope: Scope, definition: ToolDefinition, state: ExtensionState) -> bool:
        if definition.grant is not None and definition.grant not in scope.authorization.grants:
            return False
        if _is_workspace_operation(definition.name):
            return self._workspace.available
        if definition.name == "load_skill":
            return self._extensions.skills_available and bool(state.skills)
        if definition.name == "create_reminder":
            return self._reminders.configured

        return True

    def schemas(self, scope: Scope, extensions: ExtensionState) -> tuple[Object, ...]:
        return tuple(d.schema() for d in self._definitions.values() if self._available(scope, d, extensions))

    async def invoke(
        self, scope: Scope, call: ToolCall, extensions: ExtensionState, *, deadline: Deadline
    ) -> ToolResult:
        started_at = monotonic()
        definition = self._definitions.get(call.name)
        safe_name = definition.name if definition is not None else "unknown_tool"

        with safe_span(_tracer(), "tool.invoke", attributes={"assistant.tool.name": safe_name}) as span:
            if definition is None or not self._available(scope, definition, extensions):
                self._record_tool_failure(span, safe_name, "denied", "tool_unavailable", elapsed_ms(started_at))
                return _error(call.id, "denied", "tool_unavailable", "Tool is not available in the current scope")

            try:
                args = definition.validate(call.arguments)
            except (TypeError, ValueError) as exc:
                self._record_tool_failure(span, safe_name, "invalid_args", "invalid_args", elapsed_ms(started_at))
                return _error(call.id, "invalid_args", "invalid_args", str(exc))

            _log.debug(
                "tool_call_started",
                extra={"tool_name": safe_name, "kind": "proposal" if definition.approval else "tool"},
            )

            try:
                result, cleanup = await self._invoke_validated(scope, call, args, extensions, deadline)
            except (FatalExecutionError, PersistenceError) as exc:
                code = _safe_tool_error_code(exc.failure.code)
                self._record_fatal_tool_failure(span, safe_name, code, elapsed_ms(started_at))
                raise
            except AssistantError as exc:
                code = _safe_tool_error_code(exc.failure.code)
                self._record_tool_failure(span, safe_name, "failed", code, elapsed_ms(started_at))
                return _error(call.id, "failed", exc.failure.code, exc.failure.message)
            except (TypeError, ValueError) as exc:
                self._record_tool_failure(span, safe_name, "invalid_args", "invalid_args", elapsed_ms(started_at))
                return _error(call.id, "invalid_args", "invalid_args", str(exc))
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.tool.status": "cancelled"})
                mark_span_error(span, error_code="cancelled")
                raise

            self._record_tool_result(span, safe_name, result, cleanup=cleanup, duration_ms=elapsed_ms(started_at))
            return result

    @staticmethod
    def _record_fatal_tool_failure(span: Span, tool_name: str, error_code: str, duration_ms: float) -> None:
        cleanup_status: CleanupStatus | None = "unconfirmed" if error_code == "cleanup_unconfirmed" else None
        effect_status: str | None = "uncertain" if error_code == "effect_uncertain" else None
        set_span_attributes(
            span,
            {
                "assistant.tool.status": "failed",
                "assistant.cleanup.status": cleanup_status,
                "assistant.effect.status": effect_status,
            },
        )
        mark_span_error(span, error_code=error_code)

        extra: dict[str, object] = {
            "tool_name": tool_name,
            "status": "failed",
            "error_code": error_code,
            "duration_ms": duration_ms,
        }
        if cleanup_status is not None:
            extra["cleanup"] = cleanup_status
        if effect_status is not None:
            extra["effect_status"] = effect_status
        _log.error("tool_call_failed", extra=extra)

    @staticmethod
    def _record_tool_failure(
        span: Span,
        tool_name: str,
        status: ToolStatus,
        error_code: str,
        duration_ms: float,
    ) -> None:
        set_span_attributes(span, {"assistant.tool.status": status, "assistant.error.code": error_code})
        if status == "failed":
            mark_span_error(span, error_code=error_code)

        _log.warning(
            "tool_call_finished",
            extra={
                "tool_name": tool_name,
                "status": status,
                "error_code": error_code,
                "duration_ms": duration_ms,
            },
        )

    @staticmethod
    def _record_tool_result(
        span: Span,
        tool_name: str,
        result: ToolResult,
        *,
        cleanup: CleanupStatus | None,
        duration_ms: float,
    ) -> None:
        if result.status == "proposed":
            set_span_attributes(
                span,
                {
                    "assistant.tool.status": "proposed",
                    "assistant.proposal.id": str(result.proposal_id) if result.proposal_id is not None else None,
                },
            )
            _log.info(
                "tool_proposal_created",
                extra={
                    "tool_name": tool_name,
                    "status": "proposed",
                    "proposal_id": result.proposal_id,
                    "duration_ms": duration_ms,
                },
            )
            return

        extra: dict[str, object] = {"tool_name": tool_name, "status": result.status, "duration_ms": duration_ms}
        if cleanup is not None:
            extra["cleanup"] = cleanup

        error_code: str | None = None
        if result.status != "ok":
            error_code = _safe_tool_error_code(result.content.get("code"))
            extra["error_code"] = error_code

        set_span_attributes(
            span,
            {
                "assistant.tool.status": result.status,
                "assistant.cleanup.status": cleanup,
                "assistant.error.code": error_code,
            },
        )
        if result.status == "failed":
            mark_span_error(span, error_code=error_code)

        level = logging.INFO if result.status == "ok" else logging.WARNING
        _log.log(level, "tool_call_finished", extra=extra)

    async def _invoke_validated(
        self,
        scope: Scope,
        call: ToolCall,
        args: Object,
        state: ExtensionState,
        deadline: Deadline,
    ) -> tuple[ToolResult, CleanupStatus | None]:
        definition = self._definitions[call.name]
        name = definition.name
        call_id = call.id

        if _is_workspace_operation(name) and name != "shell_run":
            changed = await self._extensions.ensure_instructions(
                scope, string_arg(args, "path"), state, is_directory=name == "file_tree", deadline=deadline
            )
            if changed and name == "file_replace":
                return (
                    _error(call_id, "failed", "instructions_required", "Review newly loaded workspace instructions"),
                    None,
                )

        if definition.approval:
            preview = args if name == "file_replace" else await self._reminders.preview(scope, name, args)
            proposal = await self._proposals.create_proposal(
                scope,
                tool_name=name,
                arguments=args,
                preview=preview,
                expires_at=datetime.now(UTC) + timedelta(seconds=600),
            )

            return (
                ToolResult(
                    call_id,
                    "proposed",
                    {
                        "proposal_id": str(proposal.id),
                        "preview": proposal.preview,
                        "expires_at": proposal.expires_at.isoformat(),
                    },
                    proposal_id=proposal.id,
                ),
                None,
            )

        if _is_workspace_operation(name) and name != "file_replace":
            op_result = await self._workspace.execute(scope, WorkspaceRequest(name, args), deadline=deadline)
            return _result(call_id, op_result), op_result.cleanup

        if name == "load_skill":
            return (
                ToolResult(
                    call_id,
                    "ok",
                    await self._extensions.load_skill(scope, string_arg(args, "name"), state, deadline=deadline),
                ),
                None,
            )

        if name == "list_reminders":
            reminders = await self._reminders.list(scope.owner_id)
            return (
                ToolResult(
                    call_id,
                    "ok",
                    {
                        "reminders": [
                            {
                                "id": str(r.id),
                                "message": r.message,
                                "scheduled_at": r.scheduled_at.isoformat(),
                                "timezone": r.timezone,
                                "status": r.state,
                            }
                            for r in reminders
                        ]
                    },
                ),
                None,
            )

        mcp_result = await self._extensions.invoke_mcp(scope, name, args, deadline=deadline)
        return _result(call_id, mcp_result), mcp_result.cleanup

    @staticmethod
    def _ensure_observed_match(
        observed: tuple[KnownEffectStatus, str] | None,
        status: KnownEffectStatus,
        result_data: Object,
    ) -> None:
        if observed is not None and observed != (status, encode_json(result_data)):
            msg = "effect_outcome_conflict"
            raise FatalExecutionError(msg, "Returned effect outcome differs from observed outcome")

    async def _begin_file_replace_intent(self, scope: Scope, proposal: Proposal) -> EffectIntent:
        with safe_span(
            _tracer(),
            "effect.record_intent",
            attributes={"assistant.tool.name": "file_replace", "assistant.proposal.id": str(proposal.id)},
        ) as span:
            if not self._workspace.available:
                mark_span_error(span, error_code="workspace_unavailable")
                msg = "workspace_unavailable"
                raise FatalExecutionError(msg, "Docker workspace is unavailable")

            try:
                intent = await self._journal.record_intent(
                    scope, tool_name=proposal.tool_name, invocation_key=str(proposal.id)
                )
            except AssistantError as exc:
                mark_span_error(span, error_code=_safe_tool_error_code(exc.failure.code))
                raise
            except asyncio.CancelledError:
                mark_span_error(span, error_code="cancelled")
                raise

            set_span_attributes(
                span,
                {"assistant.effect.created": intent.created, "assistant.effect.status": intent.status},
            )
            if not intent.created:
                mark_span_error(span, error_code="effect_already_recorded")
                msg = "effect_already_recorded"
                raise FatalExecutionError(msg, "Existing intent cannot be executed again")

            return intent

    async def _record_effect_outcome(
        self, proposal_id: UUID, effect_id: UUID, status: KnownEffectStatus, result_data: Object
    ) -> None:
        with safe_span(
            _tracer(),
            "effect.record_outcome",
            attributes={
                "assistant.tool.name": "file_replace",
                "assistant.proposal.id": str(proposal_id),
                "assistant.effect.status": status,
            },
        ) as span:
            try:
                await self._journal.record_outcome(effect_id, status, result_data)
            except AssistantError as exc:
                set_span_attributes(span, {"assistant.effect.recorded": False})
                mark_span_error(span, error_code=_safe_tool_error_code(exc.failure.code))
                raise
            except asyncio.CancelledError:
                set_span_attributes(span, {"assistant.effect.recorded": False})
                mark_span_error(span, error_code="cancelled")
                raise

            set_span_attributes(span, {"assistant.effect.recorded": True})

    @staticmethod
    def _record_effect_failure(
        span: Span,
        proposal: Proposal,
        *,
        status: str,
        error_code: str,
        duration_ms: float,
    ) -> None:
        tool_name = (
            proposal.tool_name
            if proposal.tool_name in {"file_replace", "create_reminder", "cancel_reminder"}
            else "unknown_tool"
        )
        set_span_attributes(span, {"assistant.tool.status": status})
        mark_span_error(span, error_code=error_code)
        _log.error(
            "effect_execution_failed",
            extra={
                "tool_name": tool_name,
                "proposal_id": proposal.id,
                "status": status,
                "error_code": error_code,
                "duration_ms": duration_ms,
            },
        )

    async def _execute_file_replace(
        self,
        scope: Scope,
        proposal: Proposal,
        arguments: Object,
        *,
        deadline: Deadline,
        started_at: float,
    ) -> OperationResult:
        span = get_current_span()
        unrecorded = False

        async def run() -> OperationResult:
            nonlocal unrecorded
            intent = await self._begin_file_replace_intent(scope, proposal)
            observed: tuple[KnownEffectStatus, str] | None = None

            async def observe(status: KnownEffectStatus, result_data: Object) -> None:
                nonlocal observed, unrecorded
                if observed is not None:
                    self._ensure_observed_match(observed, status, result_data)
                    return

                unrecorded = True
                await self._record_effect_outcome(proposal.id, intent.id, status, result_data)
                unrecorded = False
                observed = (status, encode_json(result_data))

            try:
                result = await self._workspace.execute(
                    scope, WorkspaceRequest("file_replace", arguments), deadline=deadline, observe=observe
                )
            except OperationCancelledError as exc:
                if exc.result.effect is not None:
                    self._ensure_observed_match(observed, exc.result.effect.status, exc.result.effect.result)
                self._record_interrupted_effect(
                    span, proposal, exc, observed=observed, duration_ms=elapsed_ms(started_at)
                )
                raise

            if result.effect is None:
                msg = "invalid_backend_result"
                raise FatalExecutionError(msg, "File replacement did not report an effect outcome")

            if observed is None:
                await observe(result.effect.status, result.effect.result)
            else:
                self._ensure_observed_match(observed, result.effect.status, result.effect.result)

            return result

        try:
            return await run()
        except AssistantError as exc:
            self._record_effect_failure(
                span,
                proposal,
                status="unrecorded" if unrecorded else "failed",
                error_code=_safe_tool_error_code(exc.failure.code),
                duration_ms=elapsed_ms(started_at),
            )
            raise

    @staticmethod
    def _record_interrupted_effect(
        span: Span,
        proposal: Proposal,
        exc: OperationCancelledError,
        *,
        observed: tuple[KnownEffectStatus, str] | None,
        duration_ms: float,
    ) -> None:
        effect = exc.result.effect
        is_critical = exc.result.cleanup == "unconfirmed" or (effect is not None and effect.status == "uncertain")
        level = logging.ERROR if is_critical else logging.WARNING
        observed_status = effect.status if effect is not None and observed is not None else None
        error_code = "effect_record_unconfirmed" if effect is not None and observed is None else "cancelled"

        set_span_attributes(
            span,
            {
                "assistant.tool.status": "cancelled",
                "assistant.cleanup.status": exc.result.cleanup,
                "assistant.effect.status": observed_status,
            },
        )
        mark_span_error(span, error_code=error_code)

        extra: dict[str, object] = {
            "tool_name": "file_replace",
            "proposal_id": proposal.id,
            "status": "cancelled",
            "cleanup": exc.result.cleanup,
            "duration_ms": duration_ms,
        }
        if observed_status is not None:
            extra["effect_status"] = observed_status
        elif effect is not None:
            extra["error_code"] = "effect_record_unconfirmed"

        _log.log(level, "effect_execution_interrupted", extra=extra)

    async def execute_approved(self, scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        started_at = monotonic()
        definition = self._definitions.get(proposal.tool_name)
        safe_name = definition.name if definition is not None else "unknown_tool"

        with safe_span(
            _tracer(),
            "tool.execute_approved",
            attributes={"assistant.tool.name": safe_name, "assistant.proposal.id": str(proposal.id)},
        ) as span:
            _log.info("effect_execution_started", extra={"tool_name": safe_name, "proposal_id": proposal.id})
            arguments = self._validate_approved_proposal(scope, proposal, definition, span=span, started_at=started_at)
            result = await self._run_approved_action(
                scope, proposal, arguments, deadline=deadline, started_at=started_at
            )
            return self._finish_approved_result(
                result, safe_name=safe_name, proposal=proposal, span=span, started_at=started_at
            )

    def _validate_approved_proposal(
        self,
        scope: Scope,
        proposal: Proposal,
        definition: ToolDefinition | None,
        *,
        span: Span,
        started_at: float,
    ) -> Object:
        same_scope = (
            scope.owner_id == proposal.owner_id
            and scope.conversation_id == proposal.conversation_id
            and scope.authorization == proposal.authorization
        )
        try:
            if (
                not same_scope
                or definition is None
                or not definition.approval
                or definition.grant not in scope.authorization.grants
            ):
                msg = "authorization_changed"
                raise FatalExecutionError(msg, "Proposal is not authorized by the current scope")

            return definition.validate(encode_json(proposal.arguments))
        except AssistantError as exc:
            self._record_effect_failure(
                span,
                proposal,
                status="failed",
                error_code=_safe_tool_error_code(exc.failure.code),
                duration_ms=elapsed_ms(started_at),
            )
            raise
        except TypeError, ValueError:
            self._record_effect_failure(
                span,
                proposal,
                status="failed",
                error_code="invalid_args",
                duration_ms=elapsed_ms(started_at),
            )
            raise

    async def _run_approved_action(
        self,
        scope: Scope,
        proposal: Proposal,
        arguments: Object,
        *,
        deadline: Deadline,
        started_at: float,
    ) -> OperationResult:
        span = get_current_span()
        if proposal.tool_name == "file_replace":
            return await self._execute_file_replace(
                scope, proposal, arguments, deadline=deadline, started_at=started_at
            )
        if proposal.tool_name in {"create_reminder", "cancel_reminder"}:
            try:
                result = await self._reminders.apply(scope, proposal)
                if result.effect is None:
                    msg = "invalid_backend_result"
                    raise FatalExecutionError(msg, "Confirmed tool did not report an effect outcome")
            except AssistantError as exc:
                self._record_effect_failure(
                    span,
                    proposal,
                    status="failed",
                    error_code=_safe_tool_error_code(exc.failure.code),
                    duration_ms=elapsed_ms(started_at),
                )
                raise
            return result

        self._record_effect_failure(
            span,
            proposal,
            status="failed",
            error_code="invalid_proposal",
            duration_ms=elapsed_ms(started_at),
        )
        msg = "invalid_proposal"
        raise FatalExecutionError(msg, "Unsupported confirmed tool")

    @staticmethod
    def _finish_approved_result(
        result: OperationResult,
        *,
        safe_name: str,
        proposal: Proposal,
        span: Span,
        started_at: float,
    ) -> ApprovedResult:
        if result.effect is None:
            msg = "invalid_backend_result"
            raise FatalExecutionError(msg, "Confirmed tool did not report an effect outcome")

        set_span_attributes(
            span,
            {
                "assistant.tool.status": result.status,
                "assistant.effect.status": result.effect.status,
                "assistant.cleanup.status": result.cleanup,
            },
        )
        if result.cleanup == "unconfirmed":
            mark_span_error(span, error_code="cleanup_unconfirmed")
        elif result.effect.status in {"failed", "uncertain"}:
            mark_span_error(span, error_code=f"effect_{result.effect.status}")

        level = (
            logging.ERROR
            if result.effect.status == "uncertain" or result.cleanup == "unconfirmed"
            else (logging.WARNING if result.effect.status == "failed" else logging.INFO)
        )
        _log.log(
            level,
            "effect_execution_finished",
            extra={
                "tool_name": safe_name,
                "proposal_id": proposal.id,
                "status": result.status,
                "effect_status": result.effect.status,
                "cleanup": result.cleanup,
                "duration_ms": elapsed_ms(started_at),
            },
        )
        return ApprovedResult(result.content, result.effect, result.cleanup)
