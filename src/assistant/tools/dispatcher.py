import logging
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import TypeIs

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

_log = logging.getLogger(__name__)


def _elapsed_ms(started_at: float) -> float:
    return round((monotonic() - started_at) * 1000, 3)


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
        if definition is None or not self._available(scope, definition, extensions):
            _log.warning(
                "tool_call_finished",
                extra={
                    "tool_name": safe_name,
                    "status": "denied",
                    "error_code": "tool_unavailable",
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            return _error(call.id, "denied", "tool_unavailable", "Tool is not available in the current scope")

        try:
            args = definition.validate(call.arguments)
        except (TypeError, ValueError) as exc:
            _log.warning(
                "tool_call_finished",
                extra={
                    "tool_name": safe_name,
                    "status": "invalid_args",
                    "error_code": "invalid_args",
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            return _error(call.id, "invalid_args", "invalid_args", str(exc))

        _log.debug(
            "tool_call_started",
            extra={"tool_name": safe_name, "kind": "proposal" if definition.approval else "tool"},
        )

        try:
            result, cleanup = await self._invoke_validated(scope, call, args, extensions, deadline)
        except (FatalExecutionError, PersistenceError) as exc:
            extra: dict[str, object] = {
                "tool_name": safe_name,
                "status": "failed",
                "error_code": exc.failure.code,
                "duration_ms": _elapsed_ms(started_at),
            }
            if exc.failure.code == "cleanup_unconfirmed":
                extra["cleanup"] = "unconfirmed"
            if exc.failure.code == "effect_uncertain":
                extra["effect_status"] = "uncertain"
            _log.error("tool_call_failed", extra=extra)
            raise
        except AssistantError as exc:
            _log.warning(
                "tool_call_finished",
                extra={
                    "tool_name": safe_name,
                    "status": "failed",
                    "error_code": exc.failure.code,
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            return _error(call.id, "failed", exc.failure.code, exc.failure.message)
        except (TypeError, ValueError) as exc:
            _log.warning(
                "tool_call_finished",
                extra={
                    "tool_name": safe_name,
                    "status": "invalid_args",
                    "error_code": "invalid_args",
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            return _error(call.id, "invalid_args", "invalid_args", str(exc))

        self._log_tool_result(safe_name, result, cleanup=cleanup, duration_ms=_elapsed_ms(started_at))
        return result

    @staticmethod
    def _log_tool_result(
        tool_name: str, result: ToolResult, *, cleanup: CleanupStatus | None, duration_ms: float
    ) -> None:
        if result.status == "proposed":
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
        if result.status != "ok":
            code = result.content.get("code")
            if isinstance(code, str):
                extra["error_code"] = code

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
                scope, string_arg(args, "path"), state, deadline=deadline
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
        if not self._workspace.available:
            msg = "workspace_unavailable"
            raise FatalExecutionError(msg, "Docker workspace is unavailable")

        intent = await self._journal.record_intent(scope, tool_name=proposal.tool_name, invocation_key=str(proposal.id))
        if not intent.created:
            msg = "effect_already_recorded"
            raise FatalExecutionError(msg, "Existing intent cannot be executed again")

        return intent

    async def _execute_file_replace(
        self, scope: Scope, proposal: Proposal, arguments: Object, *, deadline: Deadline, started_at: float
    ) -> OperationResult:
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
                await self._journal.record_outcome(intent.id, status, result_data)
                unrecorded = False
                observed = (status, encode_json(result_data))

            try:
                result = await self._workspace.execute(
                    scope, WorkspaceRequest("file_replace", arguments), deadline=deadline, observe=observe
                )
            except OperationCancelledError as exc:
                if exc.result.effect is not None:
                    self._ensure_observed_match(observed, exc.result.effect.status, exc.result.effect.result)
                self._log_interrupted_effect(proposal, exc, observed=observed, duration_ms=_elapsed_ms(started_at))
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
            _log.error(
                "effect_execution_failed",
                extra={
                    "tool_name": "file_replace",
                    "proposal_id": proposal.id,
                    "status": "unrecorded" if unrecorded else "failed",
                    "error_code": exc.failure.code,
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            raise

    @staticmethod
    def _log_interrupted_effect(
        proposal: Proposal,
        exc: OperationCancelledError,
        *,
        observed: tuple[KnownEffectStatus, str] | None,
        duration_ms: float,
    ) -> None:
        effect = exc.result.effect
        is_critical = exc.result.cleanup == "unconfirmed" or (effect is not None and effect.status == "uncertain")
        level = logging.ERROR if is_critical else logging.WARNING
        extra: dict[str, object] = {
            "tool_name": "file_replace",
            "proposal_id": proposal.id,
            "status": "cancelled",
            "cleanup": exc.result.cleanup,
            "duration_ms": duration_ms,
        }
        if effect is not None and observed is not None:
            extra["effect_status"] = effect.status
        elif effect is not None:
            extra["error_code"] = "effect_record_unconfirmed"

        _log.log(level, "effect_execution_interrupted", extra=extra)

    async def execute_approved(self, scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        started_at = monotonic()
        definition = self._definitions.get(proposal.tool_name)
        safe_name = definition.name if definition is not None else "unknown_tool"
        _log.info("effect_execution_started", extra={"tool_name": safe_name, "proposal_id": proposal.id})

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

            arguments = definition.validate(encode_json(proposal.arguments))
        except AssistantError as exc:
            _log.error(
                "effect_execution_failed",
                extra={
                    "tool_name": safe_name,
                    "proposal_id": proposal.id,
                    "status": "failed",
                    "error_code": exc.failure.code,
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            raise
        except TypeError, ValueError:
            _log.error(
                "effect_execution_failed",
                extra={
                    "tool_name": safe_name,
                    "proposal_id": proposal.id,
                    "status": "failed",
                    "error_code": "invalid_args",
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            raise

        if proposal.tool_name == "file_replace":
            result = await self._execute_file_replace(
                scope, proposal, arguments, deadline=deadline, started_at=started_at
            )
        elif proposal.tool_name in {"create_reminder", "cancel_reminder"}:
            try:
                result = await self._reminders.apply(scope, proposal)
                if result.effect is None:
                    msg = "invalid_backend_result"
                    raise FatalExecutionError(msg, "Confirmed tool did not report an effect outcome")
            except AssistantError as exc:
                _log.error(
                    "effect_execution_failed",
                    extra={
                        "tool_name": safe_name,
                        "proposal_id": proposal.id,
                        "status": "failed",
                        "error_code": exc.failure.code,
                        "duration_ms": _elapsed_ms(started_at),
                    },
                )
                raise
        else:
            _log.error(
                "effect_execution_failed",
                extra={
                    "tool_name": safe_name,
                    "proposal_id": proposal.id,
                    "status": "failed",
                    "error_code": "invalid_proposal",
                    "duration_ms": _elapsed_ms(started_at),
                },
            )
            msg = "invalid_proposal"
            raise FatalExecutionError(msg, "Unsupported confirmed tool")

        if result.effect is None:
            msg = "invalid_backend_result"
            raise FatalExecutionError(msg, "Confirmed tool did not report an effect outcome")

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
                "duration_ms": _elapsed_ms(started_at),
            },
        )
        return ApprovedResult(result.content, result.effect, result.cleanup)
