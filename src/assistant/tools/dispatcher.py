from datetime import UTC, datetime, timedelta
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
        definition = self._definitions.get(call.name)
        if definition is None or not self._available(scope, definition, extensions):
            return _error(call.id, "denied", "tool_unavailable", "Tool is not available in the current scope")

        try:
            args = definition.validate(call.arguments)
        except (TypeError, ValueError) as exc:
            return _error(call.id, "invalid_args", "invalid_args", str(exc))

        try:
            return await self._invoke_validated(scope, call, args, extensions, deadline)
        except FatalExecutionError, PersistenceError:
            raise
        except AssistantError as exc:
            return _error(call.id, "failed", exc.failure.code, exc.failure.message)
        except (TypeError, ValueError) as exc:
            return _error(call.id, "invalid_args", "invalid_args", str(exc))

    async def _invoke_validated(
        self,
        scope: Scope,
        call: ToolCall,
        args: Object,
        state: ExtensionState,
        deadline: Deadline,
    ) -> ToolResult:
        definition = self._definitions[call.name]
        name = definition.name
        call_id = call.id

        if _is_workspace_operation(name) and name != "shell_run":
            changed = await self._extensions.ensure_instructions(
                scope, string_arg(args, "path"), state, is_directory=name == "file_tree", deadline=deadline
            )
            if changed and name == "file_replace":
                return _error(call_id, "failed", "instructions_required", "Review newly loaded workspace instructions")

        if definition.approval:
            preview = args if name == "file_replace" else await self._reminders.preview(scope, name, args)
            proposal = await self._proposals.create_proposal(
                scope,
                tool_name=name,
                arguments=args,
                preview=preview,
                expires_at=datetime.now(UTC) + timedelta(seconds=600),
            )

            return ToolResult(
                call_id,
                "proposed",
                {
                    "proposal_id": str(proposal.id),
                    "preview": proposal.preview,
                    "expires_at": proposal.expires_at.isoformat(),
                },
                proposal_id=proposal.id,
            )

        if _is_workspace_operation(name) and name != "file_replace":
            return _result(
                call_id, await self._workspace.execute(scope, WorkspaceRequest(name, args), deadline=deadline)
            )

        if name == "load_skill":
            return ToolResult(
                call_id,
                "ok",
                await self._extensions.load_skill(scope, string_arg(args, "name"), state, deadline=deadline),
            )

        if name == "list_reminders":
            reminders = await self._reminders.list(scope.owner_id)
            return ToolResult(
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
            )

        return _result(call_id, await self._extensions.invoke_mcp(scope, name, args, deadline=deadline))

    @staticmethod
    def _ensure_observed_match(
        observed: tuple[KnownEffectStatus, str] | None,
        status: KnownEffectStatus,
        result_data: Object,
    ) -> None:
        if observed is not None and observed != (status, encode_json(result_data)):
            msg = "effect_outcome_conflict"
            raise FatalExecutionError(msg, "Returned effect outcome differs from observed outcome")

    async def _execute_file_replace(
        self, scope: Scope, proposal: Proposal, arguments: Object, *, deadline: Deadline
    ) -> OperationResult:
        if not self._workspace.available:
            msg = "workspace_unavailable"
            raise FatalExecutionError(msg, "Docker workspace is unavailable")

        intent = await self._journal.record_intent(scope, tool_name=proposal.tool_name, invocation_key=str(proposal.id))
        if not intent.created:
            msg = "effect_already_recorded"
            raise FatalExecutionError(msg, "Existing intent cannot be executed again")

        observed: tuple[KnownEffectStatus, str] | None = None

        async def observe(status: KnownEffectStatus, result_data: Object) -> None:
            nonlocal observed
            if observed is not None:
                self._ensure_observed_match(observed, status, result_data)
                return

            await self._journal.record_outcome(intent.id, status, result_data)
            observed = (status, encode_json(result_data))

        try:
            result = await self._workspace.execute(
                scope, WorkspaceRequest("file_replace", arguments), deadline=deadline, observe=observe
            )
        except OperationCancelledError as exc:
            if exc.result.effect is not None:
                self._ensure_observed_match(observed, exc.result.effect.status, exc.result.effect.result)
            raise

        if result.effect is None:
            msg = "invalid_backend_result"
            raise FatalExecutionError(msg, "File replacement did not report an effect outcome")

        if observed is None:
            await observe(result.effect.status, result.effect.result)
        else:
            self._ensure_observed_match(observed, result.effect.status, result.effect.result)

        return result

    async def execute_approved(self, scope: Scope, proposal: Proposal, *, deadline: Deadline) -> ApprovedResult:
        definition = self._definitions.get(proposal.tool_name)
        same_scope = (
            scope.owner_id == proposal.owner_id
            and scope.conversation_id == proposal.conversation_id
            and scope.authorization == proposal.authorization
        )
        if (
            not same_scope
            or definition is None
            or not definition.approval
            or definition.grant not in scope.authorization.grants
        ):
            msg = "authorization_changed"
            raise FatalExecutionError(msg, "Proposal is not authorized by the current scope")

        arguments = definition.validate(encode_json(proposal.arguments))
        if proposal.tool_name == "file_replace":
            result = await self._execute_file_replace(scope, proposal, arguments, deadline=deadline)
        elif proposal.tool_name in {"create_reminder", "cancel_reminder"}:
            result = await self._reminders.apply(scope, proposal)
        else:
            msg = "invalid_proposal"
            raise FatalExecutionError(msg, "Unsupported confirmed tool")
        if result.effect is None:
            msg = "invalid_backend_result"
            raise FatalExecutionError(msg, "Confirmed tool did not report an effect outcome")

        return ApprovedResult(result.content, result.effect, result.cleanup)
