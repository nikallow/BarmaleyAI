import asyncio
from collections.abc import Awaitable, Callable
from json import dumps
from uuid import UUID, uuid4

from ..application.ports import StoreConflictError, StoreNotFoundError, StoreUnavailableError
from ..application.service import AgentService
from ..config import AuthorizationError, RuntimeSettings
from ..domain import COMPLETED_EFFECTS_WARNING, MessageRecord, Proposal, TaskRef, TaskView

_HELP = """/new [title]              Create and select a conversation
/list                     List conversations
/use <conversation_id>    Select a conversation
/history                  Show the selected conversation's history
/status <task_id>         Show a task's status and result
/cancel <task_id>         Request task cancellation
/confirm <proposal_id>    Review and approve a proposed action (unavailable in demo mode)
/help                     Show this help
/exit                     Close the client
Enter text to submit a turn. Ctrl+C stops waiting. Use /cancel to cancel a task."""

_TERMINAL_ESCAPES = {code: f"\\x{code:02x}" for code in (*range(0x20), *range(0x7F, 0xA0)) if code not in (0x09, 0x0A)}
# Directional controls can also change the apparent order of tool arguments.
_TERMINAL_ESCAPES.update(
    {code: f"\\u{code:04x}" for code in (0x061C, 0x200E, 0x200F, *range(0x202A, 0x202F), *range(0x2066, 0x206A))}
)


class CLI:
    def __init__(
        self, service: AgentService, settings: RuntimeSettings, workspace_id: str, *, demo: bool = False
    ) -> None:
        self._service = service
        self._actor = settings.owner
        self._workspace_id = workspace_id
        self._grants = settings.workspaces[workspace_id].allowed_grants
        self._poll_interval = settings.poll_interval
        self._demo = demo
        self._conversation_id: str | None = None

    def run(self, runner: asyncio.Runner) -> None:
        _write("BarmaleyAI. Use /new or /use to select a conversation, or /help for commands.")
        while True:
            try:
                line = input("> ")
            except EOFError:
                _write()
                return
            except KeyboardInterrupt:
                _write()
                continue

            if not line.strip():
                continue
            if line.strip() == "/exit":
                return

            try:
                result = runner.run(self._handle_line(line))
                if isinstance(result, Proposal):
                    _print_proposal(result)
                    if input("Type yes to confirm: ").strip() != "yes":
                        _write("Approval declined.")
                        continue

                    result = runner.run(self._confirm(result.id))

                if result is not None:
                    _write(f"Submitted task {result.id}.", flush=True)
                    runner.run(self._wait(result))
            except EOFError:
                _write()
                return
            except KeyboardInterrupt:
                _write("\nInterrupted. Submitted tasks continue. Use /status or /cancel with the task ID.")
            except (StoreNotFoundError, StoreConflictError, AuthorizationError, ValueError) as exc:
                _write(f"Error: {exc}")
            except StoreUnavailableError as exc:
                _write(f"Error: {exc} Use /list or /status to check persisted state.")

    async def _handle_line(self, line: str) -> TaskRef | Proposal | None:
        if not line.lstrip().startswith("/"):
            conversation_id = self._selected_conversation()

            async def submit(delivery_key: str) -> TaskRef:
                return await self._service.submit(
                    self._actor,
                    conversation_id,
                    source="cli",
                    delivery_key=delivery_key,
                    text=line,
                    grants=self._grants,
                )

            return await _deliver(submit)

        parts = line.strip().split(maxsplit=1)
        command = parts[0]
        argument = parts[1] if len(parts) == 2 else ""
        if argument and command in {"/list", "/history", "/help", "/exit"}:
            raise ValueError(f"Usage: {command}")

        match command:
            case "/new":
                conversation = await self._service.create_conversation(
                    self._actor, title=argument or "New conversation", workspace_id=self._workspace_id
                )
                self._conversation_id = conversation.id
                _write(f"Selected {conversation.id}  {conversation.title}")
            case "/list":
                conversations = await self._service.list_conversations(self._actor)
                if not conversations:
                    _write("No conversations. Use /new to start one.")

                for conversation in conversations:
                    selected = "*" if conversation.id == self._conversation_id else " "
                    _write(f"{selected} {conversation.id}  {conversation.title}")
            case "/use":
                conversation_id = _uuid_argument(argument, "/use <conversation_id>")
                conversations = await self._service.list_conversations(self._actor)
                for conversation in conversations:
                    if conversation.id == conversation_id:
                        self._conversation_id = conversation.id
                        _write(f"Selected {conversation.id}  {conversation.title}")
                        break
                else:
                    raise StoreNotFoundError("Conversation not found")
            case "/history":
                await self._history()
            case "/status":
                task_id = _task_argument(argument, "/status")
                _print_task(await self._service.get_task(self._actor, task_id))
            case "/cancel":
                task_id = _task_argument(argument, "/cancel")
                status = await self._service.cancel(self._actor, task_id)
                if status == "running":
                    _write(f"Cancellation requested for task {task_id}.")
                else:
                    _print_task(await self._service.get_task(self._actor, task_id))
            case "/confirm":
                if self._demo:
                    raise ValueError("Approval confirmation is unavailable in demo mode")

                proposal_id = _uuid_argument(argument, "/confirm <proposal_id>")
                return await self._service.get_proposal(self._actor, proposal_id)
            case "/help":
                _write(_HELP)
            case _:
                raise ValueError("Unknown command. Use /help.")

        return None

    async def _confirm(self, proposal_id: str) -> TaskRef:
        async def confirm(delivery_key: str) -> TaskRef:
            return await self._service.confirm(self._actor, proposal_id, source="cli", delivery_key=delivery_key)

        return await _deliver(confirm)

    def _selected_conversation(self) -> str:
        if self._conversation_id is None:
            raise ValueError("Select a conversation with /new or /use first")

        return self._conversation_id

    async def _history(self) -> None:
        items = await self._service.list_history(self._actor, self._selected_conversation())
        if not items:
            _write("No history yet.")

        for item in items:
            prefix = f"{item.seq}  Task {item.task_id}"
            if isinstance(item, MessageRecord):
                role = item.data.get("role")
                content = item.data.get("content")
                if isinstance(role, str) and isinstance(content, str) and item.data.keys() == {"role", "content"}:
                    _write(f"{prefix}  {role}: {content}")
                else:
                    _write(f"{prefix}  Message: {dumps(item.data, ensure_ascii=False)}")
            else:
                _write(f"{prefix}  Event: {item.name} {item.tool_name} (proposal {item.proposal_id})")
                if item.result is not None:
                    _write(item.result)
                if item.error_code is not None:
                    _write(f"  {item.error_code}")

    async def _wait(self, task: TaskRef) -> None:
        while True:
            view = await self._service.get_task(self._actor, task.id)
            if view.status not in ("queued", "running"):
                _print_task(view)
                return

            await asyncio.sleep(self._poll_interval)


async def _deliver(send: Callable[[str], Awaitable[TaskRef]]) -> TaskRef:
    key = str(uuid4())
    try:
        return await send(key)
    except StoreUnavailableError as exc:
        if not exc.retryable:
            raise

        # A lost response can hide a committed submission. Retry only the idempotent enqueue.
        return await send(key)


def _uuid_argument(argument: str, usage: str) -> str:
    try:
        return str(UUID(argument))
    except ValueError:
        raise ValueError(f"Usage: {usage} (expected UUID)") from None


def _task_argument(argument: str, command: str) -> str:
    if not argument.isascii() or not argument.isdecimal() or len(argument) > 19 or not 0 < int(argument) < 2**63:
        raise ValueError(f"Usage: {command} <task_id> (expected positive integer)")

    return argument


def _print_task(view: TaskView) -> None:
    error = f" ({view.error_code})" if view.error_code else ""
    requested = " (cancellation requested)" if view.status == "running" and view.cancel_requested else ""
    _write(f"Task {view.id}: {view.status}{error}{requested}  [conversation {view.conversation_id}]")
    if view.final_text is not None:
        _write(view.final_text)
    if view.completed_effects and view.status in ("failed", "cancelled", "uncertain"):
        _write(f"Warning: {COMPLETED_EFFECTS_WARNING}")
    if view.status == "uncertain":
        _write("Warning: External actions may have occurred. Check their outcome before repeating the request.")


def _print_proposal(proposal: Proposal) -> None:
    preview = proposal.preview if isinstance(proposal.preview, str) else dumps(proposal.preview, ensure_ascii=False)
    _write(f"Proposal {proposal.id}\nTool: {proposal.tool_name}\nPreview:\n{preview}")
    _write(f"Stored arguments:\n{proposal.arguments_json}")


def _write(text: str = "", *, flush: bool = False) -> None:
    print(text.translate(_TERMINAL_ESCAPES), flush=flush)
