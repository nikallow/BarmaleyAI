import asyncio
import sys
from collections.abc import Awaitable, Callable
from json import dumps
from uuid import UUID, uuid4

from assistant.application.memory import MemoryService
from assistant.application.service import ApplicationService
from assistant.channels.session import ChannelSession
from assistant.domain.errors import AssistantError, ConflictError, UnavailableError
from assistant.domain.identity import RequestKey
from assistant.domain.memory import MessageRef, Visibility
from assistant.domain.tasks import Proposal, TaskView

_HELP = """/new [title]                       Create and select a conversation
/list                              List conversations
/use <conversation_id>             Select a conversation
/history                           Show the selected conversation's history
/status <task_id>                  Show a task's status and result
/cancel <task_id>                  Request task cancellation
/confirm <proposal_id>             Review and approve a proposed action
/remember <seq> [owner|conversation]  Save a history message to memory
/help                              Show this help
/exit                              Close the client
Enter text to submit a turn. Ctrl+C stops waiting. Use /cancel to cancel a task."""

_TERMINAL_ESCAPES = {code: f"\\x{code:02x}" for code in (*range(0x20), *range(0x7F, 0xA0)) if code not in {0x09, 0x0A}}
# Directional controls can change the apparent order of tool arguments.
_TERMINAL_ESCAPES.update(
    {code: f"\\u{code:04x}" for code in (0x061C, 0x200E, 0x200F, *range(0x202A, 0x202F), *range(0x2066, 0x206A))}
)


class CLI:
    def __init__(
        self,
        service: ApplicationService,
        *,
        owner_id: str,
        memory: MemoryService | None = None,
        poll_interval: float = 0.5,
    ) -> None:
        self._service = service
        self._owner_id = owner_id
        self._memory = memory
        self._poll_interval = poll_interval
        self._session = ChannelSession()

    def _request_key(self, key: str | None = None) -> RequestKey:
        return RequestKey(owner_id=self._owner_id, channel="cli", key=key or str(uuid4()))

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
                self._present_result(runner, runner.run(self._handle_line(line)))
            except EOFError:
                _write()
                return
            except KeyboardInterrupt:
                _write("\nInterrupted. Submitted tasks continue. Use /status or /cancel with the task ID.")
            except UnavailableError as exc:
                _write(f"Error: {exc} Use /list or /status to check persisted state.")
            except (AssistantError, ConflictError, ValueError) as exc:
                _write(f"Error: {exc}")

    def _present_result(self, runner: asyncio.Runner, result: int | Proposal | None) -> None:
        if isinstance(result, Proposal):
            _print_proposal(result)
            if input("Type yes to confirm: ").strip() != "yes":
                _write("Approval declined.")
                return

            result = runner.run(self._confirm(result.id))

        if isinstance(result, int):
            _write(f"Submitted task {result}.", flush=True)
            runner.run(self._wait(result))

    async def _handle_line(self, line: str) -> int | Proposal | None:
        if not line.lstrip().startswith("/"):
            conversation_id = self._session.require_conversation()

            async def submit(request: RequestKey) -> int:
                return await self._service.submit(request, conversation_id, line)

            return await _deliver(self._owner_id, submit)

        parts = line.strip().split(maxsplit=1)
        command = parts[0]
        argument = parts[1] if len(parts) == 2 else ""

        if argument and command in {"/list", "/history", "/help", "/exit"}:
            msg = f"Usage: {command}"
            raise ValueError(msg)

        return await self._handle_command(command, argument)

    async def _handle_command(self, command: str, argument: str) -> Proposal | None:
        match command:
            case "/new":
                await self._new_conversation(argument or "New conversation")
            case "/list":
                await self._list_conversations()
            case "/use":
                await self._select_conversation(_uuid_argument(argument, "/use <conversation_id>"))
            case "/history":
                await self._history()
            case "/status":
                task_id = _task_argument(argument, "/status")
                _print_task(await self._service.status(self._owner_id, task_id))
            case "/cancel":
                await self._cancel(_task_argument(argument, "/cancel"))
            case "/confirm":
                proposal_id = _uuid_argument(argument, "/confirm <proposal_id>")
                return await self._service.proposal(self._owner_id, proposal_id)
            case "/remember":
                await self._remember(argument)
            case "/help":
                _write(_HELP)
            case _:
                msg = "Unknown command. Use /help."
                raise ValueError(msg)

        return None

    async def _new_conversation(self, title: str) -> None:
        async def create(request: RequestKey) -> UUID:
            conversation = await self._service.create_conversation(request, title)

            _write(f"Selected {conversation.id}  {conversation.title}")
            return conversation.id

        self._session.active_conversation = await _deliver(self._owner_id, create)

    async def _list_conversations(self) -> None:
        conversations = await self._service.list_conversations(self._owner_id)
        if not conversations:
            _write("No conversations. Use /new to start one.")

        for conversation in conversations:
            selected = "*" if conversation.id == self._session.active_conversation else " "
            _write(f"{selected} {conversation.id}  {conversation.title}")

    async def _select_conversation(self, conversation_id: UUID) -> None:
        for conversation in await self._service.list_conversations(self._owner_id):
            if conversation.id == conversation_id:
                self._session.active_conversation = conversation.id
                _write(f"Selected {conversation.id}  {conversation.title}")
                return

        raise AssistantError(code="conversation_not_found", message="Conversation not found")

    async def _cancel(self, task_id: int) -> None:
        view = await self._service.cancel(self._request_key(), task_id)
        if view.status == "running":
            _write(f"Cancellation requested for task {task_id}.")
        else:
            _print_task(view)

    async def _confirm(self, proposal_id: UUID) -> int:
        async def confirm(request: RequestKey) -> int:
            return await self._service.confirm(request, proposal_id)

        return await _deliver(self._owner_id, confirm)

    async def _remember(self, argument: str) -> None:
        if self._memory is None:
            msg = "memory_unavailable"
            raise AssistantError(msg, "Memory service is not configured")

        tokens = argument.split()
        if not tokens or len(tokens) > 2:
            msg = "Usage: /remember <seq> [conversation|owner]"
            raise ValueError(msg)

        seq = _task_argument(tokens[0], "/remember")
        visibility: Visibility = "conversation"
        if len(tokens) == 2:
            if tokens[1] == "owner":
                visibility = "owner"
            elif tokens[1] != "conversation":
                msg = "Visibility must be 'conversation' or 'owner'"
                raise ValueError(msg)

        conversation_id = self._session.require_conversation()
        record = await self._memory.remember(
            self._request_key(),
            MessageRef(conversation_id=conversation_id, seq=seq),
            visibility,
        )

        _write(f"Saved memory {record.id} ({record.visibility}, dim={record.dimension}).")

    async def _history(self) -> None:
        conversation_id = self._session.require_conversation()
        items = await self._service.history(self._owner_id, conversation_id)
        if not items:
            _write("No history yet.")
            return

        for item in items:
            prefix = f"{item.seq}  Task {item.task_id}"
            if item.kind == "message":
                role = item.data.get("role")
                content = item.data.get("content")
                if isinstance(role, str) and isinstance(content, str) and item.data.keys() == {"role", "content"}:
                    _write(f"{prefix}  {role}: {content}")
                else:
                    _write(f"{prefix}  Message: {dumps(item.data, ensure_ascii=False)}")
            else:
                name = item.data.get("name", "event")
                _write(f"{prefix}  Event: {name} {dumps(item.data, ensure_ascii=False)}")

    async def _wait(self, task_id: int) -> None:
        while True:
            view = await self._service.status(self._owner_id, task_id)
            if view.status not in {"queued", "running"}:
                _print_task(view)
                return

            await asyncio.sleep(self._poll_interval)


async def _deliver[T](owner_id: str, send: Callable[[RequestKey], Awaitable[T]]) -> T:
    request = RequestKey(owner_id=owner_id, channel="cli", key=str(uuid4()))

    try:
        return await send(request)
    except UnavailableError:
        # A lost response can hide a committed submission. Retry only the idempotent operation with the same key.
        return await send(request)


def _uuid_argument(argument: str, usage: str) -> UUID:
    try:
        return UUID(argument)
    except ValueError:
        msg = f"Usage: {usage} (expected UUID)"
        raise ValueError(msg) from None


def _task_argument(argument: str, command: str) -> int:
    if not argument.isascii() or not argument.isdecimal() or len(argument) > 19 or not 0 < int(argument) < 2**63:
        msg = f"Usage: {command} <id> (expected positive integer)"
        raise ValueError(msg)

    return int(argument)


def _print_task(view: TaskView) -> None:
    error = f" ({view.error_code})" if view.error_code not in {None, ""} else ""
    requested = " (cancellation requested)" if view.status == "running" and view.cancel_requested else ""

    _write(f"Task {view.id}: {view.status}{error}{requested}  [conversation {view.conversation_id}]")
    if view.final_text is not None:
        _write(view.final_text)
    if view.known_effects and view.status in {"failed", "cancelled", "uncertain"}:
        _write("Known effects: " + ", ".join(view.known_effects))
    if view.status == "uncertain":
        _write("Warning: External actions may have occurred. Check their outcome before repeating the request.")


def _print_proposal(proposal: Proposal) -> None:
    preview = dumps(proposal.preview, ensure_ascii=False)
    _write(f"Proposal {proposal.id}\nTool: {proposal.tool_name}\nPreview:\n{preview}")
    _write(f"Stored arguments:\n{proposal.arguments_json}")


def _write(text: str = "", *, flush: bool = False) -> None:
    sys.stdout.write(text.translate(_TERMINAL_ESCAPES) + "\n")
    if flush:
        sys.stdout.flush()
