import logging
from base64 import urlsafe_b64encode
from hashlib import sha256
from hmac import compare_digest, digest
from uuid import UUID

from assistant.application.memory import MemoryService
from assistant.application.service import ApplicationService
from assistant.channels.arguments import CommandArgumentError, positive_id, remember_arguments, uuid_argument
from assistant.channels.session import ChannelSession
from assistant.channels.telegram.formatting import (
    PAGE_SIZE,
    format_history_item,
    format_page,
    format_preview,
    format_task,
)
from assistant.channels.telegram.models import TelegramCallback, TelegramMessage, TelegramReply
from assistant.domain.delivery import TELEGRAM_TEXT_LIMIT
from assistant.domain.errors import AssistantError, FatalExecutionError, PersistenceError
from assistant.domain.identity import RequestKey
from assistant.domain.memory import MessageRef

_log = logging.getLogger(__name__)
_HELP = """/new [title] — Create and select a conversation
/list [after_id] — List conversations
/use <id> — Select a conversation
/history [after_seq] — Show a history page
/status <id> — Show a task's status and result
/cancel <id> — Request task cancellation
/confirm <proposal_id> — Review a proposed action
/remember <seq> [conversation|owner] — Save a history message
/help — Show this help
Send text to submit a turn in the selected conversation."""
_USER_ERRORS = {
    "authorization_changed",
    "conversation_not_found",
    "conversation_required",
    "memory_unavailable",
    "message_not_rememberable",
    "proposal_expired",
    "proposal_not_confirmed",
    "proposal_not_found",
    "remember_failed",
    "remember_in_progress",
    "remember_uncertain",
    "request_conflict",
    "task_not_found",
    "workspace_mismatch",
}
_EMBEDDING_ERRORS = {
    "budget_exceeded",
    "gateway_forbidden",
    "gateway_rejected",
    "gateway_unauthorized",
    "gateway_unavailable",
    "gateway_rate_limit",
    "invalid_embedding",
    "invalid_model_response",
}


class TelegramHandler:
    def __init__(self, service: ApplicationService, memory: MemoryService, *, bot_token: str) -> None:
        self._service = service
        self._memory = memory
        self._session = ChannelSession()
        self._approval_key = digest(bot_token.encode(), b"barmaley/telegram/proposal/v1", sha256)

    async def handle(
        self, request: RequestKey, update: TelegramMessage | TelegramCallback, *, bot_id: int
    ) -> TelegramReply:
        try:
            if isinstance(update, TelegramCallback):
                return await self._callback(request, update, bot_id=bot_id)

            return await self._message(request, update.text)
        except CommandArgumentError as error:
            return TelegramReply(str(error))
        except PersistenceError, FatalExecutionError:
            raise
        except AssistantError as error:
            if error.failure.code not in _USER_ERRORS:
                raise

            _log.info("telegram_operation_rejected", extra={"error_code": error.failure.code})
            return TelegramReply(error.failure.message)

    async def _message(self, request: RequestKey, text: str) -> TelegramReply:
        if not text.strip():
            return TelegramReply("Send a non-empty message or use /help.")
        if not text.lstrip().startswith("/"):
            task_id = await self._service.replay_submit(request, text)
            if task_id is None:
                task_id = await self._service.submit(request, self._session.require_conversation(), text)

            return _submitted(task_id)

        parts = text.strip().split(maxsplit=1)
        command = parts[0]
        argument = parts[1] if len(parts) == 2 else ""
        return await self._command(request, command, argument)

    async def _command(self, request: RequestKey, command: str, argument: str) -> TelegramReply:
        owner_id = request.owner_id
        match command:
            case "/start" | "/help":
                reply = _help(command, argument)
            case "/new":
                reply = await self._new(request, argument)
            case "/list":
                reply = await self._list(owner_id, argument)
            case "/use":
                conversation_id = uuid_argument(argument, "/use <conversation_id>")
                conversation = self._session.select(await self._service.list_conversations(owner_id), conversation_id)
                reply = TelegramReply(f"Selected {conversation.id}  {conversation.title}")
            case "/history":
                reply = await self._history(owner_id, argument)
            case "/status":
                reply = format_task(await self._service.status(owner_id, positive_id(argument, command)))
            case "/cancel":
                reply = format_task(await self._service.cancel(request, positive_id(argument, command)))
            case "/confirm":
                reply = await self._review(owner_id, uuid_argument(argument, "/confirm <proposal_id>"))
            case "/remember":
                reply = await self._remember(request, argument)
            case _:
                reply = TelegramReply("Unknown command. Use /help.")

        return reply

    async def _new(self, request: RequestKey, argument: str) -> TelegramReply:
        if len(argument) > 200:
            msg = "Conversation title must contain at most 200 characters."
            raise CommandArgumentError(msg)

        conversation = await self._service.create_conversation(request, argument or "New conversation")
        self._session.active_conversation = conversation.id

        return TelegramReply(f"Selected {conversation.id}  {conversation.title}")

    async def _list(self, owner_id: str, argument: str) -> TelegramReply:
        after = uuid_argument(argument, "/list [after_id]") if argument else None
        conversations = await self._service.list_conversations(owner_id)
        if after is not None:
            for index, conversation in enumerate(conversations):
                if conversation.id == after:
                    conversations = conversations[index + 1 :]
                    break
            else:
                return TelegramReply("Conversation not found. Use /list to restart the list.")

        entries = []
        for conversation in conversations[: PAGE_SIZE + 1]:
            marker = "* " if conversation.id == self._session.active_conversation else ""
            entries.append((str(conversation.id), f"{marker}{conversation.id}  {conversation.title}"))

        return format_page(tuple(entries), command="/list", empty="No more conversations. Use /new to start one.")

    async def _history(self, owner_id: str, argument: str) -> TelegramReply:
        after = positive_id(argument, "/history") if argument else 0
        items = await self._service.history(
            owner_id, self._session.require_conversation(), after_seq=after, limit=PAGE_SIZE + 1
        )
        entries = tuple((str(item.seq), format_history_item(item)) for item in items)

        return format_page(entries, command="/history", empty="No history entries on this page.")

    async def _remember(self, request: RequestKey, argument: str) -> TelegramReply:
        seq, visibility = remember_arguments(argument)
        record = await self._memory.replay_remember(request, seq, visibility)
        if record is None:
            source = MessageRef(self._session.require_conversation(), seq)
            try:
                record = await self._memory.remember(request, source, visibility)
            except PersistenceError, FatalExecutionError:
                raise
            except AssistantError as error:
                if error.failure.code not in _EMBEDDING_ERRORS:
                    raise

                _log.warning("telegram_embedding_failed", extra={"error_code": error.failure.code})
                return TelegramReply("Memory was not saved. The embedding operation has no confirmed result.")

        return TelegramReply(f"Saved memory {record.id} ({record.visibility}, dim={record.dimension}).")

    async def _review(self, owner_id: str, proposal_id: UUID) -> TelegramReply:
        proposal = await self._service.proposal(owner_id, proposal_id)
        text = format_preview(proposal)
        if len(text) > TELEGRAM_TEXT_LIMIT:
            return TelegramReply(f"Proposal {proposal.id} is too long for Telegram. Use /confirm {proposal.id} in CLI.")

        return TelegramReply(text, ({"text": "Confirm", "callback_data": self._approval_data(proposal.id, text)},))

    def _approval_data(self, proposal_id: UUID, text: str) -> str:
        # The signature distinguishes trusted previews from model text and pre-upgrade Confirm buttons.
        tag = digest(self._approval_key, text.encode(), sha256)[:16]
        return f"confirm:{proposal_id.hex}:{urlsafe_b64encode(tag).decode().rstrip('=')}"

    async def _callback(self, request: RequestKey, update: TelegramCallback, *, bot_id: int) -> TelegramReply:
        parts = update.data.split(":")
        match parts:
            case ["review", raw_id] if len(raw_id) == 36:
                return await self._review(request.owner_id, uuid_argument(raw_id, "Review <proposal_id>"))
            case ["confirm", raw_id, tag] if len(raw_id) == 32 and len(tag) == 22 and update.data.isascii():
                origin = update.origin
                if origin is not None and origin.bot_id == bot_id and origin.has_button:
                    proposal_id = uuid_argument(raw_id, "Confirm <proposal_id>")
                    proposal = await self._service.proposal(request.owner_id, proposal_id)
                    text = format_preview(proposal)
                    if (
                        len(text) <= TELEGRAM_TEXT_LIMIT
                        and origin.text == text
                        and compare_digest(update.data, self._approval_data(proposal.id, text))
                    ):
                        return _submitted(await self._service.confirm(request, proposal.id))

        return TelegramReply("This button cannot confirm an action. Open a fresh preview with /confirm <proposal_id>.")


def _help(command: str, argument: str) -> TelegramReply:
    if argument:
        msg = f"Usage: {command}"
        raise CommandArgumentError(msg)

    intro = "BarmaleyAI. Use /new or /use to select a conversation.\n\n" if command == "/start" else ""
    return TelegramReply(intro + _HELP)


def _submitted(task_id: int) -> TelegramReply:
    return TelegramReply(f"Submitted task {task_id}. Use /status {task_id}.")
