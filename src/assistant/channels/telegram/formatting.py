from datetime import UTC
from json import dumps

from assistant.channels.telegram.models import TelegramReply
from assistant.domain.delivery import TELEGRAM_TEXT_LIMIT, clip_message
from assistant.domain.memory import HistoryItem
from assistant.domain.tasks import Proposal, TaskView

PAGE_SIZE = 12


def format_preview(proposal: Proposal) -> str:
    tool = dumps(proposal.tool_name, ensure_ascii=True)
    preview = dumps(proposal.preview, ensure_ascii=True, sort_keys=True)
    arguments = dumps(proposal.arguments, ensure_ascii=True, sort_keys=True)
    expires_at = proposal.expires_at.astimezone(UTC).isoformat()

    return (
        f"Proposal {proposal.id}\nTool: {tool}\nExpires: {expires_at}\n"
        f"Preview:\n{preview}\nStored arguments:\n{arguments}"
    )


def format_task(view: TaskView) -> TelegramReply:
    cancellation = "yes" if view.cancel_requested else "no"
    header = (
        f"Task {view.id}: {view.status}\nConversation: {view.conversation_id}\n"
        f"Cancellation requested: {cancellation}\nError code: {view.error_code or '—'}"
    )
    if view.status == "uncertain":
        header += "\nWarning: External actions may have occurred. Check their outcome before repeating the request."

    details = []
    if view.known_effects and view.status in {"failed", "cancelled", "uncertain"}:
        details.append("Known effects: " + "\n".join(view.known_effects))
    if view.final_text is not None:
        details.append(view.final_text)
    if not details:
        return TelegramReply(header)

    body = "\n\n" + "\n\n".join(details)
    if len(header) + len(body) > TELEGRAM_TEXT_LIMIT:
        footer = f"\n\nFull result in CLI: /status {view.id}"
        body = clip_message(body, TELEGRAM_TEXT_LIMIT - len(header) - len(footer)) + footer

    return TelegramReply(header + body)


def format_history_item(item: HistoryItem) -> str:
    prefix = f"{item.seq}  Task {item.task_id}"
    role = item.data.get("role")
    content = item.data.get("content")
    if item.kind == "message" and isinstance(role, str) and isinstance(content, str):
        return f"{prefix}  {role}: {content}"

    return f"{prefix}  {item.kind}: {dumps(item.data, ensure_ascii=False)}"


def format_page(entries: tuple[tuple[str, str], ...], *, command: str, empty: str) -> TelegramReply:
    if not entries:
        return TelegramReply(empty)

    page = ""
    footer = ""
    for index, (cursor, line) in enumerate(entries[:PAGE_SIZE]):
        next_footer = f"\n\nContinue with {command} {cursor}" if index + 1 < len(entries) else ""
        if not page:
            page = clip_message(line, TELEGRAM_TEXT_LIMIT - len(next_footer))
        elif len(page) + len(line) + len(next_footer) + 1 <= TELEGRAM_TEXT_LIMIT:
            page += "\n" + line
        else:
            break

        footer = next_footer

    return TelegramReply(page + footer)
