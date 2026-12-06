from typing import Never

from assistant.channels.telegram.models import (
    CallbackMessage,
    IgnoredUpdate,
    TelegramCallback,
    TelegramMessage,
    TelegramUpdate,
)
from assistant.domain.errors import ProtocolError
from assistant.domain.json import Json, Object, parse_json

BIGINT_MAX = 2**63 - 1


def invalid_response() -> Never:
    msg = "telegram_invalid_response"
    raise ProtocolError(msg, "Invalid Telegram Bot API response")


def integer(value: Json, *, minimum: int = 1, maximum: int = BIGINT_MAX) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or not minimum <= value <= maximum:
        invalid_response()

    return value


def parse_envelope(body: bytearray, *, max_bytes: int) -> Object:
    try:
        data = parse_json(body.decode("utf-8"), max_bytes=max_bytes)
    except ValueError:
        msg = "telegram_invalid_response"
        raise ProtocolError(msg, "Invalid Telegram Bot API response") from None

    if not isinstance(data, dict):
        invalid_response()
    if "description" in data and not isinstance(data["description"], str):
        invalid_response()

    if data.get("ok") is True and "result" in data and "error_code" not in data and "parameters" not in data:
        return data
    if data.get("ok") is False and "result" not in data:
        integer(data.get("error_code"), minimum=400, maximum=599)
        if "parameters" not in data or isinstance(data["parameters"], dict):
            return data

    return invalid_response()


def _object(value: Json) -> Object:
    if not isinstance(value, dict):
        invalid_response()

    return value


def _string(value: Json) -> str:
    if not isinstance(value, str):
        invalid_response()

    return value


def _identifier(value: Json) -> str:
    result = _string(value)
    if not result:
        invalid_response()

    return result


def _message_location(message: Object) -> tuple[int, str, int, int]:
    chat = _object(message.get("chat"))
    chat_id = integer(chat.get("id"), minimum=-(2**63))
    if chat_id == 0:
        invalid_response()

    return (
        chat_id,
        _identifier(chat.get("type")),
        integer(message.get("message_id"), minimum=0),
        integer(message.get("date"), minimum=0),
    )


def _message(update_id: int, message: Object) -> TelegramMessage | IgnoredUpdate:
    chat_id, chat_type, message_id, date = _message_location(message)
    if date == 0:
        invalid_response()

    text = _string(message["text"]) if "text" in message else None
    sender = integer(_object(message["from"]).get("id")) if "from" in message else None

    if "sender_chat" in message:
        _object(message["sender_chat"])
        return IgnoredUpdate(update_id)
    if sender is None and chat_type == "private":
        invalid_response()
    if sender is None or text is None or message_id == 0:
        return IgnoredUpdate(update_id)

    return TelegramMessage(update_id, sender, chat_id, chat_type, message_id, text)


def _has_callback_button(message: Object, data: str) -> bool:
    if "reply_markup" not in message:
        return False

    rows = _object(message["reply_markup"]).get("inline_keyboard")
    if not isinstance(rows, list) or not all(isinstance(row, list) for row in rows):
        invalid_response()

    return any(_object(button).get("callback_data") == data for row in rows if isinstance(row, list) for button in row)


def _callback_origin(message: Object, data: str) -> CallbackMessage | None:
    if "from" not in message or "text" not in message:
        return None
    if any(field in message for field in ("sender_chat", "forward_origin", "via_bot", "is_automatic_forward")):
        return None

    sender = _object(message["from"])
    if sender.get("is_bot") is not True:
        return None

    return CallbackMessage(integer(sender.get("id")), _string(message["text"]), _has_callback_button(message, data))


def _callback(update_id: int, callback: Object) -> TelegramCallback | IgnoredUpdate:
    callback_id = _identifier(callback.get("id"))
    user_id = integer(_object(callback.get("from")).get("id"))
    if ("data" in callback) == ("game_short_name" in callback):
        invalid_response()

    data = _string(callback["data"]) if "data" in callback else None
    if "game_short_name" in callback:
        _identifier(callback["game_short_name"])

    if "inline_message_id" in callback:
        _identifier(callback["inline_message_id"])
        if "message" in callback:
            invalid_response()
        return IgnoredUpdate(update_id)

    message = _object(callback.get("message"))
    chat_id, chat_type, message_id, date = _message_location(message)
    if data is None:
        return IgnoredUpdate(update_id)

    origin = _callback_origin(message, data) if date > 0 and message_id > 0 else None
    return TelegramCallback(update_id, user_id, chat_id, chat_type, callback_id, message_id, data, origin)


def parse_updates(result: Json, *, offset: int | None, limit: int) -> tuple[TelegramUpdate, ...]:
    if not isinstance(result, list) or len(result) > limit:
        invalid_response()

    updates: list[TelegramUpdate] = []
    previous_id = (offset or 1) - 1
    for item in result:
        update = _object(item)
        update_id = integer(update.get("update_id"), minimum=previous_id + 1, maximum=BIGINT_MAX - 1)
        previous_id = update_id

        match [(kind, value) for kind, value in update.items() if kind != "update_id"]:
            case [("message", value)]:
                updates.append(_message(update_id, _object(value)))
            case [("callback_query", value)]:
                updates.append(_callback(update_id, _object(value)))
            case [(_, value)]:
                _object(value)
                updates.append(IgnoredUpdate(update_id))
            case []:
                updates.append(IgnoredUpdate(update_id))
            case _:
                invalid_response()

    return tuple(updates)
