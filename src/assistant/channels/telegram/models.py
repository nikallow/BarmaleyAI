from dataclasses import dataclass

from assistant.domain.json import Object


@dataclass(frozen=True, slots=True)
class TelegramOwner:
    owner_id: str
    user_id: int
    chat_id: int


@dataclass(frozen=True, slots=True)
class TelegramMessage:
    update_id: int
    user_id: int
    chat_id: int
    chat_type: str
    message_id: int
    text: str


@dataclass(frozen=True, slots=True)
class CallbackMessage:
    bot_id: int
    text: str
    has_button: bool


@dataclass(frozen=True, slots=True)
class TelegramCallback:
    update_id: int
    user_id: int
    chat_id: int
    chat_type: str
    callback_id: str
    message_id: int
    data: str
    origin: CallbackMessage | None = None


@dataclass(frozen=True, slots=True)
class IgnoredUpdate:
    update_id: int


type TelegramUpdate = TelegramMessage | TelegramCallback | IgnoredUpdate


@dataclass(frozen=True, slots=True)
class TelegramReply:
    text: str
    buttons: tuple[Object, ...] = ()
