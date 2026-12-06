from dataclasses import dataclass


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
class TelegramCallback:
    update_id: int
    user_id: int
    chat_id: int
    chat_type: str
    callback_id: str
    message_id: int
    data: str


@dataclass(frozen=True, slots=True)
class IgnoredUpdate:
    update_id: int


type TelegramUpdate = TelegramMessage | TelegramCallback | IgnoredUpdate
