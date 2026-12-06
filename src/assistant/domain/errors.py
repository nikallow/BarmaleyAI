from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Failure:
    code: str
    message: str


class AssistantError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.failure = Failure(code, message)


class UnavailableError(AssistantError):
    pass


class PersistenceError(UnavailableError):
    pass


class ConflictError(AssistantError):
    pass


class ProtocolError(AssistantError):
    pass


class FatalExecutionError(AssistantError):
    pass
