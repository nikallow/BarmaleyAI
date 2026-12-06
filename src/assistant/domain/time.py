from dataclasses import dataclass
from math import isfinite
from time import monotonic

from assistant.domain.errors import AssistantError


@dataclass(frozen=True, slots=True)
class Deadline:
    at: float

    def __post_init__(self) -> None:
        if not isfinite(self.at):
            msg = "Deadline must be finite"
            raise ValueError(msg)

    @classmethod
    def after(cls, seconds: float) -> Deadline:
        if not isfinite(seconds) or seconds <= 0:
            msg = "Budget must be positive and finite"
            raise ValueError(msg)

        return cls(monotonic() + seconds)

    def remaining(self) -> float:
        return max(0.0, self.at - monotonic())

    def limit(self, seconds: float) -> Deadline:
        return Deadline(min(self.at, Deadline.after(seconds).at))

    def require(self) -> float:
        remaining = self.remaining()
        if remaining <= 0:
            msg = "deadline_exceeded"
            raise AssistantError(msg, "Execution deadline exceeded")

        return remaining
