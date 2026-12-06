class TurnError(Exception):
    """A terminal agent failure identified by a stable application error code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


CANCELLED_AFTER_EFFECTS = "cancelled_after_effects"
COMPLETED_EFFECTS_WARNING = "External actions already completed and remain in effect."
