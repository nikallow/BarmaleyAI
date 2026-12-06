from uuid import UUID

from assistant.domain.memory import Visibility


class CommandArgumentError(ValueError):
    pass


def uuid_argument(argument: str, usage: str) -> UUID:
    try:
        return UUID(argument)
    except ValueError:
        msg = f"Usage: {usage} (expected UUID)"
        raise CommandArgumentError(msg) from None


def positive_id(argument: str, command: str) -> int:
    if not argument.isascii() or not argument.isdecimal() or len(argument) > 19 or not 0 < int(argument) < 2**63:
        msg = f"Usage: {command} <id> (expected positive integer)"
        raise CommandArgumentError(msg)

    return int(argument)


def remember_arguments(argument: str) -> tuple[int, Visibility]:
    tokens = argument.split()
    if not tokens or len(tokens) > 2:
        msg = "Usage: /remember <seq> [conversation|owner]"
        raise CommandArgumentError(msg)

    seq = positive_id(tokens[0], "/remember")
    visibility: Visibility = "conversation"
    if len(tokens) == 2:
        if tokens[1] == "owner":
            visibility = "owner"
        elif tokens[1] != "conversation":
            msg = "Visibility must be 'conversation' or 'owner'"
            raise CommandArgumentError(msg)

    return seq, visibility
