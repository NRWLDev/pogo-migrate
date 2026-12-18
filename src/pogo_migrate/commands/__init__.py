"""The pogo commands, in the order the command line lists them."""

from pogo_migrate.commands import (
    apply,
    clean,
    history,
    init,
    mark,
    migrate_yoyo,
    new,
    remove,
    rollback,
    squash,
    validate,
)
from pogo_migrate.commands.common import Command

COMMANDS: list[Command] = [
    init.COMMAND,
    new.COMMAND,
    history.COMMAND,
    apply.COMMAND,
    rollback.COMMAND,
    remove.COMMAND,
    squash.COMMAND,
    clean.COMMAND,
    validate.COMMAND,
    mark.MARK,
    mark.UNMARK,
    migrate_yoyo.COMMAND,
]

__all__ = ["COMMANDS", "Command"]
