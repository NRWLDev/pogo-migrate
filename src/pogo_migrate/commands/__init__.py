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
    search,
    squash,
    unmark,
    validate,
)
from pogo_migrate.commands.common import Command

COMMANDS: list[Command] = [
    init.COMMAND,
    new.COMMAND,
    history.COMMAND,
    search.COMMAND,
    apply.COMMAND,
    rollback.COMMAND,
    remove.COMMAND,
    squash.COMMAND,
    clean.COMMAND,
    validate.COMMAND,
    mark.COMMAND,
    unmark.COMMAND,
    migrate_yoyo.COMMAND,
]

__all__ = ["COMMANDS", "Command"]
