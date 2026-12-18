from __future__ import annotations

import typing as t
from pathlib import Path

from pogo_core import squash

from pogo_migrate.commands.common import Command, load, read_local_migrations, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


def remove(
    *,
    migration_id: str,
    migrations_location: str | None = None,
    backup: bool = False,
    verbose: int = 0,
) -> None:
    """Remove a migration from the dependency chain."""
    context = Context(verbose)

    with report_errors(context):
        config = load()
        migrations = read_local_migrations(Path(migrations_location) if migrations_location else config.migrations)

        matches = [i for i, migration in enumerate(migrations) if migration.id.startswith(migration_id)]
        if not matches:
            context.error("No migration matches '%s'.", migration_id)
            raise SystemExit(1)
        if len(matches) > 1:
            context.error(
                "'%s' matches %d migrations, use more of the id:\n%s",
                migration_id,
                len(matches),
                "\n".join(f"  {migrations[i].id}" for i in matches),
            )
            raise SystemExit(1)

        i = matches[0]
        next_migration = migrations[i + 1] if i + 1 < len(migrations) else None
        squash.remove(migrations[i], next_migration, logger=context, backup=backup)


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("migration_id", help="Migration id to remove (message can be excluded).")
    parser.add_argument("--migrations-location")
    parser.add_argument("--backup", action="store_true", help="Keep .bak copy of original files.")


COMMAND = Command("remove", remove, "Remove a migration from the dependency chain.", arguments)
