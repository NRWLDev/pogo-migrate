from __future__ import annotations

import asyncio
import typing as t

from pogo_core.util import sql

from pogo_migrate.commands.common import (
    Command,
    add_mark_arguments,
    confirm,
    connect,
    database_dsn,
    load,
    report_errors,
    selected_migrations,
)
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


def unmark(
    *,
    migration_id: str | None = None,
    database: str | None = None,
    schema: str | None = None,
    interactive: bool = True,
    verbose: int = 0,
) -> None:
    """Mark migrations as unapplied, without rolling back.

    If a migration_id is provided other migrations will be ignored.
    """
    context = Context(verbose)

    async def unmark_() -> None:
        config = load()
        schema_name = schema or config.schema
        async with connect(database_dsn(database, config), schema_name=schema_name) as db, sql.lock(db, context):
            migrations = await selected_migrations(db, config, schema_name=schema_name, migration_id=migration_id)

            async with db.transaction():
                for migration in reversed(migrations):
                    if not migration.applied:
                        continue
                    if interactive and not confirm(f"Unmark {migration.id} as applied?"):
                        break

                    await sql.migration_unapplied(db, migration.id, schema_name=migration.schema_name or schema_name)

    with report_errors(context):
        asyncio.run(unmark_())


def arguments(parser: argparse.ArgumentParser) -> None:
    add_mark_arguments(parser, verb="unmark")


COMMAND = Command("unmark", unmark, "Mark migrations as unapplied, without rolling back.", arguments)
