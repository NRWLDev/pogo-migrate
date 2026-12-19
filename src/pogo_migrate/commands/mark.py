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


def mark(
    *,
    migration_id: str | None = None,
    database: str | None = None,
    schema: str | None = None,
    interactive: bool = True,
    verbose: int = 0,
) -> None:
    """Mark migrations as applied, without running.

    If a migration_id is provided other migrations will be ignored.
    """
    context = Context(verbose)

    async def mark_() -> None:
        config = load()
        schema_name = schema or config.schema
        async with connect(database_dsn(database, config), schema_name=schema_name) as db, sql.lock(db, context):
            migrations = await selected_migrations(db, config, schema_name=schema_name, migration_id=migration_id)

            async with db.transaction():
                for migration in migrations:
                    if migration.applied:
                        continue
                    if interactive and not confirm(f"Mark {migration.id} as applied?"):
                        break

                    # Plugins with their own schema are tracked against it, as pogo-core applies them.
                    await sql.migration_applied(
                        db,
                        migration.id,
                        migration.hash,
                        schema_name=migration.schema_name or schema_name,
                        plugin=migration.plugin,
                    )

    with report_errors(context):
        asyncio.run(mark_())


def arguments(parser: argparse.ArgumentParser) -> None:
    add_mark_arguments(parser, verb="mark")


COMMAND = Command("mark", mark, "Mark migrations as applied, without running.", arguments)
