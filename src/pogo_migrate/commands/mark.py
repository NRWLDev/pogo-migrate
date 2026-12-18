from __future__ import annotations

import argparse
import asyncio
import typing as t

from pogo_core.migration import topological_sort
from pogo_core.util import sql

from pogo_migrate.commands.common import (
    Command,
    add_database_arguments,
    confirm,
    connect,
    database_dsn,
    load,
    report_errors,
)
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import asyncpg
    from pogo_core.migration import Migration

    from pogo_migrate.config import Config


async def selected_migrations(
    db: asyncpg.Connection,
    config: Config,
    *,
    schema_name: str,
    migration_id: str | None,
) -> list[Migration]:
    """Read the migrations, plugins included, or only `migration_id`, in dependency order."""
    migrations = await sql.read_migrations(config.migrations, db, schema_name=schema_name, include_plugins=True)
    return topological_sort([m.load() for m in migrations if migration_id is None or m.id == migration_id])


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


def mark_arguments(parser: argparse.ArgumentParser, *, verb: str) -> None:
    parser.add_argument("--migration", help=f"Specific migration to {verb}.", dest="migration_id")
    add_database_arguments(parser)
    parser.add_argument(
        "--interactive",
        action=argparse.BooleanOptionalAction,
        help="Confirm all changes.",
        default=True,
    )


MARK = Command(
    "mark",
    mark,
    "Mark migrations as applied, without running.",
    lambda parser: mark_arguments(parser, verb="mark"),
)
UNMARK = Command(
    "unmark",
    unmark,
    "Mark migrations as unapplied, without rolling back.",
    lambda parser: mark_arguments(parser, verb="unmark"),
)
