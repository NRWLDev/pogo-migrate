from __future__ import annotations

import asyncio
import typing as t

from pogo_core.util import migrate, sql

from pogo_migrate.commands.common import (
    Command,
    add_database_arguments,
    connect,
    database_dsn,
    load,
    positive_int,
    report_errors,
)
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


def rollback(  # noqa: PLR0913
    *,
    database: str | None = None,
    count: int = 1,
    all_: bool = False,
    plugins: bool = False,
    schema: str | None = None,
    drop_schema: bool = False,
    verbose: int = 0,
) -> None:
    """Rollback one or more migrations, or all of them with --all.

    Only the project's own migrations are rolled back, unless `plugins` includes those of installed plugins.
    """
    context = Context(verbose)

    async def rollback_() -> None:
        config = load()
        schema_name = schema or config.schema
        async with connect(database_dsn(database, config), schema_name=schema_name) as db:
            await migrate.rollback(
                db,
                config.migrations,
                logger=context,
                count=None if all_ else count,
                schema_name=schema_name,
                include_plugins=plugins,
            )

            if drop_schema:
                if await sql.get_applied_migrations(db, schema_name=schema_name):
                    context.error("migrations still exist, can't drop schema.")
                    raise SystemExit(1)

                await sql.drop_schema(db, schema_name=schema_name)

    with report_errors(context):
        asyncio.run(rollback_())


def arguments(parser: argparse.ArgumentParser) -> None:
    add_database_arguments(parser)
    count = parser.add_mutually_exclusive_group()
    count.add_argument("-c", "--count", help="Number of migrations to rollback.", default=1, type=positive_int)
    count.add_argument("--all", help="Rollback all applied migrations.", action="store_true", dest="all_")
    parser.add_argument(
        "--plugins",
        action="store_true",
        help="Include installed plugins' migrations (left out by default).",
    )
    parser.add_argument(
        "--drop-schema",
        action="store_true",
        help="Drop database schema if all migrations rolled back.",
    )


COMMAND = Command("rollback", rollback, "Rollback one or more migrations.", arguments)
