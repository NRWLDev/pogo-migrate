from __future__ import annotations

import asyncio
import typing as t

import tabulate
from pogo_core.migration import topological_sort
from pogo_core.util import sql

from pogo_migrate import exceptions
from pogo_migrate.commands.common import Command, add_database_arguments, connect, database_dsn, load, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


def history(
    *,
    database: str | None = None,
    schema: str | None = None,
    unapplied: bool = False,
    simple: bool = False,
    verbose: int = 0,
) -> None:
    """List migration history.

    If database location is configured, also check applied status of each migration.
    """
    context = Context(verbose)

    async def history_() -> None:
        config = load()

        try:
            connection_string = database_dsn(database, config)
        except exceptions.InvalidConfigurationError:
            connection_string = database
        schema_name = schema or config.schema
        if connection_string:
            async with connect(connection_string, schema_name=schema_name) as db:
                migrations = await sql.read_migrations(
                    config.migrations,
                    db,
                    schema_name=schema_name,
                    include_plugins=True,
                )
        else:
            context.warn("Database connection can not be established, migration status can not be determined.")
            migrations = await sql.read_migrations(
                config.migrations,
                None,
                schema_name=schema_name,
                include_plugins=True,
            )
        migrations = topological_sort([m.load() for m in migrations])

        data = [
            ("A" if m.applied else "U", m.id, "sql" if m.is_sql else "py", m.plugin)
            for m in migrations
            if not unapplied or not m.applied
        ]
        headers = ("STATUS", "ID", "FORMAT", "PLUGIN")
        if not any(d[-1] != "" for d in data):
            data = [d[:-1] for d in data]
            headers = headers[:-1]

        if not simple:
            context.error(tabulate.tabulate(data, headers=headers))
        else:
            for d in data:
                context.error(" ".join(d))

    with report_errors(context):
        asyncio.run(history_())


def arguments(parser: argparse.ArgumentParser) -> None:
    add_database_arguments(parser)
    parser.add_argument("--unapplied", action="store_true", help="Show only unapplied migrations.")
    parser.add_argument("--simple", action="store_true", help="Show raw data without tabulation.")


COMMAND = Command("history", history, "List migration history.", arguments)
