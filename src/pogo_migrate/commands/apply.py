from __future__ import annotations

import asyncio
import typing as t

from pogo_core.util import migrate

from pogo_migrate.commands.common import Command, add_database_arguments, connect, database_dsn, load, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


def apply(
    *,
    database: str | None = None,
    schema: str | None = None,
    create_schema: bool = False,
    verbose: int = 0,
) -> None:
    """Apply migrations."""
    context = Context(verbose)

    async def apply_() -> None:
        config = load()
        schema_name = schema or config.schema
        async with connect(database_dsn(database, config), schema_name=schema_name, schema_create=create_schema) as db:
            await migrate.apply(db, config.migrations, schema_name=schema_name, logger=context, include_plugins=True)

    with report_errors(context):
        asyncio.run(apply_())


def arguments(parser: argparse.ArgumentParser) -> None:
    add_database_arguments(parser)
    parser.add_argument("--create-schema", action="store_true", help="Create database schema.")


COMMAND = Command("apply", apply, "Apply migrations.", arguments)
