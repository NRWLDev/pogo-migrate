from __future__ import annotations

import asyncio
import typing as t
from pathlib import Path
from unittest import mock

from pogo_core import squash
from pogo_core.migration import read_sql_migration

from pogo_migrate.commands.common import Command, load, read_local_migrations, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse

    from pogo_core.migration import Migration


def python_statements(context: Context, migration: Migration) -> list[str]:
    """Run a python migration against a mock connection, and return the sql it executes."""
    context.error(
        "Running python migration %s against a mock connection, side effects outside the database still happen.",
        migration.id,
    )
    db = mock.Mock()
    db.execute = mock.AsyncMock(return_value=None)
    db.fetch = mock.AsyncMock(return_value=[mock.MagicMock()])
    db.fetchrow = mock.AsyncMock(return_value=mock.MagicMock())
    db.fetchval = mock.AsyncMock(return_value=mock.MagicMock())

    for name, func in (("apply", migration.apply), ("rollback", migration.rollback)):
        try:
            asyncio.run(func(db))
        except Exception:  # noqa: BLE001
            context.stacktrace()
            context.warn("Can't validate python migration %s (%s), skipping...", migration.id, name)

    calls = [*db.execute.call_args_list, *db.fetch.call_args_list, *db.fetchrow.call_args_list]
    calls += db.fetchval.call_args_list
    return [c.kwargs.get("query") or c.args[0] for c in calls]


def validate(
    *,
    migrations_location: str | None = None,
    verbose: int = 0,
) -> None:
    """Validate migrations [EXPERIMENTAL].

    Best effort pass through to make sure identifiers aren't keywords.

    Python migrations are run, against a mock connection, to find their sql:
    anything else they do (network calls, file writes, ...) really happens.
    """
    context = Context(verbose)

    with report_errors(context):
        config = load()
        migrations = read_local_migrations(Path(migrations_location) if migrations_location else config.migrations)

        for migration in migrations:
            if migration.is_sql:
                parsed_migration = read_sql_migration(migration.path)
                statements = parsed_migration.apply_statements + parsed_migration.rollback_statements
            else:
                statements = python_statements(context, migration)

            for statement in statements:
                try:
                    parsed = squash.parse_sqlglot(statement, logger=context)
                except squash.ParseError as e:
                    context.exception("%s: %s", migration.id, str(e))
                    context.warn(statement)
                    continue

                if parsed.statement_type in ("CREATE", "ALTER", "DROP") and parsed.identifier is None:
                    context.error(
                        "Can not extract table from DDL statement in migration %s, check that table name is not a reserved word.",
                        migration.id,
                    )
                    context.warn(statement)


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--migrations-location")


COMMAND = Command("validate", validate, "Validate migrations [EXPERIMENTAL].", arguments)
