"""Set-up and helpers shared by the commands."""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
import sys
import typing as t

import dotenv
from pogo_core.error import BadMigrationError
from pogo_core.migration import Migration, applied_order, topological_sort
from pogo_core.util import sql

from pogo_migrate import exceptions
from pogo_migrate.config import load_config

if t.TYPE_CHECKING:
    import datetime as dt
    from pathlib import Path

    import asyncpg

    from pogo_migrate.config import Config
    from pogo_migrate.context import Context


@dataclasses.dataclass(frozen=True)
class Command:
    """A pogo command: its function, and the arguments it takes."""

    name: str
    func: t.Callable[..., None]
    summary: str
    arguments: t.Callable[[argparse.ArgumentParser], None] = lambda _parser: None


def load() -> Config:
    """Load the environment from a local `.env` and the pogo configuration."""
    dotenv.load_dotenv(dotenv.find_dotenv(usecwd=True), override=False)
    return load_config()


def database_dsn(database: str | None, config: Config) -> str:
    """Return the database given on the command line, or the configured one."""
    return database or config.database_dsn


@contextlib.asynccontextmanager
async def connect(
    connection_string: str,
    *,
    schema_name: str = "public",
    schema_create: bool = False,
) -> t.AsyncGenerator[asyncpg.Connection, None]:
    """Open a pogo connection for a command, and close it afterwards."""
    db = await sql.get_connection(connection_string, schema_name=schema_name, schema_create=schema_create)
    try:
        yield db
    finally:
        await db.close()


def read_local_migrations(location: Path) -> list[Migration]:
    """Load and sort the migration files in `location`, without database state."""
    migrations = [Migration(path.stem, path, set()) for path in location.iterdir() if path.suffix in {".py", ".sql"}]
    return topological_sort([m.load() for m in migrations])


@contextlib.contextmanager
def report_errors(context: Context) -> t.Generator[None]:
    """Report an unexpected error as a message and exit code 1, rather than a traceback.

    A migration that failed to apply or roll back is reported with the error that caused it, such as the database's.
    """
    try:
        yield
    except SystemExit:
        raise
    except Exception as e:
        message = str(e)
        if isinstance(e, BadMigrationError) and e.__cause__ is not None:
            message = f"{message}: {type(e.__cause__).__name__}: {e.__cause__}"
        context.exception(message)
        raise SystemExit(1) from e


def prompt(text: str, default: str | None = None) -> str:
    rv = None
    while rv is None:
        sys.stdout.write(text)
        value = input(": ")
        if value or default is not None:
            rv = value or default
    return rv.lower()


def confirm(text: str, *, default: bool = False) -> bool:
    rv = None
    while rv is None:
        choices = "[Y/n]" if default else "[y/N]"
        value = prompt(f"{text} {choices}", default="y" if default else "n")
        if value in {"y", "yes"}:
            rv = True
        elif value in {"n", "no"}:
            rv = False

    return rv


def positive_int(value: str) -> int:
    """Parse a count of at least 1."""
    try:
        number = int(value)
    except ValueError:
        number = 0
    if number < 1:
        msg = f"must be a whole number of at least 1, got {value!r}"
        raise argparse.ArgumentTypeError(msg)
    return number


def add_database_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the `--database` and `--schema` overrides shared by the commands that connect."""
    parser.add_argument("-d", "--database", help="Database connection string.")
    parser.add_argument("--schema", help="Schema override.")


class HelpFormatter(argparse.RawDescriptionHelpFormatter):
    def _get_help_string(self, action: argparse.Action) -> str | None:
        help_ = action.help
        if help_ and action.default not in {argparse.SUPPRESS, None}:
            help_ += f" (default: {action.default})"
        return help_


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


def add_mark_arguments(parser: argparse.ArgumentParser, *, verb: str) -> None:
    """Add the arguments shared by `mark` and `unmark`."""
    parser.add_argument("--migration", help=f"Specific migration to {verb}.", dest="migration_id")
    add_database_arguments(parser)
    parser.add_argument(
        "--interactive",
        action=argparse.BooleanOptionalAction,
        help="Confirm all changes.",
        default=True,
    )


async def ordered_migrations(
    config: Config,
    *,
    database: str | None,
    schema_name: str,
) -> tuple[list[Migration], dict[str, dt.datetime] | None]:
    """Read the project's migrations in the order they were applied when a database is configured.

    Applied migrations come first, in the order they were applied, then unapplied ones in dependency order; without a
    database, all of them in dependency order. Returns the loaded migrations and, with a database, when each applied one
    was applied (None without).
    """
    try:
        connection_string = database_dsn(database, config)
    except exceptions.InvalidConfigurationError:
        connection_string = database

    applied: dict[str, dt.datetime] | None = None
    if connection_string:
        async with connect(connection_string, schema_name=schema_name) as db:
            migrations = await sql.read_migrations(config.migrations, db, schema_name=schema_name)
            applied = await sql.get_applied_times(db, schema_name=schema_name)
    else:
        migrations = await sql.read_migrations(config.migrations, None, schema_name=schema_name)

    ordered = topological_sort([m.load() for m in migrations])
    return (ordered if applied is None else applied_order(ordered, applied)), applied
