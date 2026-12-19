from __future__ import annotations

import argparse
import asyncio
import os
import re
import sys
import typing as t

from pogo_core import search as search_
from pogo_core.migration import applied_order, topological_sort
from pogo_core.util import sql

from pogo_migrate import exceptions
from pogo_migrate.commands.common import Command, add_database_arguments, connect, database_dsn, load, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import datetime as dt

    from pogo_core.migration import Migration

    from pogo_migrate.config import Config

BOLD = "\033[1m"
CYAN = "\033[36m"
GREEN = "\033[32m"
RED = "\033[1;31m"
RESET = "\033[0m"


class Style:
    """Wrap text in ANSI colours, or leave it plain."""

    def __init__(self, *, enabled: bool) -> None:
        self.enabled = enabled

    def __call__(self, code: str, text: str) -> str:
        return f"{code}{text}{RESET}" if self.enabled and text else text


def use_colour(color: str) -> bool:
    """Colour `always`, `never`, or `auto`: only on a terminal, and not when `NO_COLOR` is set."""
    if color == "auto":
        return sys.stdout.isatty() and "NO_COLOR" not in os.environ
    return color == "always"


def render(
    result: search_.Result,
    pattern: re.Pattern[str],
    *,
    context_lines: int,
    status: str | None,
    style: Style,
) -> list[str]:
    """Render a migration's matches like `git grep --heading -n -C`.

    The migration id (with its applied status when known) heads the matches, grouped by section. Matching lines are
    shown as `<number>: <line>` and context as `<number>- <line>`; context stays within the match's section, and `--`
    separates groups that are not adjacent.
    """
    migration = result.migration
    heading = style(BOLD, migration.id)
    output = [f"{status} {heading}" if status else heading]

    lines = list(search_.lines(migration))
    matched = {m.line_number for m in result.matches}
    shown: set[int] = set()
    for i, (line_number, _line, section) in enumerate(lines):
        if line_number in matched:
            window = range(max(0, i - context_lines), min(len(lines), i + context_lines + 1))
            shown.update(j for j in window if lines[j][2] == section)

    width = len(str(max(lines[i][0] for i in shown)))
    previous: tuple[int, str | None] | None = None
    for i in sorted(shown):
        line_number, line, section = lines[i]
        if previous is None or previous[1] != section:
            if section is not None:
                output.append(style(CYAN, section))
        elif line_number != previous[0] + 1:
            output.append(style(CYAN, "--"))
        if line_number in matched:
            text = pattern.sub(lambda m: style(RED, m.group(0)), line)
            output.append(f"{style(GREEN, str(line_number).rjust(width))}: {text}".rstrip())
        else:
            output.append(f"{style(GREEN, str(line_number).rjust(width))}- {line}".rstrip())
        previous = (line_number, section)

    return output


async def ordered_migrations(
    config: Config,
    *,
    database: str | None,
    schema_name: str,
    context: Context,
) -> tuple[list[Migration], dict[str, dt.datetime] | None]:
    """Read the project's migrations in the order they were applied when a database is configured.

    Returns the migrations and, with a database, when each applied one was applied.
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
        context.warn("Database connection can not be established, migration status can not be determined.")
        migrations = await sql.read_migrations(config.migrations, None, schema_name=schema_name)

    ordered = topological_sort([m.load() for m in migrations])
    return (ordered if applied is None else applied_order(ordered, applied)), applied


def show(  # noqa: PLR0913
    results: list[search_.Result],
    pattern: re.Pattern[str],
    *,
    applied: dict[str, dt.datetime] | None,
    context_lines: int,
    names_only: bool,
    style: Style,
    context: Context,
) -> None:
    """Print the results: each migration's matches, or just the migrations with `names_only`."""
    for i, result in enumerate(results):
        status = None if applied is None else ("A" if result.migration.id in applied else "U")
        if names_only:
            heading = style(BOLD, result.migration.id)
            context.error(f"{status} {heading}" if status else heading)
            continue
        if i:
            context.error("")
        for line in render(result, pattern, context_lines=context_lines, status=status, style=style):
            context.error(line)


def search(  # noqa: PLR0913
    pattern: str,
    *,
    regex: bool = False,
    ignore_case: bool = False,
    context_lines: int = 2,
    names_only: bool = False,
    color: str = "auto",
    database: str | None = None,
    schema: str | None = None,
    verbose: int = 0,
) -> None:
    """Search migrations for text.

    Searches the apply and rollback sections of the project's migrations (python migrations as plain text; plugin
    migrations are not searched). If database location is configured, migrations are shown in the order they were
    applied, then unapplied ones, with their status; otherwise in dependency order.

    Exits with 1 when no migration matches.
    """
    context = Context(verbose)

    async def search_migrations() -> None:
        config = load()
        migrations, applied = await ordered_migrations(
            config,
            database=database,
            schema_name=schema or config.schema,
            context=context,
        )

        try:
            compiled = search_.compile_pattern(pattern, regex=regex, ignore_case=ignore_case)
        except re.error as e:
            msg = f"Invalid regex {pattern!r}: {e}"
            raise ValueError(msg) from e
        results = search_.search(migrations, pattern, regex=regex, ignore_case=ignore_case)

        if not results:
            context.error(f"No migrations match {pattern!r}.")
            raise SystemExit(1)

        show(
            results,
            compiled,
            applied=applied,
            context_lines=context_lines,
            names_only=names_only,
            style=Style(enabled=use_colour(color)),
            context=context,
        )

    with report_errors(context):
        asyncio.run(search_migrations())


def context_count(value: str) -> int:
    count = int(value)
    if count < 0:
        msg = f"invalid count: {value!r}, must be 0 or more"
        raise argparse.ArgumentTypeError(msg)
    return count


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("pattern", help="Text to search for.")
    parser.add_argument("--regex", action="store_true", help="Treat the pattern as a regular expression.")
    parser.add_argument("-i", "--ignore-case", action="store_true", help="Ignore case when matching.")
    parser.add_argument(
        "-C",
        "--context",
        type=context_count,
        default=2,
        dest="context_lines",
        help="Lines of context to show around each match.",
    )
    parser.add_argument("-l", "--names-only", action="store_true", help="Only list the matching migrations.")
    parser.add_argument(
        "--color",
        choices=["auto", "always", "never"],
        default="auto",
        help="Colour the output: auto colours only on a terminal, and not when NO_COLOR is set.",
    )
    add_database_arguments(parser)


COMMAND = Command("search", search, "Search migrations for text.", arguments)
