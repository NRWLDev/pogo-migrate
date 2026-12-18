from __future__ import annotations

import dataclasses
import typing as t
from collections import defaultdict
from pathlib import Path

from pogo_core import squash
from pogo_core.migration import read_sql_migration

from pogo_migrate.commands.common import Command, confirm, load, read_local_migrations, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse

    from pogo_core.migration import Migration
    from pogo_core.squash import ParsedStatement

DDL = ("CREATE", "ALTER", "DROP")


@dataclasses.dataclass(frozen=True)
class SquashOptions:
    backup: bool = False
    source: bool = False
    prompt_update: bool = False
    prompt_skip: bool = False


@dataclasses.dataclass
class Batch:
    """Consecutive squashable migrations, written as one."""

    depends: str | None = None
    latest: Migration | None = None
    applies: dict[str, list[str]] = dataclasses.field(default_factory=lambda: defaultdict(list))
    rollbacks: dict[str, list[list[str]]] = dataclasses.field(default_factory=lambda: defaultdict(list))
    squashed: list[str] = dataclasses.field(default_factory=list)


def group_statements(
    context: Context,
    migration: Migration,
    statements: list[str],
    *,
    source: bool,
    keep: t.Callable[[list[str], int, ParsedStatement], bool] = lambda _statements, _i, _parsed: True,
) -> dict[str, list[str]]:
    """Group a migration's statements by the table they change; other statements under `__data` if kept."""
    grouped: dict[str, list[str]] = defaultdict(list)
    for i, statement in enumerate(statements):
        try:
            parsed = squash.parse_sqlglot(statement, logger=context)
        except squash.ParseError as e:  # pragma: no cover
            context.exception("%s: %s", migration.id, str(e))
            context.warn(statement)
            raise SystemExit(1) from e

        if source:
            parsed.statement = f"{parsed.statement} -- source: {migration.id}"

        if parsed.statement_type in DDL:
            if not parsed.identifier:
                context.error("Can not extract table from DDL statement in migration %s", migration.id)
                context.warn(statement)
                raise SystemExit(1)
            grouped[parsed.identifier].append(parsed.statement)
        elif keep(statements, i, parsed):
            grouped["__data"].append(parsed.statement)

    return grouped


def confirm_update(context: Context) -> t.Callable[[list[str], int, ParsedStatement], bool]:
    """Keep data statements, asking first for each UPDATE (shown with its neighbours)."""

    def keep(statements: list[str], i: int, parsed: ParsedStatement) -> bool:
        if parsed.statement_type != "UPDATE":
            return True
        context.error("")
        if i > 0:
            context.error("   %s", statements[i - 1])
        context.error(">> %s", statements[i])
        if i + 1 < len(statements):
            context.error("   %s", statements[i + 1])
        context.error("")
        return confirm("Include update statement", default=True)

    return keep


def write_batch(batch: Batch, replaced: dict[str, dict[str, Migration]]) -> None:
    """Write a batch of squashed migrations into its latest migration, if it squashed more than one."""
    if not (batch.applies or batch.rollbacks) or batch.latest is None:
        return

    new = squash.write(batch.applies, batch.rollbacks, batch.latest, batch.depends, batch.squashed)
    if new is None:
        # A single migration squashed into itself is left as it is.
        del replaced[batch.latest.id]
    else:
        replaced[batch.latest.id]["new"] = new


def skip_unsquashable(
    context: Context,
    migrations: list[Migration],
    idx: int,
    options: SquashOptions,
) -> bool:
    """Offer to show and remove a migration that can't be squashed; return whether it was removed."""
    migration = migrations[idx]
    if confirm(f"View unsquashable migration {migration.id}", default=True):
        context.error(migration.path.read_text())

    if not confirm(f"Remove unsquashable migration {migration.id}", default=False):
        return False

    next_migration = migrations[idx + 1] if idx + 1 < len(migrations) else None
    squash.remove(migration, next_migration, logger=context, backup=options.backup)
    return True


def squash_migrations(
    context: Context,
    migrations: list[Migration],
    exclude: list[str],
    options: SquashOptions,
) -> None:
    """Squash runs of consecutive sql migrations, leaving excluded and unsquashable ones in place."""
    batch = Batch()
    replaced: dict[str, dict[str, Migration]] = {}
    for idx, migration in enumerate(migrations):
        skip = migration.id in exclude
        if not migration.is_sql or not migration.use_transaction:
            if options.prompt_skip and skip_unsquashable(context, migrations, idx, options):
                batch.latest = migration
                continue
            skip = True

        if skip:
            write_batch(batch, replaced)
            batch = Batch(depends=migration.id, latest=batch.latest)
            continue

        context.warn("Squashing %s", migration.id)
        batch.squashed.append(migration.id)
        batch.latest = migration
        replaced[migration.id] = {"orig": migration}

        parsed_migration = read_sql_migration(migration.path)
        applies = group_statements(
            context,
            migration,
            parsed_migration.apply_statements,
            source=options.source,
            keep=confirm_update(context) if options.prompt_update else lambda _statements, _i, _parsed: True,
        )
        for ident, statements in applies.items():
            batch.applies[ident].extend(statements)

        rollbacks = group_statements(
            context,
            migration,
            list(reversed(parsed_migration.rollback_statements)),
            source=options.source,
        )
        for ident, statements in rollbacks.items():
            batch.rollbacks[ident].append(statements)

    write_batch(batch, replaced)

    for data in replaced.values():
        orig, new = data["orig"], data.get("new")
        if options.backup:
            orig.path.rename(f"{orig.path}.bak")
        else:
            orig.path.unlink()
        if new:
            new.path.rename(orig.path)


def squash_(  # noqa: PLR0913
    *,
    migrations_location: str | None = None,
    backup: bool = False,
    source: bool = False,
    prompt_update: bool = False,
    prompt_skip: bool = False,
    verbose: int = 0,
) -> None:
    """Squash migrations [EXPERIMENTAL].

    Python migrations and non transaction based transactions are skipped by default.

    Statements in sql migrations are grouped by table, and applied in the order
    tables where discovered.

    Rollback statements follow the reverse logic, the last table discovered is
    grouped first.
    """
    context = Context(verbose)

    with report_errors(context):
        config = load()
        migrations = read_local_migrations(Path(migrations_location) if migrations_location else config.migrations)
        options = SquashOptions(backup=backup, source=source, prompt_update=prompt_update, prompt_skip=prompt_skip)
        squash_migrations(context, migrations, config.squash.exclude, options)


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--migrations-location")
    parser.add_argument("--backup", action="store_true", help="Keep .bak copy of original files.")
    parser.add_argument("--source", action="store_true", help="Add comment for source migration to each statement.")
    parser.add_argument(
        "--update-prompt",
        action="store_true",
        help="Confirm before including UPDATE statements.",
        dest="prompt_update",
    )
    parser.add_argument(
        "--skip-prompt",
        action="store_true",
        help="Confirm before skipping unsquashable files, allow removal instead.",
        dest="prompt_skip",
    )


COMMAND = Command("squash", squash_, "Squash migrations [EXPERIMENTAL].", arguments)
