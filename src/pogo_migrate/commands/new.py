from __future__ import annotations

import argparse
import asyncio
import contextlib
import shlex
import subprocess
import sys
import typing as t
from pathlib import Path
from tempfile import NamedTemporaryFile
from textwrap import dedent

from pogo_core.definition import find_definition, find_dropped_definition
from pogo_core.migration import Migration, find_heads

from pogo_migrate.commands.common import (
    Command,
    add_database_arguments,
    load,
    ordered_migrations,
    prompt,
    read_local_migrations,
    report_errors,
)
from pogo_migrate.context import Context
from pogo_migrate.util import get_editor, make_file

if t.TYPE_CHECKING:
    from pogo_core.definition import Definition

    from pogo_migrate.config import Config

tempfile_prefix = "_tmp_pogonew"

migration_template: str = dedent(
    '''\
    """
    {message}
    """

    __depends__ = [{depends}]


    async def apply(db):
        ...


    async def rollback(db):
        ...
    ''',
)

migration_sql_template: str = dedent(
    """\
    --{message}
    -- depends:{depends}

    -- migrate: apply

    -- migrate: rollback

    """,
)


def retry(context: Context) -> str:
    while True:
        choice = prompt("Retry editing? [Ynqh]", default="y")
        if choice == "q":
            raise SystemExit(0)
        if choice in {"y", "n"}:
            return choice
        if choice == "h":
            context.error("""\
y: reopen the migration file in your editor
n: save the migration as-is, without re-editing
q: quit without saving the migration
h: show this help
""")


def unchanged(path: Path, content: str) -> bool:
    """Whether the editor left the file as written, by content (mtime misses fast saves)."""
    return path.read_text(encoding="UTF-8") == content


def create_with_editor(config: Config, content: str, extension: str, context: Context) -> Path:
    editor = get_editor()
    tmpfile = NamedTemporaryFile(  # noqa: SIM115
        mode="w",
        encoding="UTF-8",
        dir=config.migrations,
        prefix=tempfile_prefix,
        suffix=extension,
        delete=False,
    )

    orig_sys_path = sys.path[::]
    try:
        with tmpfile as f:
            f.write(content)
        editor = [part.format(tmpfile.name) for part in shlex.split(editor)]
        if not any(tmpfile.name in part for part in editor):
            editor.append(tmpfile.name)

        sys.path.insert(0, str(config.migrations))
        while True:
            try:
                subprocess.call(editor)  # noqa: S603
            except OSError as e:
                context.error("Error: could not open editor!")
                raise SystemExit(1) from e
            else:
                if unchanged(Path(tmpfile.name), content):
                    context.error("Abort: no changes made")
                    raise SystemExit(1)

            try:
                migration = Migration("temporary", Path(tmpfile.name), None)
                migration.load()
                message = migration.message
                break
            except Exception:  # noqa: BLE001
                context.exception("Error loading migration.")
                choice = retry(context)
                if choice == "n":
                    message = ""
                    break

        filename = make_file(config.migrations, message, extension)
        Path(tmpfile.name).rename(filename)
        return filename
    finally:
        sys.path = orig_sys_path
        with contextlib.suppress(OSError):
            Path(tmpfile.name).unlink()


def render(*, message: str, depends: list[str], py: bool) -> str:
    """Render a new migration from the template for its format."""
    if py:
        depends_ = ", ".join(f'"{d}"' for d in depends)
        return migration_template.format(message=message, depends=depends_)

    depends_ = f" {' '.join(depends)}" if depends else ""
    message_ = f" {message}" if message else ""
    return migration_sql_template.format(message=message_, depends=depends_)


def _terminated(statement: str) -> str:
    statement = statement.rstrip()
    return statement if statement.endswith(";") else f"{statement};"


def _drops(definitions: list[Definition]) -> list[str]:
    """Drop the objects, dependants first (the reverse of the order given), each after its named indexes."""
    lines = []
    for definition in reversed(definitions):
        schema = definition.name.rsplit(".", 1)[0]
        lines.extend(f"DROP INDEX {schema}.{index.name};" for index in definition.indexes if index.name)
        lines.append(f"DROP {definition.kind.upper()} {definition.name};")
    return lines


def _creates(definitions: list[Definition], comment: str) -> list[str]:
    """Create the objects in the order given, each followed by its indexes."""
    lines = []
    for definition in definitions:
        if lines:
            lines.append("")
        dropped_in = definition.dropped_in.id if definition.dropped_in else None
        lines.append(comment.format(name=definition.name, migration=definition.migration.id, dropped_in=dropped_in))
        lines.append(_terminated(definition.statement))
        if definition.indexes:
            lines.append("")
            lines.extend(_terminated(index.statement) for index in definition.indexes)
    return lines


def _render_sql(*, message: str, depends: list[str], apply: list[str], rollback: list[str]) -> str:
    header = render(message=message, depends=depends, py=False).split("-- migrate: apply")[0]
    return "".join(
        [header, "-- migrate: apply\n", "\n".join(apply), "\n\n-- migrate: rollback\n", "\n".join(rollback), "\n"],
    )


def render_replace(*, message: str, depends: list[str], definitions: list[Definition]) -> str:
    """Render a sql migration replacing views: the apply recreates a copy of each definition to edit, the rollback
    restores them as they are.
    """
    apply = [
        *_drops(definitions),
        "",
        *_creates(definitions, "-- {name}, as defined in {migration}: edit to redefine it."),
    ]
    rollback = [*_drops(definitions), "", *_creates(definitions, "-- {name}, as defined in {migration}.")]
    return _render_sql(message=message, depends=depends, apply=apply, rollback=rollback)


def render_drop(*, message: str, depends: list[str], definitions: list[Definition]) -> str:
    """Render a sql migration dropping views: the apply drops them, the rollback recreates them as they are."""
    rollback = _creates(definitions, "-- {name}, as defined in {migration}.")
    return _render_sql(message=message, depends=depends, apply=_drops(definitions), rollback=rollback)


def render_restore(*, message: str, depends: list[str], definitions: list[Definition]) -> str:
    """Render a sql migration restoring dropped views: the apply recreates a copy of each definition as it was when
    dropped, to edit, the rollback drops them again.
    """
    apply = _creates(
        definitions,
        "-- {name}, as defined in {migration} and dropped in {dropped_in}: edit to change it.",
    )
    return _render_sql(message=message, depends=depends, apply=apply, rollback=_drops(definitions))


async def find_definitions(
    config: Config,
    names: list[str],
    *,
    database: str | None,
    schema_name: str,
    dropped: bool = False,
) -> list[Definition]:
    """Find the current definition of each object, or with `dropped` the one it was dropped with, in migrations
    ordered as they were applied.
    """
    migrations, _ = await ordered_migrations(config, database=database, schema_name=schema_name)
    find = find_dropped_definition if dropped else find_definition
    return [find(migrations, name, schema_name=schema_name) for name in names]


def new(  # noqa: PLR0913
    *,
    message_: str = "",
    interactive: bool = True,
    py_: bool = False,
    replace: list[str] | None = None,
    drop: list[str] | None = None,
    restore: list[str] | None = None,
    database: str | None = None,
    schema: str | None = None,
    verbose: int = 0,
) -> None:
    """Generate a new migration.

    With `replace`, a sql migration redefining those views or materialized views: the apply drops each one and its
    indexes and recreates them from a copy of the current definition to edit; the rollback restores the current
    definition. With `drop`, a sql migration dropping them and their indexes, whose rollback restores the current
    definition. With `restore`, a sql migration recreating dropped ones from a copy of the definition they were
    dropped with, to edit, whose rollback drops them again. If database location is configured, the current definition
    is the latest one applied.
    """
    context = Context(verbose)

    with report_errors(context):
        config = load()

        heads = find_heads(read_local_migrations(config.migrations))
        depends = sorted(m.id for m in heads)
        views = [
            ("--replace", replace, render_replace),
            ("--drop", drop, render_drop),
            ("--restore", restore, render_restore),
        ]
        if selected := [(flag, names, render_sql) for flag, names, render_sql in views if names]:
            # The command line accepts one of them; called directly, the first given wins.
            flag, names, render_sql = selected[0]
            if py_:
                msg = f"{flag} generates a sql migration, it can not be used with --py."
                raise ValueError(msg)
            definitions = asyncio.run(
                find_definitions(
                    config,
                    names,
                    database=database,
                    schema_name=schema or config.schema,
                    dropped=flag == "--restore",
                ),
            )
            for definition in definitions:
                if definition.python_mentions:
                    ids = ", ".join(m.id for m in definition.python_mentions)
                    context.error(
                        f"Python migrations since {definition.name} was defined mention it, check them by hand: {ids}",
                    )
            content = render_sql(message=message_, depends=depends, definitions=definitions)
        else:
            content = render(message=message_, depends=depends, py=py_)
        extension = ".py" if py_ else ".sql"

        if not interactive:
            fp = make_file(config.migrations, message_, extension)
            with fp.open("w", encoding="UTF-8") as f:
                f.write(content)
            raise SystemExit(0)

        p = create_with_editor(config, content, extension, context)
        context.error("Created file: %s", p.as_posix().replace(config.root_directory.as_posix(), "").lstrip("/"))


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "-m",
        "--message",
        help="Message describing focus of the migration.",
        default="",
        dest="message_",
    )
    parser.add_argument(
        "--interactive",
        action=argparse.BooleanOptionalAction,
        help="Open migration for editing.",
        default=True,
    )
    parser.add_argument(
        "--py",
        action=argparse.BooleanOptionalAction,
        help="Generate a python migration",
        default=False,
        dest="py_",
    )
    views = parser.add_mutually_exclusive_group()
    views.add_argument(
        "--replace",
        action="append",
        metavar="NAME",
        help=(
            "Redefine an existing view or materialized view, recreating it from its current definition (repeat for "
            "several, dependencies first)."
        ),
    )
    views.add_argument(
        "--drop",
        action="append",
        metavar="NAME",
        help=(
            "Drop an existing view or materialized view, recreating its current definition on rollback (repeat for "
            "several, dependencies first)."
        ),
    )
    views.add_argument(
        "--restore",
        action="append",
        metavar="NAME",
        help=(
            "Recreate a dropped view or materialized view from the definition it was dropped with (repeat for "
            "several, dependencies first)."
        ),
    )
    add_database_arguments(parser)


COMMAND = Command("new", new, "Generate a new migration.", arguments)
