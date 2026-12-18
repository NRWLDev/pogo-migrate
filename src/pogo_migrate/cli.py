from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import importlib.metadata
import importlib.util
import shlex
import subprocess
import sys
import typing as t
from collections import defaultdict
from pathlib import Path
from tempfile import NamedTemporaryFile
from textwrap import dedent
from typing import ParamSpec

import dotenv
import rtoml
import tabulate
from pogo_core import squash
from pogo_core.migration import Migration, find_heads, read_sql_migration, topological_sort
from pogo_core.util import migrate, sql

from pogo_migrate import exceptions, yoyo
from pogo_migrate.config import Config, load_config
from pogo_migrate.context import Context
from pogo_migrate.util import get_editor, make_file

if t.TYPE_CHECKING:
    import asyncpg

tempfile_prefix = "_tmp_pogonew"


version = importlib.metadata.version("pogo-migrate")


def load_dotenv() -> None:
    dotenv.load_dotenv(
        dotenv.find_dotenv(usecwd=True),
        override=False,
    )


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


P = ParamSpec("P")
R = t.TypeVar("R")


def handle_exceptions(
    context: Context,
) -> t.Callable[[t.Callable[P, t.Awaitable[R]]], t.Callable[P, t.Coroutine[t.Any, t.Any, R]]]:
    def inner(f: t.Callable[P, t.Awaitable[R]]) -> t.Callable[P, t.Coroutine[t.Any, t.Any, R]]:
        """Decorator to handle exceptions from migrations."""

        @functools.wraps(f)
        async def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
            """Wrapped function.

            Args:
            ----
                *args: The function args.
                **kwargs: The function kwargs.

            Returns:
            -------
                The function result.

            Raises:
            ------
                PostgresConnectionError: If the connection to postgres fails.
                UnexpectedPostgresError: If an unexpected error occurs.

            """
            try:
                return await f(*args, **kwargs)
            except SystemExit:
                raise
            except Exception as e:
                context.exception(str(e))
                raise SystemExit(1) from e

        return wrapped

    return inner


def init(
    *,
    migrations_location: str = "./migrations",
    database_env_key: str = "{POGO_DATABASE}",
    schema: str = "public",
    verbose: int = 0,
) -> None:
    """Initiate pogo configuration.

    Create a migrations folder, and inject pogo configuration into
    pyproject.toml.
    """
    context = Context(verbose)

    @handle_exceptions(context)
    async def init_() -> None:
        pyproject = Path("pyproject.toml")
        if not pyproject.exists():
            pyproject.touch()

        with pyproject.open() as f:  # noqa: ASYNC230
            data = rtoml.load(f)

        if "tool" in data and "pogo" in data["tool"]:
            context.error("pogo already configured.")
            context.warn("\n".join(["", "[tool.pogo]"] + [f'{k} = "{v}"' for k, v in data["tool"]["pogo"].items()]))
            raise SystemExit(1)

        cwd = Path.cwd().absolute()
        p = Path(migrations_location).resolve().absolute()

        try:
            loc = p.relative_to(cwd)
        except ValueError as e:
            context.error("migrations_location is not a child of current location.")
            raise SystemExit(1) from e

        data = {
            "tool": {
                "pogo": {
                    "migrations": f"./{loc}",
                    "database_config": database_env_key,
                    "schema": schema,
                },
            },
        }

        config = rtoml.dumps(data, pretty=True)
        context.error(config)
        if confirm(f"Write configuration to {pyproject.absolute()}"):
            loc.mkdir(exist_ok=True, parents=True)
            with pyproject.open("a") as f:  # noqa: ASYNC230
                f.write("\n")
                f.write(config)

    asyncio.run(init_())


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


def retry(context: Context) -> str:
    choice = ""
    while choice == "":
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
        choice = ""

    # Unreachable
    return ""  # pragma: no cover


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


def new(
    *,
    message_: str = "",
    interactive: bool = True,
    py_: bool = False,
    verbose: int = 0,
) -> None:
    """Generate a new migration."""
    context = Context(verbose)

    @handle_exceptions(context)
    async def new_() -> None:
        load_dotenv()
        config = load_config()

        migrations = await sql.read_migrations(config.migrations, db=None, schema_name="public")
        heads = find_heads([m.load() for m in migrations])

        template = migration_sql_template if not py_ else migration_template
        depends = sorted([m.id for m in heads])
        depends = f" {' '.join(depends)}" if not py_ and depends else depends
        depends = f'''"{'", "'.join(depends)}"''' if py_ and depends else (depends or "")
        message = f" {message_}" if not py_ and message_ else message_
        content = template.format(message=message, depends=depends)
        extension = ".sql" if not py_ else ".py"

        if not interactive:
            fp = make_file(config.migrations, message, extension)
            with fp.open("w", encoding="UTF-8") as f:
                f.write(content)
            raise SystemExit(0)

        p = create_with_editor(config, content, extension, context)
        context.error("Created file: %s", p.as_posix().replace(config.root_directory.as_posix(), "").lstrip("/"))

    asyncio.run(new_())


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

    @handle_exceptions(context)
    async def history_() -> None:
        load_dotenv()
        config = load_config()

        try:
            connection_string = database or config.database_dsn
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
            (
                "A" if m.applied else "U",
                m.id,
                "sql" if m.is_sql else "py",
                m.plugin,
            )
            for m in migrations
            if not unapplied or (unapplied and not m.applied)
        ]
        has_plugins = any(d[-1] != "" for d in data)
        headers = ("STATUS", "ID", "FORMAT", "PLUGIN")
        if not has_plugins:
            data = [d[:-1] for d in data]
            headers = headers[:-1]

        if not simple:
            context.error(tabulate.tabulate(data, headers=headers))
        else:
            for d in data:
                context.error(" ".join(d))

    asyncio.run(history_())


def apply(
    *,
    database: str | None = None,
    schema: str | None = None,
    create_schema: bool = False,
    verbose: int = 0,
) -> None:
    """Apply migrations."""
    context = Context(verbose)

    @handle_exceptions(context)
    async def apply_() -> None:
        load_dotenv()
        config = load_config()

        connection_string = database or config.database_dsn
        schema_name = schema or config.schema
        async with connect(connection_string, schema_name=schema_name, schema_create=create_schema) as db:
            await migrate.apply(db, config.migrations, schema_name=schema_name, logger=context, include_plugins=True)

    asyncio.run(apply_())


def rollback(  # noqa: PLR0913
    *,
    database: str | None = None,
    count: int = 1,
    all_: bool = False,
    schema: str | None = None,
    drop_schema: bool = False,
    verbose: int = 0,
) -> None:
    """Rollback one or more migrations, or all of them with all_."""
    context = Context(verbose)

    @handle_exceptions(context)
    async def rollback_() -> None:
        load_dotenv()
        config = load_config()

        connection_string = database or config.database_dsn
        schema_name = schema or config.schema
        async with connect(connection_string, schema_name=schema_name) as db:
            await migrate.rollback(
                db,
                config.migrations,
                logger=context,
                count=None if all_ else count,
                schema_name=schema_name,
                include_plugins=True,
            )

            if drop_schema:
                applied_migrations = await sql.get_applied_migrations(db, schema_name=schema_name)

                if len(applied_migrations) > 0:
                    context.error("migrations still exist, can't drop schema.")
                    raise SystemExit(1)

                await sql.drop_schema(db, schema_name=schema_name)

    asyncio.run(rollback_())


def remove(
    *,
    migration_id: str,
    migrations_location: str | None = None,
    backup: bool = False,
    verbose: int = 0,
) -> None:
    """Remove a migration from the dependency chain."""
    context = Context(verbose)

    load_dotenv()
    config = load_config()
    migrations_location = migrations_location or str(config.migrations)

    migrations = [
        Migration(path.stem, path, set())
        for path in Path(migrations_location).iterdir()
        if path.suffix in {".py", ".sql"}
    ]
    migrations = topological_sort([m.load() for m in migrations])
    matches = [i for i, migration in enumerate(migrations) if migration.id.startswith(migration_id)]
    if not matches:
        context.error("No migration matches '%s'.", migration_id)
        raise SystemExit(1)
    if len(matches) > 1:
        context.error(
            "'%s' matches %d migrations, use more of the id:\n%s",
            migration_id,
            len(matches),
            "\n".join(f"  {migrations[i].id}" for i in matches),
        )
        raise SystemExit(1)

    i = matches[0]
    next_migration = migrations[i + 1] if i + 1 < len(migrations) else None
    squash.remove(migrations[i], next_migration, logger=context, backup=backup)


def squash_(  # noqa: C901, PLR0912, PLR0915, PLR0913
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

    load_dotenv()
    config = load_config()
    migrations_location = migrations_location or str(config.migrations)

    migrations = [
        Migration(path.stem, path, set())
        for path in Path(migrations_location).iterdir()
        if path.suffix in {".py", ".sql"}
    ]
    migrations = topological_sort([m.load() for m in migrations])

    applies = defaultdict(list)
    rollbacks = defaultdict(list)
    replaced = {}
    squashed = []
    depends = None
    latest = None
    for idx, migration in enumerate(migrations):
        skip = migration.id in config.squash.exclude
        if not migration.is_sql or not migration.use_transaction:
            if prompt_skip:
                view = confirm(f"View unsquashable migration {migration.id}", default=True)
                if view:
                    content = migration.path.read_text()
                    context.error(content)

                remove = confirm(f"Remove unsquashable migration {migration.id}", default=False)
                if remove:
                    next_migration = None
                    with contextlib.suppress(IndexError):
                        next_migration = migrations[idx + 1]

                    squash.remove(migration, next_migration, logger=context, backup=backup)

                    latest = migration
                    continue
            skip = True

        if skip:
            if (applies or rollbacks) and latest:
                new = squash.write(applies, rollbacks, latest, depends, squashed)
                if new is None:
                    # New returns None if no update would actually occur (single file squash)
                    # Unmark the migration as replaced
                    del replaced[latest.id]
                else:
                    replaced[latest.id]["new"] = new
                applies = defaultdict(list)
                rollbacks = defaultdict(list)
                squashed = []
            depends = migration.id
            continue

        context.warn("Squashing %s", migration.id)
        squashed.append(migration.id)
        latest = migration
        replaced[migration.id] = {"orig": migration}

        parsed_migration = read_sql_migration(migration.path)
        apply_statements = parsed_migration.apply_statements
        rollback_statements = parsed_migration.rollback_statements
        for i, apply in enumerate(apply_statements):
            try:
                parsed = squash.parse_sqlglot(apply, logger=context)
            except squash.ParseError as e:  # pragma: no cover
                context.exception("%s: %s", migration.id, str(e))
                context.warn(apply)
                raise SystemExit(1) from e

            if source:
                parsed.statement = f"{parsed.statement} -- source: {migration.id}"

            if parsed.statement_type in ("CREATE", "ALTER", "DROP"):
                if parsed.identifier:
                    applies[parsed.identifier].append(parsed.statement)
                else:
                    context.error("Can not extract table from DDL statement in migration %s", migration.id)
                    context.warn(apply)
                    raise SystemExit(1)

            else:
                keep = True
                if parsed.statement_type == "UPDATE" and prompt_update:
                    context.error("")
                    with contextlib.suppress(IndexError):
                        context.error("   %s", apply_statements[i - 1])
                    context.error(">> %s", apply)
                    with contextlib.suppress(IndexError):
                        context.error("   %s", apply_statements[i + 1])
                    context.error("")
                    keep = confirm("Include update statement", default=True)

                if keep:
                    applies["__data"].append(parsed.statement)

        rollbacks_ = defaultdict(list)
        for rollback in reversed(rollback_statements):
            try:
                parsed = squash.parse_sqlglot(rollback, logger=context)
            except squash.ParseError as e:  # pragma: no cover
                context.exception("%s: %s", migration.id, str(e))
                context.warn(rollback)
                raise SystemExit(1) from e
            if source:
                parsed.statement = f"{parsed.statement} -- source: {migration.id}"

            if parsed.statement_type in ("CREATE", "ALTER", "DROP"):
                if parsed.identifier:
                    rollbacks_[parsed.identifier].append(parsed.statement)
                else:
                    context.error("Can not extract table from DDL statement in migration %s", migration.id)
                    context.warn(rollback)
                    raise SystemExit(1)
            else:
                context.debug(parsed.statement_type)
                rollbacks_["__data"].append(parsed.statement)

        for ident, statements in rollbacks_.items():
            rollbacks[ident].append(statements)

    if (applies or rollbacks) and latest:
        new = squash.write(applies, rollbacks, latest, depends, squashed)
        if new is None:
            # New returns None if no update would actually occur (single file squash)
            # Unmark the migration as replaced
            del replaced[latest.id]
        else:
            replaced[latest.id]["new"] = new

    for data in replaced.values():
        orig, new = data["orig"], data.get("new")
        if backup:
            orig.path.rename(f"{orig.path}.bak")
        else:
            orig.path.unlink()
        if new:
            new.path.rename(orig.path)


def clean(
    *,
    migrations_location: str | None = None,
    verbose: int = 0,
) -> None:
    """Clean the migration directory of .bak migrations from squash."""
    _context = Context(verbose)
    load_dotenv()
    config = load_config()
    migrations_location = migrations_location or str(config.migrations)

    for path in Path(migrations_location).iterdir():
        if path.suffix == ".bak":
            path.unlink()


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
    load_dotenv()
    config = load_config()
    migrations_location = migrations_location or str(config.migrations)

    migrations = [
        Migration(path.stem, path, set())
        for path in Path(migrations_location).iterdir()
        if path.suffix in {".py", ".sql"}
    ]
    migrations = topological_sort([m.load() for m in migrations])

    for migration in migrations:
        if not migration.is_sql:
            from unittest import mock  # noqa: PLC0415

            context.error(
                "Running python migration %s against a mock connection, side effects outside the database still happen.",
                migration.id,
            )

            mock_asyncpg = mock.Mock()
            mock_asyncpg.execute = mock.AsyncMock(return_value=None)
            mock_asyncpg.fetch = mock.AsyncMock(return_value=[mock.MagicMock()])
            mock_asyncpg.fetchrow = mock.AsyncMock(return_value=mock.MagicMock())
            mock_asyncpg.fetchval = mock.AsyncMock(return_value=mock.MagicMock())
            try:
                asyncio.run(migration.apply(mock_asyncpg))
            except Exception:  # noqa: BLE001
                context.stacktrace()
                context.warn("Can't validate python migration %s (apply), skipping...", migration.id)

            try:
                asyncio.run(migration.rollback(mock_asyncpg))
            except Exception:  # noqa: BLE001
                context.stacktrace()
                context.warn("Can't validate python migration %s (rollback), skipping...", migration.id)

            statements = [c[1].get("query") or c[0][0] for c in mock_asyncpg.execute.call_args_list]
            statements += [c[1].get("query") or c[0][0] for c in mock_asyncpg.fetch.call_args_list]
            statements += [c[1].get("query") or c[0][0] for c in mock_asyncpg.fetchrow.call_args_list]
            statements += [c[1].get("query") or c[0][0] for c in mock_asyncpg.fetchval.call_args_list]
        else:
            parsed_migration = read_sql_migration(migration.path)
            statements = parsed_migration.apply_statements + parsed_migration.rollback_statements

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

    @handle_exceptions(context)
    async def _mark() -> None:
        load_dotenv()
        config = load_config()

        connection_string = database or config.database_dsn
        schema_name = schema or config.schema
        async with connect(connection_string, schema_name=schema_name) as db, sql.lock(db, context):
            migrations = await sql.read_migrations(
                config.migrations,
                db,
                schema_name=schema_name,
                include_plugins=True,
            )
            migrations = topological_sort(
                [m.load() for m in migrations if migration_id is None or m.id == migration_id],
            )

            async with db.transaction():
                for migration in migrations:
                    if not migration.applied:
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

    asyncio.run(_mark())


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

    @handle_exceptions(context)
    async def _unmark() -> None:
        load_dotenv()
        config = load_config()

        connection_string = database or config.database_dsn
        schema_name = schema or config.schema
        async with connect(connection_string, schema_name=schema_name) as db, sql.lock(db, context):
            migrations = await sql.read_migrations(
                config.migrations,
                db,
                schema_name=schema_name,
                include_plugins=True,
            )
            migrations = reversed(
                topological_sort([m.load() for m in migrations if migration_id is None or m.id == migration_id]),
            )

            async with db.transaction():
                for migration in migrations:
                    if migration.applied:
                        if interactive and not confirm(f"Unmark {migration.id} as applied?"):
                            break

                        await sql.migration_unapplied(
                            db,
                            migration.id,
                            schema_name=migration.schema_name or schema_name,
                        )

    asyncio.run(_unmark())


def migrate_yoyo(
    *,
    database: str | None = None,
    skip_files: bool = False,
    verbose: int = 0,
) -> None:
    """Migrate existing 'yoyo' migrations to 'pogo'."""
    context = Context(verbose)

    @handle_exceptions(context)
    async def _migrate() -> None:
        load_dotenv()
        config = load_config()
        if not skip_files:
            for path in sorted(config.migrations.iterdir()):
                if path.name.endswith(".rollback.sql"):
                    continue

                if path.suffix == ".sql":
                    content = yoyo.convert_sql_migration(path)

                    with path.open("w") as f:
                        f.write(content)
                    context.error(
                        "Converted '%s' successfully.",
                        path.as_posix().replace(config.root_directory.as_posix(), "").lstrip("/"),
                    )
                else:
                    context.error(
                        "Python files can not be migrated reliably, please manually update '%s'.",
                        path.as_posix().replace(config.root_directory.as_posix(), "").lstrip("/"),
                    )
        else:
            context.debug("skip-files set, ignoring existing migration files.")

        connection_string = database or config.database_dsn
        async with connect(connection_string, schema_name=config.schema) as db:
            await yoyo.copy_yoyo_migration_history(context, db, schema_name=config.schema)

    asyncio.run(_migrate())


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


class HelpFormatter(argparse.RawDescriptionHelpFormatter):
    def _get_help_string(self, action: argparse.Action) -> str | None:
        help_ = action.help
        if help_ and action.default not in {argparse.SUPPRESS, None}:
            help_ += f" (default: {action.default})"
        return help_


# Build argparser

parser = argparse.ArgumentParser(prog="pogo", usage="pogo [OPTIONS] COMMAND [ARGS]...", formatter_class=HelpFormatter)
parser.add_argument("--version", action="version", version=f"pogo-migrate {version}")

parent_parser = argparse.ArgumentParser(add_help=False)
parent_parser.add_argument(
    "-v",
    "--verbose",
    help="Verbose output. Use multiple times to increase level of verbosity.",
    action="count",
    default=0,
)

commands = parser.add_subparsers(title="commands", dest="command")

# Create command parsers
_init = commands.add_parser(
    "init",
    parents=[parent_parser],
    help="Initiate pogo configuration.",
    formatter_class=HelpFormatter,
)
_new = commands.add_parser(
    "new",
    help="Generate a new migration.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_history = commands.add_parser(
    "history",
    help="List migration history.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_apply = commands.add_parser("apply", help="Apply migrations.", parents=[parent_parser], formatter_class=HelpFormatter)
_rollback = commands.add_parser(
    "rollback",
    help="Rollback one or more migrations.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_remove = commands.add_parser(
    "remove",
    help="Remove a migration from the dependency chain.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_squash = commands.add_parser(
    "squash",
    help="Squash migrations [EXPERIMENTAL].",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_clean = commands.add_parser(
    "clean",
    help="Clean the migration directory of .bak migrations from squash.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_validate = commands.add_parser(
    "validate",
    help="Validate migrations [EXPERIMENTAL].",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_mark = commands.add_parser(
    "mark",
    help="Mark migrations as applied, without running.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_unmark = commands.add_parser(
    "unmark",
    help="Mark migrations as unapplied, without rolling back.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)
_yoyo = commands.add_parser(
    "migrate-yoyo",
    help="Migrate existing 'yoyo' migrations to 'pogo'.",
    parents=[parent_parser],
    formatter_class=HelpFormatter,
)

# Generate command arguments
_init.add_argument("--migrations-location", default="./migrations")
_init.add_argument("-d", "--database-env-key", default="{POGO_DATABASE}")
_init.add_argument("--schema", help="Default schema name.", default="public")

_new.add_argument(
    "-m",
    "--message",
    help="Message describing focus of the migration.",
    default="",
    dest="message_",
)
_new.add_argument(
    "--interactive",
    action=argparse.BooleanOptionalAction,
    help="Open migration for editing.",
    default=True,
)
_new.add_argument(
    "--py",
    action=argparse.BooleanOptionalAction,
    help="Generate a python migration",
    default=False,
    dest="py_",
)

_history.add_argument(
    "-d",
    "--database",
    help="Database connection string.",
)
_history.add_argument(
    "--schema",
    help="Schema override.",
)
_history.add_argument(
    "--unapplied",
    action="store_true",
    help="Show only unapplied migrations.",
)
_history.add_argument(
    "--simple",
    action="store_true",
    help="Show raw data without tabulation.",
)

_apply.add_argument(
    "-d",
    "--database",
    help="Database connection string.",
)
_apply.add_argument(
    "--schema",
    help="Schema override.",
)
_apply.add_argument(
    "--create-schema",
    action="store_true",
    help="Create database schema.",
)

_rollback.add_argument(
    "-d",
    "--database",
    help="Database connection string.",
)
_rollback_count = _rollback.add_mutually_exclusive_group()
_rollback_count.add_argument(
    "-c",
    "--count",
    help="Number of migrations to rollback.",
    default=1,
    type=positive_int,
)
_rollback_count.add_argument(
    "--all",
    help="Rollback all applied migrations.",
    action="store_true",
    dest="all_",
)
_rollback.add_argument(
    "--schema",
    help="Schema override.",
)
_rollback.add_argument(
    "--drop-schema",
    action="store_true",
    help="Drop database schema if all migrations rolled back.",
)

_remove.add_argument(
    "migration_id",
    help="Migration id to remove (message can be excluded).",
)
_remove.add_argument("--migrations-location")
_remove.add_argument(
    "--backup",
    action="store_true",
    help="Keep .bak copy of original files.",
)

_squash.add_argument("--migrations-location")
_squash.add_argument(
    "--backup",
    action="store_true",
    help="Keep .bak copy of original files.",
)
_squash.add_argument(
    "--source",
    action="store_true",
    help="Add comment for source migration to each statement.",
)
_squash.add_argument(
    "--update-prompt",
    action="store_true",
    help="Confirm before including UPDATE statements.",
    dest="prompt_update",
)
_squash.add_argument(
    "--skip-prompt",
    action="store_true",
    help="Confirm before skipping unsquashable files, allow removal instead.",
    dest="prompt_skip",
)

_clean.add_argument("--migrations-location")

_validate.add_argument("--migrations-location")

_mark.add_argument(
    "--migration",
    help="Specific migration to mark.",
    dest="migration_id",
)
_mark.add_argument(
    "-d",
    "--database",
    help="Database connection string.",
)
_mark.add_argument(
    "--schema",
    help="Schema override.",
)
_mark.add_argument(
    "--interactive",
    action=argparse.BooleanOptionalAction,
    help="Confirm all changes.",
    default=True,
)

_unmark.add_argument(
    "--migration",
    help="Specific migration to unmark.",
    dest="migration_id",
)
_unmark.add_argument(
    "-d",
    "--database",
    help="Database connection string.",
)
_unmark.add_argument(
    "--schema",
    help="Schema override.",
)
_unmark.add_argument(
    "--interactive",
    action=argparse.BooleanOptionalAction,
    help="Confirm all changes.",
    default=True,
)

_yoyo.add_argument(
    "-d",
    "--database",
    help="Database connection string.",
)
_yoyo.add_argument(
    "--skip-files",
    action=argparse.BooleanOptionalAction,
    help="Skip file migration, just copy yoyo history.",
    default=False,
)

# Assign command functions
for parser_, func in [
    (_init, init),
    (_new, new),
    (_history, history),
    (_apply, apply),
    (_rollback, rollback),
    (_remove, remove),
    (_squash, squash_),
    (_clean, clean),
    (_validate, validate),
    (_mark, mark),
    (_unmark, unmark),
    (_yoyo, migrate_yoyo),
]:
    parser_.set_defaults(func=func)
    parser_.description = func.__doc__


def main() -> None:
    """Bump package version."""
    args = parser.parse_args()
    kwargs = {k: v for k, v in vars(args).items() if k not in {"command", "func"}}
    if args.command is not None:
        args.func(**kwargs)
    else:
        parser.print_help()
    raise SystemExit(0)
