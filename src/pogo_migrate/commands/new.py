from __future__ import annotations

import argparse
import contextlib
import shlex
import subprocess
import sys
import typing as t
from pathlib import Path
from tempfile import NamedTemporaryFile
from textwrap import dedent

from pogo_core.migration import Migration, find_heads

from pogo_migrate.commands.common import Command, load, prompt, read_local_migrations, report_errors
from pogo_migrate.context import Context
from pogo_migrate.util import get_editor, make_file

if t.TYPE_CHECKING:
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


def render(*, message: str, depends: list[str], py: bool) -> str:
    """Render a new migration from the template for its format."""
    if py:
        depends_ = ", ".join(f'"{d}"' for d in depends)
        return migration_template.format(message=message, depends=depends_)

    depends_ = f" {' '.join(depends)}" if depends else ""
    message_ = f" {message}" if message else ""
    return migration_sql_template.format(message=message_, depends=depends_)


def new(
    *,
    message_: str = "",
    interactive: bool = True,
    py_: bool = False,
    verbose: int = 0,
) -> None:
    """Generate a new migration."""
    context = Context(verbose)

    with report_errors(context):
        config = load()

        heads = find_heads(read_local_migrations(config.migrations))
        content = render(message=message_, depends=sorted(m.id for m in heads), py=py_)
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


COMMAND = Command("new", new, "Generate a new migration.", arguments)
