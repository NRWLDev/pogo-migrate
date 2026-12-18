from __future__ import annotations

import typing as t
from pathlib import Path

from pogo_migrate.commands.common import Command, load, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


def clean(
    *,
    migrations_location: str | None = None,
    verbose: int = 0,
) -> None:
    """Clean the migration directory of .bak migrations from squash."""
    context = Context(verbose)

    with report_errors(context):
        config = load()
        for path in (Path(migrations_location) if migrations_location else config.migrations).iterdir():
            if path.suffix == ".bak":
                path.unlink()


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--migrations-location")


COMMAND = Command("clean", clean, "Clean the migration directory of .bak migrations from squash.", arguments)
