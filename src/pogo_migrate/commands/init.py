from __future__ import annotations

import tomllib
import typing as t
from pathlib import Path

import tomli_w

from pogo_migrate.commands.common import Command, confirm, report_errors
from pogo_migrate.context import Context

if t.TYPE_CHECKING:
    import argparse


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

    with report_errors(context):
        pyproject = Path("pyproject.toml")
        if not pyproject.exists():
            pyproject.touch()

        with pyproject.open("rb") as f:
            data = tomllib.load(f)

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

        config = tomli_w.dumps(
            {
                "tool": {
                    "pogo": {
                        "migrations": f"./{loc}",
                        "database_config": database_env_key,
                        "schema": schema,
                    },
                },
            },
        )
        context.error(config)
        if confirm(f"Write configuration to {pyproject.absolute()}"):
            loc.mkdir(exist_ok=True, parents=True)
            with pyproject.open("a") as f:
                f.write("\n")
                f.write(config)


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--migrations-location", default="./migrations")
    parser.add_argument("-d", "--database-env-key", default="{POGO_DATABASE}")
    parser.add_argument("--schema", help="Default schema name.", default="public")


COMMAND = Command("init", init, "Initiate pogo configuration.", arguments)
