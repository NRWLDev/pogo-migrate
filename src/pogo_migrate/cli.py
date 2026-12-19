"""The `pogo` command line."""

from __future__ import annotations

import argparse
import importlib.metadata

from pogo_migrate.commands import COMMANDS
from pogo_migrate.commands.common import HelpFormatter

version = importlib.metadata.version("pogo-migrate")


def build_parser() -> argparse.ArgumentParser:
    """Build the `pogo` parser, with a sub command per command module."""
    parser = argparse.ArgumentParser(
        prog="pogo",
        usage="pogo [OPTIONS] COMMAND [ARGS]...",
        formatter_class=HelpFormatter,
    )
    parser.add_argument("--version", action="version", version=f"pogo-migrate {version}")

    parent_parser = argparse.ArgumentParser(add_help=False)
    parent_parser.add_argument(
        "-v",
        "--verbose",
        help="Verbose output. Use multiple times to increase level of verbosity.",
        action="count",
        default=0,
    )

    subparsers = parser.add_subparsers(title="commands", dest="command")
    for command in COMMANDS:
        command_parser = subparsers.add_parser(
            command.name,
            help=command.summary,
            description=command.func.__doc__,
            parents=[parent_parser],
            formatter_class=HelpFormatter,
        )
        command.arguments(command_parser)
        command_parser.set_defaults(func=command.func)

    return parser


def main() -> None:
    """Run the `pogo` command line."""
    parser = build_parser()
    args = parser.parse_args()
    kwargs = {k: v for k, v in vars(args).items() if k not in {"command", "func"}}
    if args.command is not None:
        args.func(**kwargs)
    else:
        parser.print_help()
    raise SystemExit(0)
