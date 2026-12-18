from __future__ import annotations

import argparse
import asyncio

from pogo_migrate import yoyo
from pogo_migrate.commands.common import Command, connect, database_dsn, load, report_errors
from pogo_migrate.context import Context


def migrate_yoyo(
    *,
    database: str | None = None,
    skip_files: bool = False,
    verbose: int = 0,
) -> None:
    """Migrate existing 'yoyo' migrations to 'pogo'."""
    context = Context(verbose)

    async def migrate_() -> None:
        config = load()
        if not skip_files:
            for path in sorted(config.migrations.iterdir()):
                if path.name.endswith(".rollback.sql"):
                    continue

                relative = path.as_posix().replace(config.root_directory.as_posix(), "").lstrip("/")
                if path.suffix == ".sql":
                    path.write_text(yoyo.convert_sql_migration(path))
                    context.error("Converted '%s' successfully.", relative)
                else:
                    context.error("Python files can not be migrated reliably, please manually update '%s'.", relative)
        else:
            context.debug("skip-files set, ignoring existing migration files.")

        async with connect(database_dsn(database, config), schema_name=config.schema) as db:
            await yoyo.copy_yoyo_migration_history(context, db, schema_name=config.schema)

    with report_errors(context):
        asyncio.run(migrate_())


def arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("-d", "--database", help="Database connection string.")
    parser.add_argument(
        "--skip-files",
        action=argparse.BooleanOptionalAction,
        help="Skip file migration, just copy yoyo history.",
        default=False,
    )


COMMAND = Command("migrate-yoyo", migrate_yoyo, "Migrate existing 'yoyo' migrations to 'pogo'.", arguments)
