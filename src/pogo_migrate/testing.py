"""Deprecated: use `pogo_core.util.testing` with values from `pogo_migrate.config.load_config()`."""

from __future__ import annotations

import typing as t
from warnings import warn

from pogo_core.util import testing

from pogo_migrate import config

if t.TYPE_CHECKING:
    import asyncpg

DEPRECATION = (
    "pogo_migrate.testing.{name} is deprecated and will be removed, use pogo_core.util.testing.{name} with the "
    "migrations location, database and schema from pogo_migrate.config.load_config()"
)


async def apply(db: asyncpg.Connection | None = None) -> None:
    warn(DEPRECATION.format(name="apply"), FutureWarning, stacklevel=2)
    c = config.load_config()
    # Only require a configured database when no connection is given.
    database_dsn = c.database_dsn if db is None else None
    await testing.apply(c.migrations, db=db, database_dsn=database_dsn, schema_name=c.schema)


async def rollback(db: asyncpg.Connection | None = None) -> None:
    warn(DEPRECATION.format(name="rollback"), FutureWarning, stacklevel=2)
    c = config.load_config()
    database_dsn = c.database_dsn if db is None else None
    await testing.rollback(c.migrations, db=db, database_dsn=database_dsn, schema_name=c.schema)
