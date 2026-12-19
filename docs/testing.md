# Testing

## pytest-pogo

Add [pytest-pogo](https://pypi.org/project/pytest-pogo) to your test
dependencies and use its `pogo_engine` fixture, which applies your migrations
(plugin migrations included) at the start of the test session and rolls them
back at the end, using your pogo configuration. It can also apply them on a
connection your tests already manage.

## pogo-core testing helpers

To write your own fixture, use the `apply` and `rollback` helpers in
`pogo_core.util.testing`, with the migrations location, database and schema
from your pogo configuration. Pass the connection to use, or `database_dsn` to
let the helper open and close one. `include_plugins=True` applies installed
plugins' migrations too, as `pogo apply` does.

```python
import asyncpg
import pytest_asyncio
from pogo_core.util import testing

from pogo_migrate.config import load_config


@pytest_asyncio.fixture(scope="session", loop_scope="session")
async def _migrations():
    config = load_config()
    db = await asyncpg.connect(config.database_dsn)
    options = {"db": db, "schema_name": config.schema, "include_plugins": True}

    await testing.apply(config.migrations, **options)

    yield

    await testing.rollback(config.migrations, **options)
    await db.close()
```

The helpers don't need pogo-migrate: without its configuration, pass the
migrations location and schema directly.

## Deprecated: `pogo_migrate.testing`

`pogo_migrate.testing.apply` and `rollback` are deprecated and will be removed
in a future release. Use the pogo-core helpers above.
