from unittest import mock

import pytest
from pogo_core.util import testing as core_testing

from pogo_migrate import testing


@pytest.fixture(autouse=True)
def pyproject(pyproject_factory):
    return pyproject_factory()


@pytest.fixture(autouse=True)
def core_helpers(monkeypatch):
    monkeypatch.setattr(core_testing, "apply", mock.AsyncMock())
    monkeypatch.setattr(core_testing, "rollback", mock.AsyncMock())


@pytest.mark.parametrize("func", ["apply", "rollback"])
async def test_connection_given(db_session, cwd, func):
    with pytest.warns(FutureWarning, match=f"use pogo_core.util.testing.{func} with"):
        await getattr(testing, func)(db_session)

    assert getattr(core_testing, func).call_args == mock.call(
        cwd / "migrations",
        db=db_session,
        database_dsn=None,
        schema_name="public",
    )


@pytest.mark.parametrize("func", ["apply", "rollback"])
async def test_configured_database(cwd, func, monkeypatch):
    monkeypatch.setenv("POSTGRES_DSN", "postgres://configured")

    with pytest.warns(FutureWarning, match=f"pogo_migrate.testing.{func} is deprecated"):
        await getattr(testing, func)()

    assert getattr(core_testing, func).call_args == mock.call(
        cwd / "migrations",
        db=None,
        database_dsn="postgres://configured",
        schema_name="public",
    )


@pytest.mark.parametrize("func", ["apply", "rollback"])
async def test_connection_given_without_database_config(db_session, cwd, pyproject_factory, func):
    pyproject_factory({"migrations": "./migrations"})

    with pytest.warns(FutureWarning):
        await getattr(testing, func)(db_session)

    assert getattr(core_testing, func).call_args == mock.call(
        cwd / "migrations",
        db=db_session,
        database_dsn=None,
        schema_name="public",
    )
