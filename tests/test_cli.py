import asyncio
import importlib.metadata
import io
import os
import re
import sys
import tomllib
from pathlib import Path
from textwrap import dedent
from unittest import mock

import asyncpg
import nest_asyncio2
import pytest
from pogo_core.util import plugins, sql

from pogo_migrate.commands import common
from pogo_migrate.commands import new as new_command
from pogo_migrate.commands import search as search_command
from tests.util import AsyncMock

# sqlglot's parse errors name the unexpected token, and its wording varies between versions (`got None` before 30,
# `got SENTINEL` from 30), so tests compare everything but the token.
SQLGLOT_TOKEN = re.compile(r"(Expected table name but got )\S+?(\. Line:)")


def normalise_sqlglot_token(text: str) -> str:
    return SQLGLOT_TOKEN.sub(r"\1<token>\2", text)


@pytest.fixture(autouse=True, scope="module")
def _apply_nest_asyncio():
    loop = asyncio.get_event_loop_policy().new_event_loop()
    nest_asyncio2.apply(loop)
    try:
        yield
    finally:
        loop.close()


def test_version(cli_runner):
    version = importlib.metadata.version("pogo-migrate")
    result = cli_runner.invoke(["--version"])
    assert result.exit_code == 0

    cli_runner.assert_output(f"pogo-migrate {version}")


@pytest.fixture
def pyproject(pyproject_factory, migrations):  # noqa: ARG001
    return pyproject_factory()


@pytest.fixture
def pyproject_no_database(pyproject_factory, migrations):  # noqa: ARG001
    return pyproject_factory(
        {
            "migrations": "./migrations",
        },
    )


@pytest.fixture(autouse=True)
def connection_close(db_session, monkeypatch):
    monkeypatch.setattr(sql.asyncpg, "connect", AsyncMock(return_value=db_session))
    # Commands close their connection; keep the shared test session open (undone before its own teardown).
    close = mock.AsyncMock()
    monkeypatch.setattr(asyncpg.Connection, "close", close)
    return close


class TestHelpers:
    @pytest.mark.parametrize(
        ("default", "stdin", "expected"),
        [
            (None, "\ny\n", "y"),
            ("y", "\n", "y"),
            (None, "Y\n", "y"),
        ],
    )
    def test_prompt(self, default, stdin, expected, monkeypatch):
        monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
        choice = common.prompt("blah", default=default)
        assert choice == expected

    @pytest.mark.parametrize(
        ("default", "stdin", "expected"),
        [
            (True, "\n", True),
            (False, "\n", False),
            (False, "ok\ny\n", True),
            (False, "ok\nyes\n", True),
            (False, "sure\nno\n", False),
            (False, "sure\nn\n", False),
        ],
    )
    def test_confirm(self, default, stdin, expected, monkeypatch):
        monkeypatch.setattr(sys, "stdin", io.StringIO(stdin))
        choice = common.confirm("blah", default=default)
        assert choice == expected


class TestInit:
    def test_init_no_confirm(self, cwd, cli_runner):
        result = cli_runner.invoke(["init"], stdin="n\n")
        assert result.exit_code == 0, result.output

        p = cwd / "pyproject.toml"
        with p.open() as f:
            assert f.read() == ""

    def test_init_no_pyproject(self, cwd, cli_runner):
        result = cli_runner.invoke(["init"], stdin="y\n")
        assert result.exit_code == 0, result.output

        p = cwd / "pyproject.toml"
        # Compare the parsed TOML, the quoting style depends on the TOML writer.
        assert tomllib.loads(p.read_text()) == {
            "tool": {
                "pogo": {
                    "migrations": "./migrations",
                    "database_config": "{POGO_DATABASE}",
                    "schema": "public",
                },
            },
        }

    def test_init_invalid_migrations_location(self, cwd, cli_runner):
        result = cli_runner.invoke(["init", "--migrations-location", str(cwd.parent / "migrations")])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("migrations_location is not a child of current location."),
        )

    def test_init_existing_pyproject(self, cwd, cli_runner):
        p = cwd / "pyproject.toml"
        with p.open("w") as f:
            f.write(
                dedent("""\
            [tool.other]
            key = "value"
            """),
            )
        result = cli_runner.invoke(["init"], stdin="y\n")
        assert result.exit_code == 0, result.output

        content = p.read_text()
        # Existing content is kept as is, compare the rest as parsed TOML, the quoting style depends on the TOML writer.
        assert content.startswith('[tool.other]\nkey = "value"\n')
        assert tomllib.loads(content) == {
            "tool": {
                "other": {"key": "value"},
                "pogo": {
                    "migrations": "./migrations",
                    "database_config": "{POGO_DATABASE}",
                    "schema": "public",
                },
            },
        }

    def test_init_overrides(self, cwd, cli_runner):
        result = cli_runner.invoke(
            ["init", "--migrations-location", "./my-migrations", "-d", "{POSTGRES_DSN}", "--schema", "pogo"],
            stdin="y\n",
        )
        assert result.exit_code == 0, result.output

        p = cwd / "pyproject.toml"
        # Compare the parsed TOML, the quoting style depends on the TOML writer.
        assert tomllib.loads(p.read_text()) == {
            "tool": {
                "pogo": {
                    "migrations": "./my-migrations",
                    "database_config": "{POSTGRES_DSN}",
                    "schema": "pogo",
                },
            },
        }

    def test_init_already_configured(self, cwd, cli_runner):
        p = cwd / "pyproject.toml"
        with p.open("w") as f:
            assert f.write(
                dedent("""\

            [tool.pogo]
            migrations = './my-migrations'
            database_config = '{POSTGRES_DSN}'
            """),
            )

        result = cli_runner.invoke(["init"])
        assert result.exit_code == 1
        cli_runner.assert_output(
            dedent("pogo already configured."),
        )

        p = cwd / "pyproject.toml"
        with p.open() as f:
            assert f.read() == dedent("""\

            [tool.pogo]
            migrations = './my-migrations'
            database_config = '{POSTGRES_DSN}'
            """)

    def test_init_already_configured_verbose(self, cwd, cli_runner):
        p = cwd / "pyproject.toml"
        with p.open("w") as f:
            assert f.write(
                dedent("""\

            [tool.pogo]
            migrations = './my-migrations'
            database_config = '{POSTGRES_DSN}'
            schema = 'public'
            """),
            )

        result = cli_runner.invoke(["init", "-v"])
        assert result.exit_code == 1
        cli_runner.assert_output(
            dedent("""\
            pogo already configured.

            [tool.pogo]
            migrations = "./my-migrations"
            database_config = "{POSTGRES_DSN}"
            schema = "public"
            """),
        )


class TestNew:
    def test_no_config(self, cli_runner):
        result = cli_runner.invoke(["new"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            "No configuration found, missing pyproject.toml, run 'pogo init ...'",
        )

    @pytest.mark.usefixtures("pyproject")
    def test_non_interactive_file_written(self, monkeypatch, cli_runner, cwd):
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file.py"))

        result = cli_runner.invoke(["new", "--no-interactive"])

        assert result.exit_code == 0, result.output
        with (cwd / "new_file.py").open() as f:
            assert f.read() == dedent("""\
            --
            -- depends:

            -- migrate: apply

            -- migrate: rollback

            """)

    @pytest.mark.usefixtures("pyproject_no_database")
    def test_non_interactive_file_written_optional_database(self, monkeypatch, cli_runner, cwd):
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file.py"))

        result = cli_runner.invoke(["new", "--no-interactive"])

        assert result.exit_code == 0, result.output
        with (cwd / "new_file.py").open() as f:
            assert f.read() == dedent("""\
            --
            -- depends:

            -- migrate: apply

            -- migrate: rollback

            """)

    @pytest.mark.usefixtures("pyproject")
    def test_os_error(self, monkeypatch, cli_runner):
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock(side_effect=OSError))
        result = cli_runner.invoke(["new"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            "Error: could not open editor!",
        )

    @pytest.mark.usefixtures("pyproject")
    def test_no_changes(self, monkeypatch, cli_runner):
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        result = cli_runner.invoke(["new"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            "Abort: no changes made",
        )

    @pytest.mark.usefixtures("pyproject")
    def test_edit_detected_by_content(self, monkeypatch, cli_runner, migrations):
        """An edit is detected even when the save keeps the modification time."""
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=migrations / "new_file.sql"))

        def edit(args):
            path = Path(args[-1])
            mtime = path.stat().st_mtime_ns
            path.write_text(path.read_text().replace("--\n", "-- a message\n", 1))
            os.utime(path, ns=(mtime, mtime))

        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock(side_effect=edit))

        result = cli_runner.invoke(["new"])

        assert result.exit_code == 0, result.output
        assert (migrations / "new_file.sql").read_text().startswith("-- a message\n")

    @pytest.mark.usefixtures("pyproject")
    def test_changes_made(self, monkeypatch, cli_runner, migrations):
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=migrations / "new_file.sql"))
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))

        result = cli_runner.invoke(["new", "-v"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Created file: migrations/new_file.sql
            """).strip(),
        )

    @pytest.mark.usefixtures("pyproject")
    def test_subprocess_call(self, monkeypatch, tmp_path, cli_runner):
        f = tmp_path / "tmpfile"
        f.touch()
        mock_file = mock.MagicMock()
        mock_file.name = str(f)

        monkeypatch.setenv("EDITOR", "vim")
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "NamedTemporaryFile", mock.Mock(return_value=mock_file))

        cli_runner.invoke(["new", "--py"])

        assert new_command.subprocess.call.call_args == mock.call(["vim", str(f)])

    @pytest.mark.usefixtures("pyproject")
    def test_subprocess_call_dynamic_editor(self, monkeypatch, tmp_path, cli_runner):
        f = tmp_path / "tmpfile"
        f.touch()
        mock_file = mock.MagicMock()
        mock_file.name = str(f)

        monkeypatch.setenv("EDITOR", "vim {}")
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "NamedTemporaryFile", mock.Mock(return_value=mock_file))

        cli_runner.invoke(["new", "--py"])

        assert new_command.subprocess.call.call_args == mock.call(["vim", str(f)])

    @pytest.mark.usefixtures("pyproject")
    @pytest.mark.parametrize(
        ("extra_args", "expected"),
        [
            (
                [],
                dedent("""\
                --
                -- depends:

                -- migrate: apply

                -- migrate: rollback

                """),
            ),
            (
                ["--py"],
                dedent('''\
                """

                """

                __depends__ = []


                async def apply(db):
                    ...


                async def rollback(db):
                    ...
                '''),
            ),
        ],
    )
    def test_file_written(self, monkeypatch, cli_runner, cwd, extra_args, expected):
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file"))
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))

        result = cli_runner.invoke(["new", *extra_args])

        assert result.exit_code == 0, result.output
        with (cwd / "new_file").open() as f:
            assert f.read() == expected

    @pytest.mark.usefixtures("pyproject")
    @pytest.mark.parametrize(
        ("extra_args", "expected"),
        [
            (
                [],
                dedent("""\
                --
                -- depends: 20210101_01_rando-commit

                -- migrate: apply

                -- migrate: rollback

                """),
            ),
            (
                ["--py"],
                dedent('''\
                """

                """

                __depends__ = ["20210101_01_rando-commit"]


                async def apply(db):
                    ...


                async def rollback(db):
                    ...
                '''),
            ),
        ],
    )
    def test_dependency_detected_file_written(
        self,
        monkeypatch,
        cli_runner,
        cwd,
        migration_file_factory,
        extra_args,
        expected,
    ):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file.sql"))
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))

        result = cli_runner.invoke(["new", *extra_args])

        assert result.exit_code == 0, result.output
        with (cwd / "new_file.sql").open() as f:
            assert f.read() == expected

    @pytest.mark.usefixtures("pyproject")
    @pytest.mark.parametrize(
        ("extra_args", "expected"),
        [
            (
                [],
                dedent("""\
                --
                -- depends: 20210101_01_rando-commit 20210101_02_rando-commit

                -- migrate: apply

                -- migrate: rollback

                """),
            ),
            (
                ["--py"],
                dedent('''\
                """

                """

                __depends__ = ["20210101_01_rando-commit", "20210101_02_rando-commit"]


                async def apply(db):
                    ...


                async def rollback(db):
                    ...
                '''),
            ),
        ],
    )
    def test_multiple_head_dependencies_detected_file_written(
        self,
        monkeypatch,
        cli_runner,
        cwd,
        migration_file_factory,
        extra_args,
        expected,
    ):
        migration_file_factory(
            "20200101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20200101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20200101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file.sql"))
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))

        result = cli_runner.invoke(["new", *extra_args])

        assert result.exit_code == 0, result.output
        with (cwd / "new_file.sql").open() as f:
            assert f.read() == expected

    @pytest.mark.usefixtures("pyproject")
    def test_load_failed_quit(self, monkeypatch, cli_runner):
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))
        monkeypatch.setattr(new_command.Migration, "load", mock.Mock(side_effect=Exception))

        result = cli_runner.invoke(["new"], stdin="q\n")

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Error loading migration.
            Retry editing? [Ynqh]: q
            """),
        )

    @pytest.mark.usefixtures("pyproject")
    def test_retry_ignores_invalid_input(self, monkeypatch, cli_runner):
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))
        monkeypatch.setattr(new_command.Migration, "load", mock.Mock(side_effect=Exception))

        result = cli_runner.invoke(["new"], stdin="a\nb\nq\n")

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Error loading migration.
            Retry editing? [Ynqh]: a
            Retry editing? [Ynqh]: b
            Retry editing? [Ynqh]: q
            """),
        )

    @pytest.mark.usefixtures("pyproject")
    def test_retry_rejects_combined_choice(self, monkeypatch, cli_runner):
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))
        monkeypatch.setattr(new_command.Migration, "load", mock.Mock(side_effect=Exception))

        result = cli_runner.invoke(["new"], stdin="yn\nq\n")

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Error loading migration.
            Retry editing? [Ynqh]: yn
            Retry editing? [Ynqh]: q
            """),
        )

    @pytest.mark.usefixtures("pyproject")
    def test_retry_help(self, monkeypatch, cli_runner):
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))
        monkeypatch.setattr(new_command.Migration, "load", mock.Mock(side_effect=Exception))

        result = cli_runner.invoke(["new"], stdin="h\nq\n")

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Error loading migration.
            Retry editing? [Ynqh]: h
            y: reopen the migration file in your editor
            n: save the migration as-is, without re-editing
            q: quit without saving the migration
            h: show this help

            Retry editing? [Ynqh]: q
            """),
        )

    @pytest.mark.usefixtures("pyproject")
    def test_load_failed_retry_and_exit(self, monkeypatch, cli_runner, cwd):
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file.py"))
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))
        monkeypatch.setattr(new_command.Migration, "load", mock.Mock(side_effect=Exception))

        result = cli_runner.invoke(["new"], stdin="y\nn\n")

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Error loading migration.
            Retry editing? [Ynqh]: y
            Error loading migration.
            Retry editing? [Ynqh]: n
            Created file: new_file.py
            """),
        )

    @pytest.mark.usefixtures("pyproject")
    def test_load_failed_default_and_exit(self, monkeypatch, cli_runner, cwd):
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=cwd / "new_file.py"))
        monkeypatch.setattr(new_command.subprocess, "call", mock.Mock())
        monkeypatch.setattr(new_command, "unchanged", mock.Mock(return_value=False))
        monkeypatch.setattr(new_command.Migration, "load", mock.Mock(side_effect=Exception))

        result = cli_runner.invoke(["new"], stdin="\nn\n")

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Error loading migration.
            Retry editing? [Ynqh]:
            Error loading migration.
            Retry editing? [Ynqh]: n
            Created file: new_file.py
            """),
        )


class TestHistory:
    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_no_migrations(self, cli_runner):
        result = cli_runner.invoke(["history"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            STATUS    ID    FORMAT
            --------  ----  --------
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_migrations_not_applied(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["history"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            STATUS    ID                        FORMAT
            --------  ------------------------  --------
            U         20210101_02_rando-commit  sql
            U         20210101_01_rando-commit  sql
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    def test_migrations_missing_config(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["history", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Database connection can not be established, migration status can not be determined.
            STATUS    ID                        FORMAT
            --------  ------------------------  --------
            U         20210101_02_rando-commit  sql
            U         20210101_01_rando-commit  sql
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    def test_migrations_missing_config_manual_override(
        self,
        migration_file_factory,
        cli_runner,
        postgres_dsn,
    ):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["history", "-v", "--database", postgres_dsn])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            STATUS    ID                        FORMAT
            --------  ------------------------  --------
            U         20210101_02_rando-commit  sql
            U         20210101_01_rando-commit  sql
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_migrations_partial_applied(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["history"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            STATUS    ID                        FORMAT
            --------  ------------------------  --------
            A         20210101_01_rando-commit  sql
            U         20210101_02_rando-commit  sql
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_migrations_partial_applied_only_unapplied(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["history", "--unapplied"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            STATUS    ID                        FORMAT
            --------  ------------------------  --------
            U         20210101_02_rando-commit  sql
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_migrations_partial_applied_unapplied_simple(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["history", "--unapplied", "--simple"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            U 20210101_02_rando-commit sql
            """),
        )


class Base:
    async def assert_tables(self, db_session, tables):
        stmt = """
        SELECT schemaname, tablename
        FROM pg_tables
        WHERE  schemaname in ('public', 'pogo')
        ORDER BY schemaname, tablename
        """
        results = await db_session.fetch(stmt)

        assert [
            f"{r['schemaname']}.{r['tablename']}" for r in results if not r["tablename"].startswith("_pogo")
        ] == tables

    async def assert_schemas(self, db_session, schemas):
        stmt = """
        SELECT schema_name
        FROM information_schema.schemata
        WHERE  schema_name NOT IN ('pg_toast', 'pg_catalog', 'information_schema')
        ORDER BY schema_name
        """
        results = await db_session.fetch(stmt)

        assert [r["schema_name"] for r in results] == schemas


class TestApply(Base):
    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_apply_success_missing_config(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["apply", "-v"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Required config `database_config` is not set.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_apply_success_missing_config_manual_override(
        self,
        cli_runner,
        migration_file_factory,
        db_session,
        postgres_dsn,
    ):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["apply", "-v", "--database", postgres_dsn])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Applying 20210101_01_rando-commit
            Applying 20210101_02_rando-commit
            """),
        )
        await self.assert_tables(db_session, ["public.table_one", "public.table_two"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_apply_success(self, cli_runner, migration_file_factory, db_session):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["apply", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Applying 20210101_01_rando-commit
            Applying 20210101_02_rando-commit
            """),
        )
        await self.assert_tables(db_session, ["public.table_one", "public.table_two"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_apply_success_multiple_schemas(self, cli_runner, migration_file_factory, db_session):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["apply", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Applying 20210101_01_rando-commit
            Applying 20210101_02_rando-commit
            """),
        )
        result = cli_runner.invoke(["apply", "-v", "--schema", "pogo", "--create-schema"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Applying 20210101_01_rando-commit
            Applying 20210101_02_rando-commit
            """),
        )
        await self.assert_tables(
            db_session,
            ["pogo.table_one", "pogo.table_two", "public.table_one", "public.table_two"],
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_apply_failure(self, cli_runner, migration_file_factory, db_session):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["apply", "-v"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Applying 20210101_01_rando-commit
            Applying 20210101_02_rando-commit
            Failed to apply 20210101_02_rando-commit: PostgresSyntaxError: syntax error at or near ";"
            """),
        )

        await self.assert_tables(db_session, ["public.table_one"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_apply_failure_verbose(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["apply", "-vvv"])
        assert result.exit_code == 1, result.output
        assert 'DuplicateTableError: relation "table_one" already exists' in result.output


class TestRollback(Base):
    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_rollback_missing_configuration(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        await db_session.execute("create table table_one();create table table_two()")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        result = cli_runner.invoke(["rollback", "--all", "-v"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Required config `database_config` is not set.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_rollback_missing_configuration_manual_override(
        self,
        cli_runner,
        migration_file_factory,
        db_session,
        postgres_dsn,
    ):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        await db_session.execute("create table table_one();create table table_two()")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        result = cli_runner.invoke(["rollback", "--all", "-v", "--database", postgres_dsn])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_02_rando-commit
            Rolling back 20210101_01_rando-commit
            """),
        )
        await self.assert_tables(db_session, [])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_success(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        await db_session.execute("create table table_one();create table table_two()")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        result = cli_runner.invoke(["rollback", "--all", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_02_rando-commit
            Rolling back 20210101_01_rando-commit
            """),
        )
        await self.assert_tables(db_session, [])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_partial_success(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        await db_session.execute("create table table_one();create table table_two()")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        result = cli_runner.invoke(["rollback", "--count", "1", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_02_rando-commit
            """),
        )
        await self.assert_tables(db_session, ["public.table_one"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_drop_schema(self, cli_runner, migration_file_factory, db_session):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        cli_runner.invoke(["apply", "--schema", "pogo", "--create-schema"])
        result = cli_runner.invoke(["rollback", "--all", "-v", "--schema", "pogo", "--drop-schema"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_02_rando-commit
            Rolling back 20210101_01_rando-commit
            """),
        )
        await self.assert_tables(db_session, [])
        await self.assert_schemas(db_session, ["public"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_partial_wont_drop_schema(self, cli_runner, migration_file_factory, db_session):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        cli_runner.invoke(["apply", "--schema", "pogo", "--create-schema"])
        result = cli_runner.invoke(["rollback", "--count", "1", "-v", "--schema", "pogo", "--drop-schema"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_02_rando-commit
            migrations still exist, can't drop schema.
            """),
        )
        await self.assert_tables(db_session, ["pogo.table_one"])
        await self.assert_schemas(db_session, ["pogo", "public"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_partial_success_multi_schema(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        await db_session.execute("create table table_one();create table table_two()")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            DROP TABLE table_two;
            """),
        )
        cli_runner.invoke(["apply"])
        cli_runner.invoke(["apply", "--schema", "pogo", "--create-schema"])
        result = cli_runner.invoke(["rollback", "--count", "1", "-v", "--schema", "pogo"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_02_rando-commit
            """),
        )
        await self.assert_tables(db_session, ["pogo.table_one", "public.table_one", "public.table_two"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_failure(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await db_session.execute("create table table_one();create table table_two()")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_one;
            DROP TABLE table_two;
            DROP TABLE table_three;
            """),
        )
        result = cli_runner.invoke(["rollback", "-v"])
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Rolling back 20210101_01_rando-commit
            Failed to rollback 20210101_01_rando-commit: UndefinedTableError: table "table_three" does not exist
            """),
        )

        await self.assert_tables(db_session, ["public.table_one", "public.table_two"])

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_rollback_failure_verbose(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            DROP TABLE table_one;
            """),
        )
        result = cli_runner.invoke(["rollback", "-vvv"])
        assert result.exit_code == 1, result.output
        assert 'UndefinedTableError: table "table_one" does not exist' in result.output


class TestValidate:
    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_validate_clean(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one()
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE TABLE table_two()
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["validate", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output("")

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_validate_invalid_sql(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one();
            -- migrate: rollback
            DROP TABLE;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            CREATE INDEX foo;
            -- migrate: rollback
            DROP INDEX;
            DROP AGGREGATE lock;
            """),
        )
        result = cli_runner.invoke(["validate", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            20210101_01_rando-commit: Expected table name but got <token>. Line: 1, Column: 10
            DROP TABLE;
            20210101_02_rando-commit: Expected table name but got <token>. Line: 1, Column: 16
            CREATE INDEX foo;
            20210101_02_rando-commit: Expected table name but got <token>. Line: 1, Column: 10
            DROP INDEX;
            sqlglot failed to parse, falling back to sqlparse.
            Can not extract table from DDL statement in migration 20210101_02_rando-commit, check that table name is not a reserved word.
            DROP AGGREGATE lock;
            """),
            normalise=normalise_sqlglot_token,
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_validate_checks_py(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_rando-commit",
            "py",
            dedent('''
            """
            second migration
            """
            __depends__ = []
            __transaction__ = False

            async def apply(db):
                await db.execute("CREATE TABLE one();")
                await db.execute("CREATE INDEX foo;")

            async def rollback(db):
                await db.execute("DROP INDEX;")
                await db.execute("DROP TABLE;")
                await db.execute("DROP AGGREGATE lock;")
            '''),
        )
        result = cli_runner.invoke(["validate", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Running python migration 20210101_01_rando-commit against a mock connection, side effects outside the database still happen.
            20210101_01_rando-commit: Expected table name but got <token>. Line: 1, Column: 16
            CREATE INDEX foo;
            20210101_01_rando-commit: Expected table name but got <token>. Line: 1, Column: 10
            DROP INDEX;
            20210101_01_rando-commit: Expected table name but got <token>. Line: 1, Column: 10
            DROP TABLE;
            sqlglot failed to parse, falling back to sqlparse.
            Can not extract table from DDL statement in migration 20210101_01_rando-commit, check that table name is not a reserved word.
            DROP AGGREGATE lock;
            """),
            normalise=normalise_sqlglot_token,
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_validate_py_parametrized(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_abcde-first-migration",
            "py",
            dedent('''
            """
            second migration
            """
            __depends__ = []
            __transaction__ = False

            async def apply(db):
                a = "1"
                await db.execute('UPDATE "table" SET col = $1', a)

            async def rollback(db):
                await db.execute(query='DROP TABLE "table";')
            '''),
        )
        result = cli_runner.invoke(["validate", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Running python migration 20210101_01_abcde-first-migration against a mock connection, side effects outside the database still happen.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_validate_skips_py_error(self, cli_runner, migration_file_factory):
        migration_file_factory(
            "20210101_01_abcde-first-migration",
            "py",
            dedent('''
            """
            second migration
            """
            __depends__ = []
            __transaction__ = False

            async def apply(db):
                raise Exception

            async def rollback(db):
                raise Exception
            '''),
        )
        result = cli_runner.invoke(["validate", "-v"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Running python migration 20210101_01_abcde-first-migration against a mock connection, side effects outside the database still happen.
            Can't validate python migration 20210101_01_abcde-first-migration (apply), skipping...
            Can't validate python migration 20210101_01_abcde-first-migration (rollback), skipping...
            """),
        )


class TestMark:
    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_mark_no_migrations(self, cli_runner):
        result = cli_runner.invoke(["mark"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            "",
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_mark_missing_config(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["mark"], stdin="y\nn\n")
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Required config `database_config` is not set.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_mark_missing_config_manual_override(
        self,
        cli_runner,
        migration_file_factory,
        db_session,
        postgres_dsn,
    ):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["mark", "--database", postgres_dsn], stdin="y\nn\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Mark 20210101_02_rando-commit as applied? [y/N]: y
            Mark 20210101_03_rando-commit as applied? [y/N]: n
            """),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {"20210101_01_rando-commit", "20210101_02_rando-commit"}

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_mark_migrations_applied(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["mark"], stdin="y\nn\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Mark 20210101_02_rando-commit as applied? [y/N]: y
            Mark 20210101_03_rando-commit as applied? [y/N]: n
            """),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {"20210101_01_rando-commit", "20210101_02_rando-commit"}

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_mark_migration_applied(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["mark", "--migration", "20210101_02_rando-commit"], stdin="y\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Mark 20210101_02_rando-commit as applied? [y/N]: y
            """),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {"20210101_01_rando-commit", "20210101_02_rando-commit"}

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_mark_migrations_non_interactive(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["mark", "--no-interactive"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent(""),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {
            "20210101_01_rando-commit",
            "20210101_02_rando-commit",
            "20210101_03_rando-commit",
        }


class TestPlugins:
    """Commands that read migration state see plugin migrations where pogo-core applies them."""

    @pytest.fixture(autouse=True)
    def _plugin(self, cwd, monkeypatch, migration_file_factory):
        plugin_migrations = cwd / "plugin_migrations"
        plugin_migrations.mkdir()
        (plugin_migrations / "20250101_01_rando-plugin.sql").write_text(
            "-- plugin\n-- depends:\n\n-- migrate: apply\n-- migrate: rollback\n",
        )
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            "-- commit\n-- depends:\n-- migrate: apply\n-- migrate: rollback\n",
        )
        monkeypatch.setattr(
            plugins,
            "discover_migrations",
            mock.Mock(return_value=[("owner", plugins.Plugin(plugin_migrations, schema="owned"))]),
        )

    @pytest.mark.usefixtures("pyproject")
    async def test_history_shows_plugin(self, cli_runner, db_session):
        await sql.migration_applied(db_session, "20250101_01_rando-plugin", "hash", schema_name="owned", plugin="owner")

        result = cli_runner.invoke(["history"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            STATUS    ID                        FORMAT    PLUGIN
            --------  ------------------------  --------  --------
            U         20210101_01_rando-commit  sql
            A         20250101_01_rando-plugin  sql       owner
            """),
        )

    async def recorded(self, db_session):
        stmt = "SELECT migration_id, schema_name, plugin FROM public._pogo_migration ORDER BY migration_id"
        return [tuple(r) for r in await db_session.fetch(stmt)]

    @pytest.mark.usefixtures("pyproject")
    async def test_mark_records_plugin_schema(self, cli_runner, db_session, monkeypatch):
        lock = mock.Mock(wraps=sql.lock)
        monkeypatch.setattr(sql, "lock", lock)

        result = cli_runner.invoke(["mark", "--no-interactive"])

        assert result.exit_code == 0, result.output
        assert await self.recorded(db_session) == [
            ("20210101_01_rando-commit", "public", ""),
            ("20250101_01_rando-plugin", "owned", "owner"),
        ]
        # ensure_pogo_sync takes the lock without a logger; the command passes its context.
        assert [len(c.args) for c in lock.call_args_list] == [1, 2]

    @pytest.mark.usefixtures("pyproject")
    async def test_unmark_removes_from_plugin_schema(self, cli_runner, db_session, monkeypatch):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20250101_01_rando-plugin", "hash", schema_name="owned", plugin="owner")
        lock = mock.Mock(wraps=sql.lock)
        monkeypatch.setattr(sql, "lock", lock)

        result = cli_runner.invoke(["unmark", "--migration", "20250101_01_rando-plugin"], stdin="y\n")

        assert result.exit_code == 0, result.output
        assert await self.recorded(db_session) == [("20210101_01_rando-commit", "public", "")]
        # ensure_pogo_sync takes the lock without a logger; the command passes its context.
        assert [len(c.args) for c in lock.call_args_list] == [1, 2]

    @pytest.mark.usefixtures("pyproject")
    async def test_rollback_leaves_plugins_out(self, cli_runner, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20250101_01_rando-plugin", "hash", schema_name="owned", plugin="owner")

        result = cli_runner.invoke(["rollback", "--all", "-v"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output("Rolling back 20210101_01_rando-commit\n")
        assert await self.recorded(db_session) == [("20250101_01_rando-plugin", "owned", "owner")]

    @pytest.mark.usefixtures("pyproject")
    async def test_rollback_plugin(self, cli_runner, db_session, cwd):
        # Unqualified names resolve to the plugin's schema.
        (cwd / "plugin_migrations" / "20250101_01_rando-plugin.sql").write_text(
            "-- plugin\n-- depends:\n\n-- migrate: apply\n-- migrate: rollback\nDROP TABLE marker;\n",
        )
        await db_session.execute("CREATE SCHEMA owned; CREATE TABLE owned.marker()")
        # The plugin's latest migration, though a project migration was applied after it.
        await sql.migration_applied(db_session, "20250101_01_rando-plugin", "hash", schema_name="owned", plugin="owner")
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")

        result = cli_runner.invoke(["rollback", "--plugin", "owner", "-v"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output("Rolling back 20250101_01_rando-plugin\n")
        assert await self.recorded(db_session) == [("20210101_01_rando-commit", "public", "")]
        assert not await db_session.fetchval("SELECT to_regclass('owned.marker')")

    @pytest.mark.usefixtures("pyproject")
    def test_rollback_unknown_plugin(self, cli_runner):
        result = cli_runner.invoke(["rollback", "--plugin", "other"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("No plugin named other, installed plugins: owner.")

    @pytest.mark.usefixtures("pyproject")
    async def test_rollback_plugin_drops_its_schema(self, cli_runner, db_session):
        await db_session.execute("CREATE SCHEMA owned")
        await sql.migration_applied(db_session, "20250101_01_rando-plugin", "hash", schema_name="owned", plugin="owner")
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")

        result = cli_runner.invoke(["rollback", "--all", "--plugin", "owner", "--drop-schema"])

        assert result.exit_code == 0, result.output
        assert not await db_session.fetchval("SELECT count(*) FROM pg_namespace WHERE nspname = 'owned'")
        assert await self.recorded(db_session) == [("20210101_01_rando-commit", "public", "")]

    @pytest.mark.usefixtures("pyproject")
    async def test_rollback_plugin_without_schema_keeps_project_schema(self, cli_runner, monkeypatch, cwd):
        monkeypatch.setattr(
            plugins,
            "discover_migrations",
            mock.Mock(return_value=[("shared", plugins.Plugin(cwd / "plugin_migrations"))]),
        )

        result = cli_runner.invoke(["rollback", "--all", "--plugin", "shared", "--drop-schema"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("shared has no schema of its own to drop.")


class TestUnMark:
    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_unmark_no_migrations(self, cli_runner):
        result = cli_runner.invoke(["unmark"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            "",
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_unmark_missing_config(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["unmark"], stdin="y\nn\n")
        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            Required config `database_config` is not set.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_unmark_missing_config_manual_override(
        self,
        cli_runner,
        migration_file_factory,
        db_session,
        postgres_dsn,
    ):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["unmark", "--database", postgres_dsn], stdin="y\nn\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Unmark 20210101_02_rando-commit as applied? [y/N]: y
            Unmark 20210101_01_rando-commit as applied? [y/N]: n
            """),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {"20210101_01_rando-commit"}

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_unmark_migrations(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["unmark"], stdin="y\nn\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Unmark 20210101_02_rando-commit as applied? [y/N]: y
            Unmark 20210101_01_rando-commit as applied? [y/N]: n
            """),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {"20210101_01_rando-commit"}

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_unmark_migrations_non_interactive(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            "-- commit\n-- depends:\n-- migrate: apply\n-- migrate: rollback\n",
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            "-- commit\n-- depends: 20210101_01_rando-commit\n-- migrate: apply\n-- migrate: rollback\n",
        )

        result = cli_runner.invoke(["unmark", "--no-interactive"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output("")
        assert await sql.get_applied_migrations(db_session, schema_name="public") == set()

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_unmark_migration(self, cli_runner, migration_file_factory, db_session):
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")
        await sql.migration_applied(db_session, "20210101_02_rando-commit", "hash2", schema_name="public")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        result = cli_runner.invoke(["unmark", "--migration", "20210101_02_rando-commit"], stdin="y\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Unmark 20210101_02_rando-commit as applied? [y/N]: y
            """),
        )
        applied_migrations = await sql.get_applied_migrations(db_session, schema_name="public")
        assert applied_migrations == {"20210101_01_rando-commit"}


class TestMigrateYoyo:
    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_skip_files(self, migration_file_factory, cli_runner, db_session):
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            CREATE TABLE table_one();
            """),
        )
        migration_file_factory(
            "20210101_01_rando-commit",
            "rollback.sql",
            dedent("""
            -- commit
            -- depends:
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit2",
            "sql",
            dedent("""
            -- commit2
            -- depends: 20210101_01_rando-commit
            CREATE TABLE table_two()
            """),
        )

        result = cli_runner.invoke(["migrate-yoyo", "--skip-files", "-vvv"])
        assert result.exit_code == 0
        cli_runner.assert_output(
            dedent("""\
            skip-files set, ignoring existing migration files.
            """),
        )

    @pytest.mark.usefixtures("migrations")
    @pytest.mark.parametrize("schema", ["public", "unit"])
    async def test_history_copied(self, cli_runner, db_session, pyproject_factory, schema):
        pyproject_factory({"migrations": "./migrations", "database_config": "{POSTGRES_DSN}", "schema": schema})
        await sql.create_schema(db_session, schema_name=schema)
        # yoyo keeps its history on the search path; the command sets it to the configured schema.
        await db_session.execute(f"SET search_path TO {schema}")
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        await db_session.execute(
            "INSERT INTO _yoyo_migration VALUES ('hash1', '20210101_01_rando-one', '2021-01-01'), "
            "('hash2', '20210101_02_rando-two', '2021-01-02')",
        )

        result = cli_runner.invoke(["migrate-yoyo", "--skip-files"])

        assert result.exit_code == 0, result.output
        assert await sql.get_applied_migrations(db_session, schema_name=schema) == {
            "20210101_01_rando-one",
            "20210101_02_rando-two",
        }

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_missing_config(self, cli_runner, db_session):
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")

        result = cli_runner.invoke(["migrate-yoyo", "-v"])
        assert result.exit_code == 1
        cli_runner.assert_output(
            dedent("""\
            Required config `database_config` is not set.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject_no_database")
    async def test_missing_config_manual_override(self, cli_runner, db_session, postgres_dsn):
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")

        result = cli_runner.invoke(["migrate-yoyo", "-vvv", "--database", postgres_dsn])
        assert result.exit_code == 0
        cli_runner.assert_output(
            dedent("""\
            migration history exists, skipping yoyo migration.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_history_already_loaded(self, cli_runner, db_session):
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        await sql.migration_applied(db_session, "20210101_01_rando-commit", "hash", schema_name="public")

        result = cli_runner.invoke(["migrate-yoyo", "-vvv"])
        assert result.exit_code == 0
        cli_runner.assert_output(
            dedent("""\
            migration history exists, skipping yoyo migration.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_no_yoyo_history(self, cli_runner):
        result = cli_runner.invoke(["migrate-yoyo", "-vvv"])
        assert result.exit_code == 0
        cli_runner.assert_output(
            dedent("""\
            yoyo migration history missing, skipping yoyo migration.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_sql_files_converted(self, migration_file_factory, cli_runner, db_session):
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            CREATE TABLE table_one();
            """),
        )
        migration_file_factory(
            "20210101_01_rando-commit",
            "rollback.sql",
            dedent("""
            -- commit
            -- depends:
            DROP TABLE table_one;
            """),
        )
        migration_file_factory(
            "20210101_02_rando-commit2",
            "sql",
            dedent("""
            -- commit2
            -- depends: 20210101_01_rando-commit
            CREATE TABLE table_two()
            """),
        )

        result = cli_runner.invoke(["migrate-yoyo"])
        assert result.exit_code == 0
        cli_runner.assert_output(
            dedent("""\
            Converted 'migrations/20210101_01_rando-commit.sql' successfully.
            Converted 'migrations/20210101_02_rando-commit2.sql' successfully.
            """),
        )

    @pytest.mark.usefixtures("migrations", "pyproject")
    async def test_py_files_skipped(self, migration_file_factory, cli_runner, db_session):
        await db_session.execute("""
        create table _yoyo_migration (
            migration_hash varchar(64),
            migration_id varchar(255),
            applied_at_utc timestamp
        );""")
        migration_file_factory(
            "20210101_01_rando-commit",
            "py",
            "ignored",
        )

        result = cli_runner.invoke(["migrate-yoyo"])
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            Python files can not be migrated reliably, please manually update 'migrations/20210101_01_rando-commit.py'.
            """),
        )


@pytest.mark.usefixtures("pyproject")
class TestRemove:
    def test_migration_removed_from_chain(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp = migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )

        result = cli_runner.invoke(["remove", "20210101_02_rando"])
        assert result.exit_code == 0, result.output

        assert mp.exists() is False

    def test_migration_removed_from_chain_with_backup(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp = migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )

        result = cli_runner.invoke(["remove", "20210101_02_rando", "--backup"])
        assert result.exit_code == 0, result.output

        assert mp.exists() is False
        assert Path(f"{mp}.bak").exists() is True


ARGPARSE_ERROR = 2  # argparse's exit code for invalid arguments


class TestCliOptions:
    @pytest.mark.usefixtures("migrations", "pyproject")
    @pytest.mark.parametrize("count", ["0", "-1", "two"])
    def test_rollback_count_below_one_rejected(self, cli_runner, count):
        result = cli_runner.invoke(["rollback", "--count", count])

        assert result.exit_code == ARGPARSE_ERROR
        assert f"argument -c/--count: must be a whole number of at least 1, got '{count}'" in cli_runner.err

    @pytest.mark.usefixtures("migrations", "pyproject")
    def test_rollback_all_and_count_exclusive(self, cli_runner):
        result = cli_runner.invoke(["rollback", "--all", "--count", "2"])

        assert result.exit_code == ARGPARSE_ERROR
        assert "not allowed with argument --all" in cli_runner.err

    @pytest.mark.parametrize("command", ["init", "remove", "squash", "clean", "validate", "mark", "unmark"])
    def test_m_only_for_new_message(self, cli_runner, command):
        result = cli_runner.invoke([command, "-m", "value"])

        assert result.exit_code == ARGPARSE_ERROR
        assert "unrecognized arguments: -m" in cli_runner.err


class TestRemovePrefix:
    @pytest.fixture(autouse=True)
    def _migrations(self, migration_file_factory, pyproject):  # noqa: ARG002
        migration_file_factory(
            "20240101_01_rando-one",
            "sql",
            "-- one\n-- depends:\n-- migrate: apply\n-- migrate: rollback\n",
        )
        migration_file_factory(
            "20240101_02_rando-two",
            "sql",
            "-- two\n-- depends: 20240101_01_rando-one\n-- migrate: apply\n-- migrate: rollback\n",
        )
        migration_file_factory(
            "20250101_01_rando-three",
            "sql",
            "-- three\n-- depends: 20240101_02_rando-two\n-- migrate: apply\n-- migrate: rollback\n",
        )

    def test_ambiguous_prefix_rejected(self, cli_runner, migrations):
        result = cli_runner.invoke(["remove", "2024"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            dedent("""\
            '2024' matches 2 migrations, use more of the id:
              20240101_01_rando-one
              20240101_02_rando-two
            """),
        )
        assert sorted(p.stem for p in migrations.iterdir()) == [
            "20240101_01_rando-one",
            "20240101_02_rando-two",
            "20250101_01_rando-three",
        ]

    def test_no_match(self, cli_runner):
        result = cli_runner.invoke(["remove", "2023"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("No migration matches '2023'.")

    def test_unique_prefix_removed(self, cli_runner, migrations):
        result = cli_runner.invoke(["remove", "20240101_02"])

        assert result.exit_code == 0, result.output
        assert sorted(p.stem for p in migrations.iterdir()) == ["20240101_01_rando-one", "20250101_01_rando-three"]
        assert "-- depends: 20240101_01_rando-one\n" in (migrations / "20250101_01_rando-three.sql").read_text()


class TestConnectionClosed:
    @pytest.mark.usefixtures("migrations", "pyproject")
    @pytest.mark.parametrize(
        "args",
        [
            ["history"],
            ["apply"],
            ["rollback"],
            ["mark", "--no-interactive"],
            ["unmark"],
            ["migrate-yoyo", "--skip-files"],
        ],
    )
    def test_command_closes_connection(self, cli_runner, connection_close, args):
        result = cli_runner.invoke(args)

        assert result.exit_code == 0, result.output
        assert connection_close.await_count == 1


class TestHelp:
    def test_no_command_prints_help(self, cli_runner):
        result = cli_runner.invoke([])

        assert result.exit_code == 0
        assert result.output.startswith("usage: pogo [OPTIONS] COMMAND [ARGS]...")
        for command in ("init", "new", "history", "apply", "rollback", "mark", "unmark", "migrate-yoyo"):
            assert f"\n    {command} " in result.output

    def test_no_default_none(self, cli_runner):
        result = cli_runner.invoke(["remove", "--help"])

        assert result.exit_code == 0
        assert "(default: None)" not in result.output
        assert "(default: False)" in result.output


@pytest.mark.usefixtures("pyproject")
class TestClean:
    def test_bak_files_removed(self, migration_file_factory, cli_runner):
        b1 = migration_file_factory(
            "20210101_01_rando-commit",
            "sql.bak",
            dedent("""
            -- commit
            -- depends: 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        b2 = migration_file_factory(
            "20210101_02_rando-commit",
            "sql.bak",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp = migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )

        result = cli_runner.invoke(["clean"])
        assert result.exit_code == 0, result.output

        assert b1.exists() is False
        assert b2.exists() is False
        assert mp.exists() is True


@pytest.mark.usefixtures("pyproject")
class TestSquash:
    def test_simple_squash_all_sql(self, migration_file_factory, cli_runner):
        old = migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);
            INSERT INTO one (id) VALUES (1);
            -- migrate: rollback
            DELETE FROM one;
            DROP TABLE one;
            """),
        )
        new = migration_file_factory(
            "20210101_02_efgh-second-migration",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_abcd-first-migration

            -- migrate: apply
            CREATE TABLE two (id INT);
            UPDATE one SET id = 2;
            -- migrate: rollback
            UPDATE one SET id = 1;
            DROP TABLE two;
            """),
        )

        result = cli_runner.invoke(["squash", "-vvv"])
        assert result.exit_code == 0, result.output

        assert old.exists() is False
        assert new.read_text() == dedent("""\
        -- commit
        -- depends:

        -- squashed: 20210101_01_abcd-first-migration

        -- migrate: apply

        -- Squash one statements.

        CREATE TABLE one (id INT);

        -- Squash two statements.

        CREATE TABLE two (id INT);

        -- Squash data statements.

        INSERT INTO one (id) VALUES (1);

        UPDATE one SET id = 2;

        -- migrate: rollback

        -- Squash data statements.

        UPDATE one SET id = 1;

        DELETE FROM one;

        -- Squash two statements.

        DROP TABLE two;

        -- Squash one statements.

        DROP TABLE one;
        """)

    def test_apply_reserved_keyword_names_errors_trapped(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            DROP AGGREGATE lock;
            -- migrate: rollback
            """),
        )

        result = cli_runner.invoke(["squash"])
        assert result.exit_code == 1, result.output

        cli_runner.assert_output(
            "Can not extract table from DDL statement in migration 20210101_01_abcd-first-migration",
        )

    def test_rollback_reserved_keyword_names_errors_trapped(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            CREATE AGGREGATE lock;
            """),
        )

        result = cli_runner.invoke(["squash"])
        assert result.exit_code == 1, result.output

        cli_runner.assert_output(
            "Can not extract table from DDL statement in migration 20210101_01_abcd-first-migration",
        )

    def test_prompt_update(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);
            UPDATE one SET id = 1;
            -- migrate: rollback
            DROP TABLE one;
            """),
        )
        new = migration_file_factory(
            "20210101_02_efgh-second-migration",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_abcd-first-migration

            -- migrate: apply
            CREATE TABLE two (id INT);
            UPDATE one SET id = 2;
            -- migrate: rollback
            DROP TABLE two;
            """),
        )

        result = cli_runner.invoke(["squash", "--update-prompt"], stdin="\nn\n")
        assert result.exit_code == 0, result.output

        assert new.read_text() == dedent("""\
        -- commit
        -- depends:

        -- squashed: 20210101_01_abcd-first-migration

        -- migrate: apply

        -- Squash one statements.

        CREATE TABLE one (id INT);

        -- Squash two statements.

        CREATE TABLE two (id INT);

        -- Squash data statements.

        UPDATE one SET id = 1;

        -- migrate: rollback

        -- Squash two statements.

        DROP TABLE two;

        -- Squash one statements.

        DROP TABLE one;
        """)

    def test_prompt_update_shows_neighbouring_statements(self, migration_file_factory, cli_runner):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);
            -- migrate: rollback
            DROP TABLE one;
            """),
        )
        new = migration_file_factory(
            "20210101_02_efgh-second-migration",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_abcd-first-migration

            -- migrate: apply
            UPDATE one SET id = 1;
            INSERT INTO one (id) VALUES (2);
            -- migrate: rollback
            DELETE FROM one;
            """),
        )

        result = cli_runner.invoke(["squash", "--update-prompt"], stdin="n\n")
        assert result.exit_code == 0, result.output
        # The update is the first statement: nothing is shown before it.
        cli_runner.assert_output(
            dedent("""

            >> UPDATE one SET id = 1;
               INSERT INTO one (id) VALUES (2);

            Include update statement [Y/n]: n
            """),
        )
        assert new.read_text() == dedent("""\
        -- commit
        -- depends:

        -- squashed: 20210101_01_abcd-first-migration

        -- migrate: apply

        -- Squash one statements.

        CREATE TABLE one (id INT);

        -- Squash data statements.

        INSERT INTO one (id) VALUES (2);

        -- migrate: rollback

        -- Squash data statements.

        DELETE FROM one;

        -- Squash one statements.

        DROP TABLE one;
        """)

    def test_unparsable_statement_errors(self, migration_file_factory, cli_runner):
        original = migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            "-- commit\n-- depends:\n\n-- migrate: apply\nCREATE TABLE one (id INT);\n-- migrate: rollback\nDROP TABLE;\n",
        )
        contents = original.read_text()

        result = cli_runner.invoke(["squash"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output(
            "20210101_01_abcd-first-migration: Expected table name but got <token>. Line: 1, Column: 10\n",
            normalise=normalise_sqlglot_token,
        )
        assert original.read_text() == contents

    def test_python_and_non_transaction_skipped(self, migration_file_factory, cli_runner, migrations):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- first migration
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);

            -- migrate: rollback
            DROP TABLE one;
            """),
        )
        migration_file_factory(
            "20210101_02_efgh-second-migration",
            "py",
            dedent('''
            """
            second migration
            """
            __depends__ = ["20210101_01_abcd-first-migration"]
            __transaction__ = False

            async def apply(db):
                await db.execute("CREATE TABLE two();")

            async def rollback(db):
                await db.execute("DROP TABLE two;")
            '''),
        )
        migration_file_factory(
            "20210101_03_ijkl-third-migration",
            "sql",
            dedent("""
            -- third migration
            -- depends: 20210101_02_efgh-second-migration

            -- migrate: apply
            CREATE TABLE three (id INT);
            -- migrate: rollback
            DROP TABLE three;
            """),
        )
        new = migration_file_factory(
            "20210101_04_mnop-fourth-migration",
            "sql",
            dedent("""
            -- fourth migration
            -- depends: 20210101_03_ijkl-third-migration

            -- migrate: apply
            CREATE TABLE four (id INT);
            -- migrate: rollback
            DROP TABLE four;
            """),
        )
        migration_file_factory(
            "20210102_01_abcd-fifth-migration",
            "sql",
            dedent("""
            -- fifth migration
            -- depends: 20210101_04_mnop-fourth-migration

            -- transaction: false

            -- migrate: apply
            CREATE TABLE five (id INT);
            -- migrate: rollback
            DROP TABLE five;
            """),
        )

        result = cli_runner.invoke(["squash"])
        assert result.exit_code == 0, result.output

        assert new.read_text() == dedent("""\
        -- fourth migration
        -- depends: 20210101_02_efgh-second-migration

        -- squashed: 20210101_03_ijkl-third-migration

        -- migrate: apply

        -- Squash three statements.

        CREATE TABLE three (id INT);

        -- Squash four statements.

        CREATE TABLE four (id INT);

        -- migrate: rollback

        -- Squash four statements.

        DROP TABLE four;

        -- Squash three statements.

        DROP TABLE three;
        """)

        assert sorted([path.stem for path in migrations.iterdir() if path.suffix in {".py", ".sql"}]) == [
            "20210101_01_abcd-first-migration",
            "20210101_02_efgh-second-migration",
            "20210101_04_mnop-fourth-migration",
            "20210102_01_abcd-fifth-migration",
        ]

    def test_squash_exclusions_honoured(self, migration_file_factory, cli_runner, migrations, pyproject_factory):
        pyproject_factory(
            {
                "migrations": "./migrations",
                "squash": {"exclude": ["20210101_03_ijkl-third-migration"]},
            },
        )
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- first migration
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);

            -- migrate: rollback
            DROP TABLE one;
            """),
        )
        migration_file_factory(
            "20210101_02_efgh-second-migration",
            "sql",
            dedent("""
            -- second migration
            -- depends: 20210101_01_abcd-first-migration

            -- migrate: apply
            CREATE TABLE two();

            -- migrate: rollback
            DROP TABLE two;
            """),
        )
        migration_file_factory(
            "20210101_03_ijkl-third-migration",
            "sql",
            dedent("""
            -- third migration
            -- depends: 20210101_02_efgh-second-migration

            -- migrate: apply
            CREATE TABLE three (id INT);
            -- migrate: rollback
            DROP TABLE three;
            """),
        )
        migration_file_factory(
            "20210101_04_mnop-fourth-migration",
            "sql",
            dedent("""
            -- fourth migration
            -- depends: 20210101_03_ijkl-third-migration

            -- migrate: apply
            CREATE TABLE four (id INT);
            -- migrate: rollback
            DROP TABLE four;
            """),
        )
        migration_file_factory(
            "20210102_01_abcd-fifth-migration",
            "sql",
            dedent("""
            -- fifth migration
            -- depends: 20210101_04_mnop-fourth-migration

            -- migrate: apply
            CREATE TABLE five (id INT);
            -- migrate: rollback
            DROP TABLE five;
            """),
        )

        result = cli_runner.invoke(["squash"])
        assert result.exit_code == 0, result.output

        assert sorted([path.stem for path in migrations.iterdir() if path.suffix in {".py", ".sql"}]) == [
            "20210101_02_efgh-second-migration",
            "20210101_03_ijkl-third-migration",
            "20210102_01_abcd-fifth-migration",
        ]

    def test_skip_initial_file(self, migration_file_factory, cli_runner, migrations):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- first migration
            -- depends:
            -- transaction: false

            -- migrate: apply
            CREATE TABLE one (id INT);
            -- migrate: rollback
            DROP TABLE one;
            """),
        )

        result = cli_runner.invoke(["squash"])
        assert result.exit_code == 0, result.output

        assert sorted([path.stem for path in migrations.iterdir() if path.suffix in {".py", ".sql"}]) == [
            "20210101_01_abcd-first-migration",
        ]

    def test_view_and_remove_python_file(self, migration_file_factory, cli_runner, migrations):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "py",
            dedent('''
            """
            first migration
            """
            __depends__ = []
            __transaction__ = False

            async def apply(db):
                await db.execute("CREATE TABLE two();")

            async def rollback(db):
                await db.execute("DROP TABLE two;")
            '''),
        )

        result = cli_runner.invoke(["squash", "--skip-prompt"], stdin="y\ny\n")
        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent('''\
        View unsquashable migration 20210101_01_abcd-first-migration [Y/n]: y

        """
        first migration
        """

        __depends__ = []
        __transaction__ = False

        async def apply(db):
            await db.execute("CREATE TABLE two();")

        async def rollback(db):
            await db.execute("DROP TABLE two;")

        Remove unsquashable migration 20210101_01_abcd-first-migration [y/N]: y
        '''),
        )

        assert sorted([path.stem for path in migrations.iterdir() if path.suffix in {".py", ".sql"}]) == []

    def test_keep_python_file(self, migration_file_factory, cli_runner, migrations):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "py",
            dedent('''
            """
            first migration
            """
            __depends__ = []
            __transaction__ = False

            async def apply(db):
                await db.execute("CREATE TABLE two();")

            async def rollback(db):
                await db.execute("DROP TABLE two;")
            '''),
        )

        result = cli_runner.invoke(["squash", "--skip-prompt"], stdin="n\nn\n")
        assert result.exit_code == 0, result.output

        assert sorted([path.stem for path in migrations.iterdir() if path.suffix in {".py", ".sql"}]) == [
            "20210101_01_abcd-first-migration",
        ]

    def test_single_squash_skipped(self, migration_file_factory, cli_runner, migrations):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- first migration
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);
            -- migrate: rollback
            DROP TABLE one;
            """),
        )

        result = cli_runner.invoke(["squash"])
        assert result.exit_code == 0, result.output

        assert sorted([path.stem for path in migrations.iterdir() if path.suffix in {".py", ".sql"}]) == [
            "20210101_01_abcd-first-migration",
        ]

    def test_backups_kept(self, migration_file_factory, cli_runner, migrations):
        migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);
            -- migrate: rollback
            DROP TABLE one;
            """),
        )
        migration_file_factory(
            "20210101_02_efgh-second-migration",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_abcd-first-migration

            -- migrate: apply
            CREATE TABLE two (id INT);
            -- migrate: rollback
            DROP TABLE two;
            """),
        )

        result = cli_runner.invoke(["squash", "--backup"])
        assert result.exit_code == 0, result.output

        assert sorted([path.name for path in migrations.iterdir()]) == [
            "20210101_01_abcd-first-migration.sql.bak",
            "20210101_02_efgh-second-migration.sql",
            "20210101_02_efgh-second-migration.sql.bak",
        ]

    def test_sources_tracked(self, migration_file_factory, cli_runner):
        old = migration_file_factory(
            "20210101_01_abcd-first-migration",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            CREATE TABLE one (id INT);
            -- migrate: rollback
            DROP TABLE one;
            """),
        )
        new = migration_file_factory(
            "20210101_02_efgh-second-migration",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_abcd-first-migration

            -- migrate: apply
            CREATE TABLE two (id INT);
            -- migrate: rollback
            DROP TABLE two;
            """),
        )

        result = cli_runner.invoke(["squash", "--source"])
        assert result.exit_code == 0, result.output

        assert old.exists() is False
        assert new.read_text() == dedent("""\
        -- commit
        -- depends:

        -- squashed: 20210101_01_abcd-first-migration

        -- migrate: apply

        -- Squash one statements.

        CREATE TABLE one (id INT); -- source: 20210101_01_abcd-first-migration

        -- Squash two statements.

        CREATE TABLE two (id INT); -- source: 20210101_02_efgh-second-migration

        -- migrate: rollback

        -- Squash two statements.

        DROP TABLE two; -- source: 20210101_02_efgh-second-migration

        -- Squash one statements.

        DROP TABLE one; -- source: 20210101_01_abcd-first-migration
        """)


class TestSearch:
    @pytest.fixture
    def view_history(self, migration_file_factory):
        migration_file_factory(
            "20210101_01_abcde-create-stats",
            "sql",
            dedent("""\
            -- create stats
            -- depends:

            -- migrate: apply
            CREATE MATERIALIZED VIEW stats AS
                SELECT day
                FROM project;

            CREATE INDEX ix_stats_day ON stats (day);

            -- migrate: rollback
            DROP INDEX ix_stats_day;
            DROP MATERIALIZED VIEW stats;
            """),
        )
        migration_file_factory(
            "20210102_01_abcde-stats-by-month",
            "sql",
            dedent("""\
            -- stats by month
            -- depends: 20210101_01_abcde-create-stats

            -- migrate: apply
            DROP MATERIALIZED VIEW stats;
            CREATE MATERIALIZED VIEW stats AS
                SELECT day, month
                FROM project;

            -- migrate: rollback
            DROP MATERIALIZED VIEW stats;
            CREATE MATERIALIZED VIEW stats AS
                SELECT day
                FROM project;
            """),
        )
        migration_file_factory(
            "20210103_01_abcde-refresh-stats",
            "py",
            dedent('''\
            """refresh stats"""

            __depends__ = ["20210102_01_abcde-stats-by-month"]


            async def apply(db):
                await db.execute("REFRESH MATERIALIZED VIEW stats")


            async def rollback(db):
                pass
            '''),
        )

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_matches_with_context_in_dependency_order(self, cli_runner):
        result = cli_runner.invoke(["search", "MATERIALIZED VIEW stats", "-C", "1"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            20210101_01_abcde-create-stats
            apply
             5: CREATE MATERIALIZED VIEW stats AS
             6-     SELECT day
            rollback
            12- DROP INDEX ix_stats_day;
            13: DROP MATERIALIZED VIEW stats;

            20210102_01_abcde-stats-by-month
            apply
             5: DROP MATERIALIZED VIEW stats;
             6: CREATE MATERIALIZED VIEW stats AS
             7-     SELECT day, month
            rollback
            11: DROP MATERIALIZED VIEW stats;
            12: CREATE MATERIALIZED VIEW stats AS
            13-     SELECT day

            20210103_01_abcde-refresh-stats
            6- async def apply(db):
            7:     await db.execute("REFRESH MATERIALIZED VIEW stats")
            8-
            """),
        )

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_separated_groups(self, cli_runner):
        result = cli_runner.invoke(["search", "stats", "-C", "0"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            20210101_01_abcde-create-stats
            apply
             5: CREATE MATERIALIZED VIEW stats AS
            --
             9: CREATE INDEX ix_stats_day ON stats (day);
            rollback
            12: DROP INDEX ix_stats_day;
            13: DROP MATERIALIZED VIEW stats;

            20210102_01_abcde-stats-by-month
            apply
             5: DROP MATERIALIZED VIEW stats;
             6: CREATE MATERIALIZED VIEW stats AS
            rollback
            11: DROP MATERIALIZED VIEW stats;
            12: CREATE MATERIALIZED VIEW stats AS

            20210103_01_abcde-refresh-stats
            1: \"\"\"refresh stats\"\"\"
            --
            3: __depends__ = ["20210102_01_abcde-stats-by-month"]
            --
            7:     await db.execute("REFRESH MATERIALIZED VIEW stats")
            """),
        )

    @pytest.mark.usefixtures("pyproject", "view_history")
    async def test_applied_order_and_status(self, cli_runner, db_session):
        # Applied out of dependency order, as two independent heads could be.
        await sql.migration_applied(db_session, "20210102_01_abcde-stats-by-month", "hash2", schema_name="public")
        await sql.migration_applied(db_session, "20210101_01_abcde-create-stats", "hash1", schema_name="public")

        result = cli_runner.invoke(["search", "SELECT day", "-C", "0", "--names-only"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            A 20210102_01_abcde-stats-by-month
            A 20210101_01_abcde-create-stats
            """),
        )

    @pytest.mark.usefixtures("pyproject", "view_history")
    async def test_status_in_heading(self, cli_runner, db_session):
        await sql.migration_applied(db_session, "20210101_01_abcde-create-stats", "hash1", schema_name="public")

        result = cli_runner.invoke(["search", "ix_stats_day ON", "-C", "0"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            A 20210101_01_abcde-create-stats
            apply
            9: CREATE INDEX ix_stats_day ON stats (day);
            """),
        )

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_names_only_without_status(self, cli_runner):
        result = cli_runner.invoke(["search", "REFRESH", "-l"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output("20210103_01_abcde-refresh-stats")

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_ignore_case(self, cli_runner):
        assert cli_runner.invoke(["search", "refresh materialized", "-l"]).exit_code == 1

        result = cli_runner.invoke(["search", "refresh materialized", "-l", "-i"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output("20210103_01_abcde-refresh-stats")

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_regex(self, cli_runner):
        result = cli_runner.invoke(["search", r"ix_\w+ ON", "--regex", "-C", "0"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            dedent("""\
            20210101_01_abcde-create-stats
            apply
            9: CREATE INDEX ix_stats_day ON stats (day);
            """),
        )

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_invalid_regex(self, cli_runner):
        result = cli_runner.invoke(["search", "(day", "--regex"])

        assert result.exit_code == 1
        cli_runner.assert_output("Invalid regex '(day': missing ), unterminated subpattern at position 0")

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_no_match(self, cli_runner):
        result = cli_runner.invoke(["search", "nothing"])

        assert result.exit_code == 1
        cli_runner.assert_output("No migrations match 'nothing'.")

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_negative_context_rejected(self, cli_runner):
        result = cli_runner.invoke(["search", "stats", "-C", "-1"])

        assert result.exit_code == 2  # noqa: PLR2004 argparse's usage error
        assert "invalid count: '-1', must be 0 or more" in cli_runner.err

    @pytest.mark.usefixtures("pyproject_no_database", "view_history")
    def test_colour(self, cli_runner):
        result = cli_runner.invoke(["search", "ix_stats_day ON", "-C", "0", "--color", "always"])

        assert result.exit_code == 0, result.output
        assert result.output == (
            "\033[1m20210101_01_abcde-create-stats\033[0m\n"
            "\033[36mapply\033[0m\n"
            "\033[32m9\033[0m: CREATE INDEX \033[1;31mix_stats_day ON\033[0m stats (day);\n"
        )

    @pytest.mark.parametrize(
        ("color", "tty", "no_color", "expected"),
        [
            ("always", False, True, True),
            ("never", True, False, False),
            ("auto", True, False, True),
            ("auto", True, True, False),
            ("auto", False, False, False),
        ],
    )
    def test_use_colour(self, monkeypatch, color, tty, no_color, expected):
        monkeypatch.setattr(sys.stdout, "isatty", lambda: tty)
        if no_color:
            monkeypatch.setenv("NO_COLOR", "1")
        else:
            monkeypatch.delenv("NO_COLOR", raising=False)

        assert search_command.use_colour(color) is expected


class NewViews:
    """Migrations defining views, for the `pogo new` flags that find their definitions."""

    @pytest.fixture
    def views(self, migration_file_factory):
        migration_file_factory(
            "20210101_01_abcde-create-stats",
            "sql",
            dedent("""\
            -- create stats
            -- depends:

            -- migrate: apply
            CREATE MATERIALIZED VIEW stats AS
                SELECT day, count(*) AS projects
                FROM project
                GROUP BY 1;

            CREATE UNIQUE INDEX ix_stats_day ON stats (day);
            CREATE INDEX ON stats (projects);

            CREATE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10;

            -- migrate: rollback
            DROP VIEW busy_days;
            DROP MATERIALIZED VIEW stats;
            """),
        )

    @pytest.fixture
    def make_file(self, monkeypatch, cwd):
        path = cwd / "new_file.sql"
        monkeypatch.setattr(new_command, "make_file", mock.Mock(return_value=path))
        return path


class TestNewReplace(NewViews):
    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_replace(self, cli_runner, make_file):
        result = cli_runner.invoke(
            ["new", "-m", "busier days", "--replace", "stats", "--replace", "public.busy_days", "--no-interactive"],
        )

        assert result.exit_code == 0, result.output
        assert make_file.read_text() == dedent("""\
        -- busier days
        -- depends: 20210101_01_abcde-create-stats

        -- migrate: apply
        DROP VIEW public.busy_days;
        DROP INDEX public.ix_stats_day;
        DROP MATERIALIZED VIEW public.stats;

        -- public.stats, as defined in 20210101_01_abcde-create-stats: edit to redefine it.
        CREATE MATERIALIZED VIEW stats AS
            SELECT day, count(*) AS projects
            FROM project
            GROUP BY 1;

        CREATE UNIQUE INDEX ix_stats_day ON stats (day);
        CREATE INDEX ON stats (projects);

        -- public.busy_days, as defined in 20210101_01_abcde-create-stats: edit to redefine it.
        CREATE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10;

        -- migrate: rollback
        DROP VIEW public.busy_days;
        DROP INDEX public.ix_stats_day;
        DROP MATERIALIZED VIEW public.stats;

        -- public.stats, as defined in 20210101_01_abcde-create-stats.
        CREATE MATERIALIZED VIEW stats AS
            SELECT day, count(*) AS projects
            FROM project
            GROUP BY 1;

        CREATE UNIQUE INDEX ix_stats_day ON stats (day);
        CREATE INDEX ON stats (projects);

        -- public.busy_days, as defined in 20210101_01_abcde-create-stats.
        CREATE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10;
        """)

    @pytest.mark.usefixtures("pyproject", "views")
    async def test_latest_applied_definition(self, cli_runner, make_file, migration_file_factory, db_session):
        # An unapplied redefinition is still the current one: it will have run before the new migration does.
        migration_file_factory(
            "20210102_01_abcde-redefine-busy-days",
            "sql",
            dedent("""\
            -- redefine busy days
            -- depends: 20210101_01_abcde-create-stats

            -- migrate: apply
            CREATE OR REPLACE VIEW busy_days AS SELECT day FROM stats WHERE projects > 20

            -- migrate: rollback
            CREATE OR REPLACE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10
            """),
        )
        await sql.migration_applied(db_session, "20210101_01_abcde-create-stats", "hash", schema_name="public")

        result = cli_runner.invoke(["new", "--replace", "busy_days", "--no-interactive"])

        assert result.exit_code == 0, result.output
        assert "-- public.busy_days, as defined in 20210102_01_abcde-redefine-busy-days.\n" in make_file.read_text()
        assert (
            "CREATE OR REPLACE VIEW busy_days AS SELECT day FROM stats WHERE projects > 20;\n" in make_file.read_text()
        )

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_schema_override(self, cli_runner, make_file):
        # The migrations run in the schema too, so their unqualified names resolve to it.
        result = cli_runner.invoke(["new", "--replace", "stats", "--schema", "reporting", "--no-interactive"])

        assert result.exit_code == 0, result.output
        assert "DROP INDEX reporting.ix_stats_day;\nDROP MATERIALIZED VIEW reporting.stats;\n" in make_file.read_text()

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_not_found(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--replace", "missing", "--no-interactive"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("No migration creates public.missing.")
        assert not make_file.exists()

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_not_with_py(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--replace", "stats", "--py", "--no-interactive"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("--replace generates a sql migration, it can not be used with --py.")
        assert not make_file.exists()

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_python_mentions_reported(self, cli_runner, make_file, migration_file_factory):
        migration_file_factory(
            "20210102_01_abcde-refresh-stats",
            "py",
            dedent('''\
            """refresh stats"""

            __depends__ = ["20210101_01_abcde-create-stats"]


            async def apply(db):
                await db.execute("REFRESH MATERIALIZED VIEW stats")


            async def rollback(db):
                pass
            '''),
        )

        result = cli_runner.invoke(["new", "--replace", "stats", "--no-interactive"])

        assert result.exit_code == 0, result.output
        cli_runner.assert_output(
            "Python migrations since public.stats was defined mention it, check them by hand: "
            "20210102_01_abcde-refresh-stats",
        )
        assert "-- depends: 20210102_01_abcde-refresh-stats\n" in make_file.read_text()


class TestNewDrop(NewViews):
    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_drop(self, cli_runner, make_file):
        result = cli_runner.invoke(
            ["new", "-m", "drop stats", "--drop", "stats", "--drop", "public.busy_days", "--no-interactive"],
        )

        assert result.exit_code == 0, result.output
        assert make_file.read_text() == dedent("""\
        -- drop stats
        -- depends: 20210101_01_abcde-create-stats

        -- migrate: apply
        DROP VIEW public.busy_days;
        DROP INDEX public.ix_stats_day;
        DROP MATERIALIZED VIEW public.stats;

        -- migrate: rollback
        -- public.stats, as defined in 20210101_01_abcde-create-stats.
        CREATE MATERIALIZED VIEW stats AS
            SELECT day, count(*) AS projects
            FROM project
            GROUP BY 1;

        CREATE UNIQUE INDEX ix_stats_day ON stats (day);
        CREATE INDEX ON stats (projects);

        -- public.busy_days, as defined in 20210101_01_abcde-create-stats.
        CREATE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10;
        """)

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_already_dropped(self, cli_runner, make_file, migration_file_factory):
        migration_file_factory(
            "20210102_01_abcde-drop-busy-days",
            "sql",
            dedent("""\
            -- drop busy days
            -- depends: 20210101_01_abcde-create-stats

            -- migrate: apply
            DROP VIEW busy_days;

            -- migrate: rollback
            CREATE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10;
            """),
        )

        result = cli_runner.invoke(["new", "--drop", "busy_days", "--no-interactive"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("public.busy_days was dropped in 20210102_01_abcde-drop-busy-days.")
        assert not make_file.exists()

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_not_with_py(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--drop", "stats", "--py", "--no-interactive"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("--drop generates a sql migration, it can not be used with --py.")
        assert not make_file.exists()

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_not_with_replace(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--drop", "busy_days", "--replace", "stats", "--no-interactive"])

        assert result.exit_code == 2  # noqa: PLR2004 argparse's usage error
        assert "argument --replace: not allowed with argument --drop" in cli_runner.err
        assert not make_file.exists()


class TestNewRestore(NewViews):
    @pytest.fixture
    def dropped(self, migration_file_factory):
        migration_file_factory(
            "20210102_01_abcde-drop-stats",
            "sql",
            dedent("""\
            -- drop stats
            -- depends: 20210101_01_abcde-create-stats

            -- migrate: apply
            DROP VIEW public.busy_days;
            DROP INDEX public.ix_stats_day;
            DROP MATERIALIZED VIEW public.stats;

            -- migrate: rollback
            """),
        )

    @pytest.mark.usefixtures("pyproject_no_database", "views", "dropped")
    def test_restore(self, cli_runner, make_file):
        result = cli_runner.invoke(
            ["new", "-m", "restore stats", "--restore", "stats", "--restore", "public.busy_days", "--no-interactive"],
        )

        assert result.exit_code == 0, result.output
        assert make_file.read_text() == dedent("""\
        -- restore stats
        -- depends: 20210102_01_abcde-drop-stats

        -- migrate: apply
        -- public.stats, as defined in 20210101_01_abcde-create-stats and dropped in 20210102_01_abcde-drop-stats: edit to change it.
        CREATE MATERIALIZED VIEW stats AS
            SELECT day, count(*) AS projects
            FROM project
            GROUP BY 1;

        CREATE UNIQUE INDEX ix_stats_day ON stats (day);
        CREATE INDEX ON stats (projects);

        -- public.busy_days, as defined in 20210101_01_abcde-create-stats and dropped in 20210102_01_abcde-drop-stats: edit to change it.
        CREATE VIEW busy_days AS SELECT day FROM stats WHERE projects > 10;

        -- migrate: rollback
        DROP VIEW public.busy_days;
        DROP INDEX public.ix_stats_day;
        DROP MATERIALIZED VIEW public.stats;
        """)

    @pytest.mark.usefixtures("pyproject_no_database", "views")
    def test_not_dropped(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--restore", "stats", "--no-interactive"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("public.stats was not dropped: it is defined in 20210101_01_abcde-create-stats.")
        assert not make_file.exists()

    @pytest.mark.usefixtures("pyproject_no_database", "views", "dropped")
    def test_not_with_py(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--restore", "stats", "--py", "--no-interactive"])

        assert result.exit_code == 1, result.output
        cli_runner.assert_output("--restore generates a sql migration, it can not be used with --py.")
        assert not make_file.exists()

    @pytest.mark.usefixtures("pyproject_no_database", "views", "dropped")
    def test_not_with_drop(self, cli_runner, make_file):
        result = cli_runner.invoke(["new", "--restore", "stats", "--drop", "busy_days", "--no-interactive"])

        assert result.exit_code == 2  # noqa: PLR2004 argparse's usage error
        assert "argument --drop: not allowed with argument --restore" in cli_runner.err
        assert not make_file.exists()
