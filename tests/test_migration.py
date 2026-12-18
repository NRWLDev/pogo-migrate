import inspect
import random
from pathlib import Path
from textwrap import dedent
from unittest import mock

import pytest

from pogo_migrate import exceptions, migration
from tests.util import AsyncMock


class TestReadSqlMigration:
    def test_no_apply_section(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: rollback
            """),
        )
        with pytest.raises(exceptions.BadMigrationError) as e:
            migration.read_sql_migration(mp)

        assert str(e.value) == "20210101_01_rando-commit.sql: No '-- migrate: apply' found."

    def test_no_rollback_section(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            """),
        )
        with pytest.raises(exceptions.BadMigrationError) as e:
            migration.read_sql_migration(mp)

        assert str(e.value) == "20210101_01_rando-commit.sql: No '-- migrate: rollback' found."

    def test_invalid_metadata_no_message(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- depends: migration-id

            -- migrate: apply
            """),
        )
        with pytest.raises(exceptions.BadMigrationError) as e:
            migration.read_sql_migration(mp)

        assert str(e.value) == "20210101_01_rando-commit.sql: No '-- depends:' or message found."

    def test_invalid_metadata_no_depends(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit

            -- migrate: apply
            """),
        )
        with pytest.raises(exceptions.BadMigrationError) as e:
            migration.read_sql_migration(mp)

        assert str(e.value) == "20210101_01_rando-commit.sql: No '-- depends:' or message found."

    def test_invalid_metadata_duplicate_depends(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20200101_01_rando-initial-commit
            -- depends: 20200101_02_rando-initial-commit

            -- migrate: apply
            """),
        )
        with pytest.raises(exceptions.BadMigrationError) as e:
            migration.read_sql_migration(mp)

        assert str(e.value) == "20210101_01_rando-commit.sql: Multiple '-- depends:' defined."

    def test_metadata_parsed(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends: 20200101_01_rando-initial-commit

            -- migrate: apply
            CREATE TABLE table_one();
            CREATE TABLE table_two();
            -- migrate: rollback
            """),
        )
        parsed = migration.read_sql_migration(mp)
        assert parsed.message == "migration message"
        assert parsed.depends == ["20200101_01_rando-initial-commit"]

    def test_metadata_parsed_multiple_dependencies(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends: 20200101_01_rando-initial-commit 20200101_02_rando-initial-commit

            -- migrate: apply
            CREATE TABLE table_one();
            CREATE TABLE table_two();
            -- migrate: rollback
            """),
        )
        parsed = migration.read_sql_migration(mp)
        assert parsed.message == "migration message"
        assert parsed.depends == ["20200101_01_rando-initial-commit", "20200101_02_rando-initial-commit"]

    async def test_apply_func_created(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            --
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one();
            CREATE TABLE table_two();
            CREATE TABLE public.user (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                CONSTRAINT uc_name UNIQUE (name)
            );
            -- migrate: rollback
            """),
        )
        parsed = migration.read_sql_migration(mp)

        assert parsed.apply_statements == [
            "CREATE TABLE table_one();",
            "CREATE TABLE table_two();",
            dedent("""\
            CREATE TABLE public.user (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                CONSTRAINT uc_name UNIQUE (name)
            );"""),
        ]
        db = mock.Mock(execute=AsyncMock())
        await parsed.apply(db)
        assert db.execute.call_args_list == [
            mock.call("CREATE TABLE table_one();"),
            mock.call("CREATE TABLE table_two();"),
            mock.call(
                dedent("""\
            CREATE TABLE public.user (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                CONSTRAINT uc_name UNIQUE (name)
            );"""),
            ),
        ]

    async def test_rollback_func_created(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one();
            CREATE TABLE table_two();
            DROP TABLE public.user;
            -- migrate: rollback
            DROP TABLE table_two;
            DROP TABLE table_one;
            CREATE TABLE public.user (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                CONSTRAINT uc_name UNIQUE (name)
            );
            -- final comment
            """),
        )
        parsed = migration.read_sql_migration(mp)

        assert parsed.rollback_statements == [
            "DROP TABLE table_two;",
            "DROP TABLE table_one;",
            dedent("""\
            CREATE TABLE public.user (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                CONSTRAINT uc_name UNIQUE (name)
            );"""),
            "-- final comment;",
        ]
        db = mock.Mock(execute=AsyncMock())
        await parsed.rollback(db)
        assert db.execute.call_args_list == [
            mock.call("DROP TABLE table_two;"),
            mock.call("DROP TABLE table_one;"),
            mock.call(
                dedent("""\
            CREATE TABLE public.user (
                id BIGSERIAL PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                CONSTRAINT uc_name UNIQUE (name)
            );"""),
            ),
        ]

    @pytest.mark.parametrize(
        ("flag", "expected"),
        [
            ("", True),
            ("-- transaction: false", False),
            ("-- transaction: true", True),
        ],
    )
    async def test_transaction_flag(self, migration_file_factory, flag, expected):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent(f"""
            -- migration message
            -- depends:
            {flag}

            -- migrate: apply
            CREATE TABLE table_one();

            -- migrate: rollback
            DROP TABLE table_one;

            """),
        )
        assert migration.read_sql_migration(mp).use_transaction == expected


class TestMigration:
    def test_applied(self):
        m = migration.Migration(
            "20210101_01_rando-commit",
            Path("20210101_01_rando-commit.sql"),
            {"20210101_01_rando-commit"},
        )
        assert m.applied is True

    def test_not_applied(self):
        m = migration.Migration(
            "20210101_01_rando-commit",
            Path("20210101_01_rando-commit.sql"),
            {"20200101_01_rando-initial-commit"},
        )
        assert m.applied is False

    def test_depends(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp2 = migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )

        m = migration.Migration(mp.stem, mp, None)
        m2 = migration.Migration(mp2.stem, mp2, None)

        m.load()
        m2.load()

        assert m.depends_ids == set()
        assert m2.depends_ids == {m.id}

    def test_depends_with_multiple_dependencies(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp2 = migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp3 = migration_file_factory(
            "20210101_03_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit 20210101_02_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )

        m = migration.Migration(mp.stem, mp, None)
        m2 = migration.Migration(mp2.stem, mp2, None)
        m3 = migration.Migration(mp3.stem, mp3, None)

        m.load()
        m2.load()
        m3.load()

        assert m.depends_ids == set()
        assert m2.depends_ids == set()
        assert m3.depends_ids == {m.id, m2.id}

    def test_depends_ids(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp2 = migration_file_factory(
            "20210101_02_rando-commit",
            "sql",
            dedent("""
            -- commit
            -- depends: 20210101_01_rando-commit

            -- migrate: apply
            -- migrate: rollback
            """),
        )

        m = migration.Migration(mp.stem, mp, None)
        m2 = migration.Migration(mp2.stem, mp2, None)

        m.load()
        m2.load()

        assert m.depends_ids == set()
        assert m2.depends_ids == {m.id}

    @pytest.mark.parametrize(
        ("extension", "expected"),
        [
            ("py", False),
            ("sql", True),
        ],
    )
    def test_is_sql(self, extension, expected):
        m = migration.Migration("id", Path(f"20210101_01_rando-commit.{extension}"), set())
        assert m.is_sql == expected

    async def test_apply(self, db_session):
        m = migration.Migration("id", Path("20210101_01_rando-commit.sql"), set())
        m._apply = AsyncMock()

        await m.apply(db_session)
        assert m._apply.call_args == mock.call(db_session)

    async def test_apply_not_set(self, db_session):
        m = migration.Migration("id", Path("20210101_01_rando-commit.sql"), set())
        m._apply = None

        await m.apply(db_session)

    async def test_rollback(self, db_session):
        m = migration.Migration("id", Path("20210101_01_rando-commit.sql"), set())
        m._rollback = AsyncMock()

        await m.rollback(db_session)
        assert m._rollback.call_args == mock.call(db_session)

    async def test_rollback_not_set(self, db_session):
        m = migration.Migration("id", Path("20210101_01_rando-commit.sql"), set())
        m._rollback = None

        await m.rollback(db_session)

    def test_load_sql(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends:

            -- migrate: apply
            CREATE TABLE table_one();
            CREATE TABLE table_two();
            -- migrate: rollback
            DROP TABLE table_two;
            DROP TABLE table_one;
            """),
        )
        m = migration.Migration(mp.stem, mp, set())
        m.load()
        assert m.message == "migration message"
        assert inspect.iscoroutinefunction(m._apply)
        assert inspect.iscoroutinefunction(m._rollback)

    def test_load_python(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "py",
            dedent('''
            """
            migration message
            """
            __depends__ = []
            __transaction__ = False

            async def apply(db):
                await db.execute("CREATE TABLE table_one();")
                await db.execute("CREATE TABLE table_two();")

            async def rollback(db):
                await db.execute("DROP TABLE table_two;")
                await db.execute("DROP TABLE table_one;")
            '''),
        )
        m = migration.Migration(mp.stem, mp, set())
        m.load()
        assert m.use_transaction is False
        assert m.message == "migration message"
        assert inspect.getsource(m._apply) == dedent("""\
        async def apply(db):
            await db.execute("CREATE TABLE table_one();")
            await db.execute("CREATE TABLE table_two();")\n""")
        assert inspect.getsource(m._rollback) == dedent("""\
        async def rollback(db):
            await db.execute("DROP TABLE table_two;")
            await db.execute("DROP TABLE table_one;")\n""")

    def test_load_invalid_python(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "py",
            dedent('''
            """
            migration message
            """
            __depends__ = []

            apply(db):
                await db.execute("CREATE TABLE table_one();")
                await db.execute("CREATE TABLE table_two();")

            def class rollback(db):
                await db.execute("DROP TABLE table_two;")
                await db.execute("DROP TABLE table_one;")
            '''),
        )
        m = migration.Migration(mp.stem, mp, set())
        with pytest.raises(exceptions.BadMigrationError) as e:
            m.load()

        assert str(e.value) == "Could not import migration from '20210101_01_rando-migration-message.py'"

    def test_load_unsupported(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "csv",
            "a,b,c\n1,2,3",
        )
        m = migration.Migration(mp.stem, mp, set())
        with pytest.raises(exceptions.BadMigrationError) as e:
            m.load()

        assert (
            str(e.value)
            == "Could not import migration from '20210101_01_rando-migration-message.csv': ModuleSpec not found"
        )

    def test_load_records_unresolved_dependency(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends: 20200101_01_rando-unknown-migration

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        m = migration.Migration(mp.stem, mp, set()).load()

        assert m.depends_ids == {"20200101_01_rando-unknown-migration"}


class TestTopologicalSort:
    def test_migrations_sorted(self, migration_file_factory):
        mp = migration_file_factory(
            "20210101_01_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp2 = migration_file_factory(
            "20210101_02_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends: 20210101_01_rando-migration-message

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp3 = migration_file_factory(
            "20210101_03_rando-migration-message",
            "sql",
            dedent("""
            -- migration message
            -- depends: 20210101_02_rando-migration-message

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        m = migration.Migration(mp.stem, mp, None)
        m2 = migration.Migration(mp2.stem, mp2, None)
        m3 = migration.Migration(mp3.stem, mp3, None)

        migrations = [m3.load(), m2.load(), m.load()]
        random.shuffle(migrations)
        assert migration.topological_sort(migrations) == [m, m2, m3]

    def test_cyclic_error(self, migration_file_factory):
        mp = migration_file_factory(
            "mig1",
            "sql",
            dedent("""
            -- migration message
            -- depends: mig3

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp2 = migration_file_factory(
            "mig2",
            "sql",
            dedent("""
            -- migration message
            -- depends: mig1

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp3 = migration_file_factory(
            "mig3",
            "sql",
            dedent("""
            -- migration message
            -- depends: mig2

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        m = migration.Migration(mp.stem, mp, None)
        m2 = migration.Migration(mp2.stem, mp2, None)
        m3 = migration.Migration(mp3.stem, mp3, None)

        migrations = [m3.load(), m2.load(), m.load()]
        with pytest.raises(exceptions.BadMigrationError) as e:
            migration.topological_sort(migrations)

        assert str(e.value) == "Circular dependencies among these migrations mig3, mig2, mig1"

    def test_fork(self, migration_file_factory):
        mp = migration_file_factory(
            "mig1",
            "sql",
            dedent("""
            -- migration message
            -- depends:

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp2 = migration_file_factory(
            "mig2",
            "sql",
            dedent("""
            -- migration message
            -- depends: mig1

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp3 = migration_file_factory(
            "mig3",
            "sql",
            dedent("""
            -- migration message
            -- depends: mig1

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        mp4 = migration_file_factory(
            "mig4",
            "sql",
            dedent("""
            -- migration message
            -- depends: mig3

            -- migrate: apply
            -- migrate: rollback
            """),
        )
        m = migration.Migration(mp.stem, mp, None)
        m2 = migration.Migration(mp2.stem, mp2, None)
        m3 = migration.Migration(mp3.stem, mp3, None)
        m4 = migration.Migration(mp4.stem, mp4, None)

        migrations = [m4.load(), m3.load(), m2.load(), m.load()]
        random.shuffle(migrations)
        # 2 and 3 can come after 1, but 4 always follows 3
        accepted_orderings = [
            [m, m2, m3, m4],
            [m, m3, m4, m2],
            [m, m3, m2, m4],
        ]
        assert migration.topological_sort(migrations) in accepted_orderings
