# Usage

## Setting up

To help with getting started, the `pogo init` command will initialise the
migrations folder, as well as setup the basic configuration for `pogo`.

Supported flags:

- `--migrations-location` defines the name of the migrations folder
  (defaults to `./migrations`)
- `-d, --database-env-key` defines the environment variable (or template to
  build from environment variables) for the database dsn. See
  [configuration](https://nrwldev.github.io/pogo-migrate/configuration/) for
  examples. For setups running migrations purely in code, this configuration
  can be omitted.
- `--schema` defines the default schema migrations will be run against.

### Migrating from yoyo

If you are coming here having previously used `yoyo`, a lot of migrations can
be directly converted to `pogo` (namely sql migrations). Python migrations will
be copied across as is, and will require manual updating to use async functions.

Supported flags:

- `-d, --database` postgres dsn to load yoyo history, and store pogo history
  tables.
- `--skip-files, --no-skip-files` skip migration files and just copy the yoyo
  history in the database. (defaults to `--no-skip-files`)
- `--dotenv, --no-dotenv` load environment from local `.env` file. (defaults to
  `--no-dotenv`)

Locally you will want to migrate files and data, but in a deployed environment
your code will likely already contain the migrated files, and as such just the
database history needs to be copied. In deployed environments `--skip-files`
would be used.

The history is read from `_yoyo_migration` in the configured schema, and copied
into pogo's history for that schema.

## New migrations

To create a new migration use `pogo new`. This will template out the migration
file and open the file in your configured text editor (`vi` by default).

Supported flags:

- `--py` generate a python migration (defaults to `.sql`)
- `--replace NAME` redefine an existing view or materialized view, see below.
- `--drop NAME` drop an existing view or materialized view, see below.
- `--restore NAME` recreate a dropped view or materialized view, see below.
- `--no-interactive` skip the editor step and just write the migration template
  to the migrations directory.

```bash
$ pogo new -m "a descriptive message"
```

### Replacing a view

Changing a view or materialized view means dropping and recreating it, with a
rollback that restores the current definition. `pogo new --replace NAME` finds
that definition for you: the latest `CREATE [MATERIALIZED] VIEW` of `NAME` in
the project's migrations, and the indexes created on it since that haven't been
dropped. The migration it writes:

- apply: drops the indexes and the view, then recreates the view from a copy of
  the current definition, for you to edit, and recreates the indexes.
- rollback: drops them in the same way, then recreates the current definition
  and its indexes unchanged.

```bash
$ pogo new -m "project stats by week" --replace public.project_stats
```

```sql
-- project stats by week
-- depends: 20240102_01_fghij-project-stats-by-month

-- migrate: apply
DROP INDEX public.ix_project_stats_day;
DROP MATERIALIZED VIEW public.project_stats;

-- public.project_stats, as defined in 20240102_01_fghij-project-stats-by-month: edit to redefine it.
CREATE MATERIALIZED VIEW public.project_stats AS
    SELECT day, month, count(*) AS projects
    FROM project
    GROUP BY 1, 2;

CREATE UNIQUE INDEX ix_project_stats_day ON public.project_stats (day, month);

-- migrate: rollback
DROP INDEX public.ix_project_stats_day;
DROP MATERIALIZED VIEW public.project_stats;

-- public.project_stats, as defined in 20240102_01_fghij-project-stats-by-month.
CREATE MATERIALIZED VIEW public.project_stats AS
    SELECT day, month, count(*) AS projects
    FROM project
    GROUP BY 1, 2;

CREATE UNIQUE INDEX ix_project_stats_day ON public.project_stats (day, month);
```

Names are matched whatever their case, quoting or qualification; unqualified
names resolve to the project's schema (or `--schema`). Repeat `--replace` to
replace several objects in one migration, dependencies first: they are dropped
in reverse order and created in the order given. If a database is configured
(or given with `-d`), migrations are read in the order they were applied, then
unapplied ones, as `pogo search` lists them.

Only sql migrations are read: python migrations that mention the view after its
definition are listed, to check by hand. `--replace` fails, naming the
migrations, when the view was dropped, was never created, or is defined in
migrations that don't depend on each other (they must, to redefine the same
object), and it can't be used with `--py`.

### Dropping a view

`pogo new --drop NAME` writes the migration dropping a view or materialized
view, using the same lookup as `--replace`:

- apply: drops the indexes and the view.
- rollback: recreates the current definition and its indexes.

```bash
$ pogo new -m "drop project stats" --drop public.project_stats
```

```sql
-- drop project stats
-- depends: 20240102_01_fghij-project-stats-by-month

-- migrate: apply
DROP INDEX public.ix_project_stats_day;
DROP MATERIALIZED VIEW public.project_stats;

-- migrate: rollback
-- public.project_stats, as defined in 20240102_01_fghij-project-stats-by-month.
CREATE MATERIALIZED VIEW public.project_stats AS
    SELECT day, month, count(*) AS projects
    FROM project
    GROUP BY 1, 2;

CREATE UNIQUE INDEX ix_project_stats_day ON public.project_stats (day, month);
```

Repeat `--drop` to drop several objects, dependencies first, as with
`--replace`; `--replace`, `--drop` and `--restore` can't be combined in one
migration. It fails in the same cases as `--replace`.

### Restoring a dropped view

`pogo new --restore NAME` brings back a view or materialized view whose latest
migration dropped it, from the definition it was dropped with: the last
`CREATE [MATERIALIZED] VIEW` of `NAME` before the drop, and the indexes on it
then (including those dropped just before it, in the same migration).

- apply: recreates the view from a copy of that definition, for you to edit,
  and its indexes.
- rollback: drops the indexes and the view again.

```bash
$ pogo new -m "restore project stats" --restore public.project_stats
```

```sql
-- restore project stats
-- depends: 20240103_01_klmno-drop-project-stats

-- migrate: apply
-- public.project_stats, as defined in 20240102_01_fghij-project-stats-by-month and dropped in 20240103_01_klmno-drop-project-stats: edit to change it.
CREATE MATERIALIZED VIEW public.project_stats AS
    SELECT day, month, count(*) AS projects
    FROM project
    GROUP BY 1, 2;

CREATE UNIQUE INDEX ix_project_stats_day ON public.project_stats (day, month);

-- migrate: rollback
DROP INDEX public.ix_project_stats_day;
DROP MATERIALIZED VIEW public.project_stats;
```

Repeat `--restore` to restore several objects, dependencies first. It fails
when the view was never created, or still exists (use `--replace` to redefine
it), and otherwise in the same cases as `--replace`.

## Applying migrations

To apply (unapplied) migrations, run `pogo apply`. Any previously run
migrations will be skipped over, and any new ones will be run in (topological,
based on dependency graph) order.

Supported flags:

- `-d, --database` optional database dsn to connect to, if not provided will
  fall back to configuration.
- `--dotenv, --no-dotenv` load environment from local `.env` file. (defaults to
  `--no-dotenv`)
- `--schema` override default schema for migrations being applied.
- `--create-schema` optional flag to create the schema before running initial migrations.

Only one `pogo apply`, `rollback`, `mark` or `unmark` runs against a database
at a time: each takes a Postgres advisory lock, and a second run waits for the
first to finish (then finds nothing left to apply). This makes an accidental
overlap harmless; migrating from one place, with other processes waiting for it
to succeed, is still the recommended set-up.

### Marking a migration as applied

In some scenarios a migration will be added to track changes to the database
that might have been made on the fly as part of a fix. To maintain history and
keep later databases in sync. In this scenario, the migration does not need to
be applied, as such `pogo mark` will step through unapplied migrations and
confirm which ones to mark as applied.

- `-d, --database` optional database dsn to connect to, if not provided will
  fall back to configuration.
- `--dotenv, --no-dotenv` load environment from local `.env` file. (defaults to
  `--no-dotenv`)
- `--interactive, --no-interactive` confirm all changes. (defaults to `--interactive)
- `--migration` mark only this migration id.
- `--schema` override default schema for migration to be marked.

## Rolling back migrations

To rollback (applied) migrations, run `pogo rollback`. By default the most
recently applied migration will be rolled back. Only the project's own
migrations are rolled back: a plugin's migrations are independent of the
project's, so roll them back separately with `--plugin NAME`.

Supported flags:

- `-c, --count` number of migrations to rollback, at least 1. (defaults to `1`)
- `--all` rollback all applied migrations (instead of `--count`).
- `--plugin NAME` roll back that installed plugin's migrations (its latest
  `--count`, or `--all` of them) instead of the project's, whatever has been
  applied since. With `--drop-schema`, drops the plugin's own schema (refused
  for a plugin without one).
- `-d, --database` optional database dsn to connect to, if not provided will
  fall back to configuration.
- `--dotenv, --no-dotenv` load environment from local `.env` file. (defaults to
  `--no-dotenv`)
- `--schema` override default schema for migrations being rolled back.
- `--drop-schema` optional flag to drop migration schema if all migrations
  rolled back.

### Marking a migration as rolled back

To flag a migration as rolled back (without actually rolling back), `pogo
unmark` will mark a migration as unapplied.

- `-d, --database` optional database dsn to connect to, if not provided will
  fall back to configuration.
- `--dotenv, --no-dotenv` load environment from local `.env` file. (defaults to
  `--no-dotenv`)
- `--interactive, --no-interactive` confirm all changes. (defaults to `--interactive)
- `--migration` unmark only this migration id.
- `--schema` override default schema for migrations being rolled back.

## Multiple schemas

If you have multiple projects with their own migrations that you wish to manage
in a single database with separate migrations per project. Configure each
project with the desired schema, and apply migrations as normal. The
configuration will ensure they are run in the correct schema.

If you have a single project with migrations that you wish to manage in
multiple schemas, use the `--schema` override flag.

For example:

```bash
$ pogo apply --schema companya
$ pogo apply --schema companyb
$ pogo rollback --all --schema companyb
```

## View migration status

`pogo history` will list available migrations. Each migration will be prefixed
with one of U (unapplied) or A (applied), as well as the migration format `sql` or `py`.

- `--unapplied, --no-applied` show only unapplied migrations. (defaults to `--no-unapplied`)
- `--simple, --no-simple` show history as raw data, instead of a pretty printed table. (defaults to `--no-simple`)
- `-d, --database` optional database dsn to connect to, if not provided will
  fall back to configuration.
- `--dotenv, --no-dotenv` load environment from local `.env` file. (defaults to
  `--no-dotenv`)
- `--schema` override default schema.

`pogo history` can be useful in docker containers to prevent start up of an
application until migrations are completed, i.e. checking that there are no
unapplied migrations.

```bash
$ pogo history --unapplied --simple | wc -l
```

## Search migrations

`pogo search` finds the migrations containing some text, in their apply and
rollback sections, and shows the matching lines like `git grep`: each
migration's id, then its matches grouped by section, with line numbers and a
little context. Useful for finding where a view, table or column was changed,
or what a definition looked like a few versions ago (in the rollback of the
migration that changed it).

```bash
$ pogo search "MATERIALIZED VIEW public.project_stats" -C 1
A 20240101_01_abcde-create-project-stats
apply
5: CREATE MATERIALIZED VIEW public.project_stats AS
6-     SELECT

A 20240102_01_fghij-project-stats-by-month
apply
 7- DROP MATERIALIZED VIEW public.project_stats;
 8-
 9: CREATE MATERIALIZED VIEW public.project_stats AS
10-     SELECT
rollback
24- DROP MATERIALIZED VIEW public.project_stats;
25-
26: CREATE MATERIALIZED VIEW public.project_stats AS
27-     SELECT
```

Matching lines are shown as `<line>: <text>`, context as `<line>- <text>`, and
`--` separates groups of lines that are not adjacent. Python migrations are
searched as plain text, and plugin migrations are not searched.

If a database is configured, migrations are listed in the order they were
applied (then any unapplied ones), with their status, U (unapplied) or A
(applied); migrations that don't depend on each other can be applied in either
order. Without a database they are listed in dependency order. The command
exits with 1 when no migration matches.

- `--regex` treat the pattern as a regular expression instead of plain text.
- `-i, --ignore-case` ignore case when matching.
- `-C, --context` lines of context around each match (default 2).
- `-l, --names-only` only list the matching migrations.
- `--color` `auto` (only on a terminal, and not when `NO_COLOR` is set), `always`
  or `never`.
- `-d, --database` optional database dsn to connect to, if not provided will
  fall back to configuration.
- `--schema` override default schema.

## Managing migrations

These commands are mostly experimental and should be used with caution.  They
have been tested on multiple projects but it is likely not all edge cases have
been found yet.  Please raise any issues you find when using them in github.

### Remove a migration from the dependency chain

Remove a specific migration from the dependency chain. This can be useful to
remove hotfixes or data migrations that are only needed in live environments,
but not in newly deployed environments.

For example a migration to clean up
legacy data is not needed in a fresh environment and can be removed once all
live databases have been updated.

The migration id can be shortened to any prefix that matches exactly one
migration, `pogo remove 20240101_02` for example. A prefix that matches more
than one migration is rejected, listing the matches.

Supported flags:

- `--migrations-location` defines the name of the migrations folder
  (defaults to configured location)
- `--backup` keep any removed files with `.bak` suffix.

### Squashing migrations

`pogo squash` will perform a best effort to iterate through all migrations, and
detect where multiple migrations can be condensed into a single migration.

Python migrations and non transaction based transactions are skipped by
default.

Statements in sql migrations are grouped by table, and applied in the order
tables where discovered.

Rollback statements follow the reverse logic, the last table discovered is
grouped first.

Supported flags:

- `--migrations-location` defines the name of the migrations folder
  (defaults to configured location)
- `--backup` keep any removed files with `.bak` suffix.
- `--source` add a comment to each extracted statement with the source
  migration id.
- `--update-prompt` prompt before inclusion of an update statement, the
  previous and following statements are included in the prompt. This is helpful
  for removing `NULL, update, NOT NULL` flows that are not required in a
  squashed migration.
- `--skip-prompt` prompt before skipping files that can not be squashed (python
  migrations, non transaction migrations). Allows for removal of unnecessary
  migrations.

### Cleaning up backups

`pogo clean` will remove `.bak` files created during `remove` and `squash`
commands.

Supported flags:

- `--migrations-location` defines the name of the migrations folder
  (defaults to configured location)

## Validate migration sql

`pogo validate` will iterate through all migrations and do a best effort
attempt to validate each sql statement to report any potential issues, like
using reserved keywords as table names without quoting etc.

Python migrations are run, against a mock connection, to find the sql they
execute. Anything else they do (network calls, writing files, reading
environment specific configuration) really happens, and `validate` prints a
warning for each python migration it runs.

Supported flags:

- `--migrations-location` defines the name of the migrations folder
  (defaults to configured location)

## Usage in python

If you want to manage your migrations in python code rather than through the
cli. The migrate module provides the interface required.

```python
from pogo_migrate import config, migrate, sql

c = config.load_config()
conn = await sql.get_connection(c.database_dsn)

await migrate.apply(db=conn, migrations_dir=c.migrations)
await migrate.rollback(db=conn, migrations_dir=c.migrations)
```

An optional `logger` parameter can be provided to override the internal logger in both `apply()` and `rollback()`.


Alternatively if you already have access to the migrations location and a
database connection (for example from an application framework), the code can
be simplified down to.

```python
from pogo_migrate import config, migrate

c = config.load_config()
conn = await asyncpg.connect(c.postgres_dsn)

await migrate.apply(db=conn, migrations_dir=c.migrations)
await migrate.rollback(db=conn, migrations_dir=c.migrations)
```

### Core

In the case you want to manage migrations outside of development and don't want
to install all the interface dependencies, `pogo-core` package provides the
underlying supporting code.

```python
from pathlib import Path

from pogo_core.util import migrate, sql

migrations_dir = Path("path/to/migrations")
conn = await sql.get_connection(database_dsn)

await migrate.apply(db=conn, migrations_dir=migrations_dir)
await migrate.rollback(db=conn, migrations_dir=migrations_dir)
```

An optional `logger` parameter can be provided to override the internal logger in both `apply()` and `rollback()`.
