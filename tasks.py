"""Collection of useful commands for code management.

To view a list of available commands:

$ invoke --list
"""

import invoke  # ty: ignore[import-not-found]


@invoke.task
def install(context):
    """Install production requirements."""
    context.run("uv sync --no-dev")


@invoke.task
def install_dev(context):
    """Install development requirements."""
    context.run("uv sync")
    context.run("uv run prek install")


@invoke.task
def check_style(context):
    """Run style checks."""
    context.run("ruff check .")


@invoke.task
def tests(context):
    """Run pytest unit tests."""
    context.run("pytest -x -s")


@invoke.task
def tests_coverage(context):
    """Run pytest unit tests with coverage."""
    context.run("pytest --cov -x --cov-report=xml")


@invoke.task
def infra_test_start(context):
    """Run local unittest infrastructure."""
    context.run(
        "docker compose -f unittest-compose.yml up -d",
    )


@invoke.task
def infra_test_stop(context):
    """Stop local unittest infrastructure."""
    context.run(
        "docker compose -f unittest-compose.yml down",
    )


@invoke.task
def bump(context):
    context.run("git-cliff --config pyproject.toml --unreleased")
    context.run("git-cliff --config pyproject.toml --unreleased --bump --prepend CHANGELOG.md")
    result = context.run("git-cliff --bumped-version")
    x = result.stdout.splitlines()[0].lstrip("v")
    context.run(f"bumpversion {x}")
