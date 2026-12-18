#!/usr/bin/env python3
"""Run dbt against an in-process Snowflake mock.

GitHub Actions and local CI use dummy Snowflake credentials. `dbt parse` does
not open a warehouse connection, but `dbt compile` does: incremental models
ask the adapter whether the target relation exists. fakesnow patches the
Snowflake connector so compile can finish with no real account.
"""

from __future__ import annotations

import sys

import fakesnow
from dbt.cli.main import cli


def main() -> None:
    with fakesnow.patch():
        sys.argv = ["dbt", *sys.argv[1:]]
        cli()


if __name__ == "__main__":
    main()
