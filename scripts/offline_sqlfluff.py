#!/usr/bin/env python3
"""Lint project SQL with the dbt templater against the dummy Snowflake mock."""

from __future__ import annotations

import sys

import fakesnow
from sqlfluff.cli.commands import cli


def main() -> None:
    with fakesnow.patch():
        sys.argv = [
            "sqlfluff",
            "lint",
            "models",
            "snapshots",
            "macros",
            "tests",
            "--dialect",
            "snowflake",
            *sys.argv[1:],
        ]
        cli()


if __name__ == "__main__":
    main()
