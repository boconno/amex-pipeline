"""Dagster assets for the whole pipeline: fetch -> load -> dbt (see definitions.py).

This package imports Dagster and parses the dbt project, so the CLI only imports it
when it needs to (`home.py` is the exception: it has no Dagster imports).
"""
