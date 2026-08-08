"""equiflow CLI: extract / validate / transform / load / backfill / report.

Each subcommand is a thin wrapper over the same functions the Airflow DAG
calls -- useful for local development and debugging one stage at a time
without spinning up Airflow.
"""

from __future__ import annotations

import json
import sys

import click

from equiflow.config import EXCHANGES


@click.group()
def cli():
    """equiflow: multi-exchange equities data pipeline."""


@cli.command()
@click.option("--ds", required=True, help="Date to extract, YYYY-MM-DD")
@click.option("--exchange", required=True, type=click.Choice(EXCHANGES))
def extract(ds: str, exchange: str):
    """Slice the cached seed data for one (ds, exchange) and write the raw partition CSV."""
    from equiflow.extract import extract_exchange

    path = extract_exchange(ds, exchange)
    click.echo(f"wrote {path}")


@cli.command()
@click.option("--ds", required=True, help="Date to validate, YYYY-MM-DD")
@click.option("--exchange", required=True, type=click.Choice(EXCHANGES))
def validate(ds: str, exchange: str):
    """Run the GE suite against an already-extracted raw partition."""
    import pandas as pd

    from equiflow.config import raw_partition_path
    from equiflow.validate import validate_batch

    df = pd.read_csv(raw_partition_path(ds, exchange), dtype={"date": str})
    validate_batch(df, ds, exchange)
    click.echo(f"validation passed: ds={ds} exchange={exchange} rows={len(df)}")


@cli.command()
@click.option("--ds", required=True, help="Date to transform, YYYY-MM-DD")
def transform(ds: str):
    """Transform all three exchanges' extracted+validated batches for one date."""
    import pandas as pd

    from equiflow.config import raw_partition_path
    from equiflow.transform import transform_partitions

    dfs = {
        exchange: pd.read_csv(raw_partition_path(ds, exchange), dtype={"date": str})
        for exchange in EXCHANGES
    }
    paths = transform_partitions(dfs, ds)
    for exchange, path in paths.items():
        click.echo(f"wrote {exchange} -> {path}")


@cli.command()
@click.option("--ds", required=True, help="Date to load, YYYY-MM-DD")
def load(ds: str):
    """Upsert one date's transformed partitions into the daily_summary table."""
    from equiflow.warehouse import load_warehouse

    count = load_warehouse(ds)
    click.echo(f"loaded ds={ds} daily_summary_rows={count}")


@cli.command()
@click.option("--ds", required=True, help="Date to run end to end, YYYY-MM-DD")
def run(ds: str):
    """Run the full pipeline (extract -> validate -> transform -> load) for one date."""
    from equiflow.pipeline import run_pipeline

    summary = run_pipeline(ds)
    click.echo(json.dumps(summary, indent=2))


@cli.command()
@click.option("--start", "start_ds", required=True, help="Start date, YYYY-MM-DD")
@click.option("--end", "end_ds", required=True, help="End date, YYYY-MM-DD")
def backfill(start_ds: str, end_ds: str):
    """Run the full pipeline for every date in [start, end]."""
    from equiflow.pipeline import backfill as backfill_fn

    results = backfill_fn(start_ds, end_ds)
    click.echo(f"backfilled {len(results)} dates: {start_ds}..{end_ds}")


@cli.command()
@click.option(
    "--out", default=None, help="Output path for report.json (default results/report.json)"
)
def report(out: str | None):
    """Run scripts/make_report.py (partition-pruned vs full-scan benchmark + GE-failure breakdown)."""
    from equiflow.config import RESULTS_DIR

    sys.path.insert(0, str(RESULTS_DIR.parent / "scripts"))
    import make_report  # type: ignore

    out_path = out or str(RESULTS_DIR / "report.json")
    make_report.main(out_path)
    click.echo(f"wrote {out_path}")


if __name__ == "__main__":
    cli()
