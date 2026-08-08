"""equiflow_daily: the production DAG.

    weekday_gate (ShortCircuitOperator)
        -> extract_us, extract_uk, extract_de   (parallel, retries=2)
            -> validate_raw                     (GE, retries=0)
                -> transform_partition           (PySpark local mode)
                    -> load_warehouse            (DuckDB delete-then-insert)

`weekday_gate` short-circuits Saturday/Sunday only. It deliberately does NOT
filter exchange-specific public holidays (US Thanksgiving, UK Bank
Holidays, German holidays, etc.) -- that's `validate_raw`'s job, via its
`expect_table_row_count_to_be_between(min_value=1)` expectation, which
correctly fails on a real holiday (Stooq returns zero rows) rather than
silently skipping it. See the README for the measured GE-failure/holiday
breakdown this produces.

`catchup=True` + `start_date=2023-01-01` means this DAG is designed to be
backfilled over its full history, not just run forward from "now" --
matching the idempotent-rerun and backfill-no-duplication guarantees tested
in tests/integration/.
"""

from __future__ import annotations

import datetime as dt
import logging

from airflow.decorators import dag, task
from airflow.operators.python import ShortCircuitOperator

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "equiflow",
    "depends_on_past": False,
}


def _is_weekday(ds: str) -> bool:
    date = dt.datetime.strptime(ds, "%Y-%m-%d").date()
    return date.weekday() < 5  # Mon=0 .. Sun=6; short-circuit Sat(5)/Sun(6)


@dag(
    dag_id="equiflow_daily",
    schedule="@daily",
    start_date=dt.datetime(2023, 1, 1),
    catchup=True,
    default_args=DEFAULT_ARGS,
    tags=["equiflow"],
)
def equiflow_daily():
    weekday_gate = ShortCircuitOperator(
        task_id="weekday_gate",
        python_callable=_is_weekday,
        op_kwargs={"ds": "{{ ds }}"},
    )

    @task(retries=2, retry_delay=dt.timedelta(minutes=2))
    def extract_us(ds: str = None) -> str:
        from equiflow.extract import extract_exchange

        return str(extract_exchange(ds, "US"))

    @task(retries=2, retry_delay=dt.timedelta(minutes=2))
    def extract_uk(ds: str = None) -> str:
        from equiflow.extract import extract_exchange

        return str(extract_exchange(ds, "UK"))

    @task(retries=2, retry_delay=dt.timedelta(minutes=2))
    def extract_de(ds: str = None) -> str:
        from equiflow.extract import extract_exchange

        return str(extract_exchange(ds, "DE"))

    @task(retries=0)
    def validate_raw(us_path: str, uk_path: str, de_path: str, ds: str = None) -> dict:
        """One task, three GE validations (one per exchange). Any single
        exchange's failure fails this task -- and because this task sits
        between extract and transform in the graph, transform never runs
        for ANY exchange that day if even one exchange fails. No retry:
        a real data-quality failure is not transient."""
        import pandas as pd

        from equiflow.config import EXCHANGES
        from equiflow.validate import validate_batch

        paths = {"US": us_path, "UK": uk_path, "DE": de_path}
        payload = {}
        for exchange in EXCHANGES:
            df = pd.read_csv(paths[exchange], dtype={"date": str})
            validate_batch(df, ds, exchange)  # raises EquiflowValidationError on failure
            payload[exchange] = paths[exchange]
        return payload

    @task()
    def transform_partition(validated_paths: dict, ds: str = None) -> dict:
        """One ephemeral Spark JVM for this whole task run -- all three
        exchanges' partitions are written inside it, then it's torn down."""
        import pandas as pd

        from equiflow.transform import transform_partitions

        dfs = {
            exchange: pd.read_csv(path, dtype={"date": str})
            for exchange, path in validated_paths.items()
        }
        written = transform_partitions(dfs, ds)
        return {k: str(v) for k, v in written.items()}

    @task()
    def load_warehouse_task(written_paths: dict, ds: str = None) -> int:
        from equiflow.warehouse import load_warehouse

        return load_warehouse(ds)

    us = extract_us()
    uk = extract_uk()
    de = extract_de()

    validated = validate_raw(us, uk, de)
    written = transform_partition(validated)
    loaded = load_warehouse_task(written)

    weekday_gate >> [us, uk, de]
    loaded  # noqa: B018 -- keep final task referenced for readability


equiflow_daily()
