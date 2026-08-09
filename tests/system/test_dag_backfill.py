"""System test: runs the real equiflow_daily DAG through Airflow's own
scheduling/execution logic via `airflow dags test`, not just this
project's own Python functions. Requires apache-airflow installed (the
`airflow` extra) and a real JVM for the transform task.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]

pytest.importorskip("airflow")


def _run_airflow_dags_test(ds: str, airflow_home: Path) -> subprocess.CompletedProcess:
    env = {
        **os.environ,
        "AIRFLOW_HOME": str(airflow_home),
        "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT_ROOT / "dags"),
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{airflow_home}/airflow.db",
        "EQUIFLOW_DATA_SOURCE": "fixture",
        "PYTHONPATH": str(PROJECT_ROOT / "src"),
    }
    subprocess.run(
        [sys.executable, "-m", "airflow", "db", "migrate"],
        env=env,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    return subprocess.run(
        [sys.executable, "-m", "airflow", "dags", "test", "equiflow_daily", ds],
        env=env,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
    )


@pytest.fixture()
def airflow_home(tmp_path):
    home = tmp_path / "airflow_home"
    home.mkdir()
    return home


@pytest.fixture(autouse=True)
def _cleanup_real_data_dirs():
    """This system test deliberately runs the DAG through a real `airflow
    dags test` subprocess against this project's real data/ paths (a
    subprocess can't inherit pytest's in-process monkeypatched config) --
    clean up what it writes so repeated runs start from a known state."""
    import shutil

    from equiflow.config import RAW_DIR, WAREHOUSE_DIR

    def _clean():
        for ds in ("2023-01-04", "2023-01-07"):
            shutil.rmtree(RAW_DIR / f"date={ds}", ignore_errors=True)
            shutil.rmtree(WAREHOUSE_DIR / f"date={ds}", ignore_errors=True)

    _clean()
    yield
    _clean()


def test_dag_runs_end_to_end_on_a_real_weekday(airflow_home):
    result = _run_airflow_dags_test("2023-01-04", airflow_home)  # Wednesday
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]


def test_dag_short_circuits_on_a_real_weekend(airflow_home):
    result = _run_airflow_dags_test("2023-01-07", airflow_home)  # Saturday
    # weekday_gate short-circuits: the DAG run itself succeeds (Airflow
    # treats a ShortCircuitOperator skip as a valid terminal DAG state),
    # but downstream tasks must never have executed for a weekend date --
    # and concretely, no raw partition file should exist for that date.
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-4000:]

    from equiflow.config import raw_partition_path

    for exchange in ("US", "UK", "DE"):
        assert not raw_partition_path("2023-01-07", exchange).exists()
