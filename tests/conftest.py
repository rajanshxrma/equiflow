"""Shared test fixtures.

Every test that touches raw/warehouse/duckdb paths gets them redirected
into a per-test tmp_path via `isolated_data_dir` -- tests never read or
write the real repo's data/ or results/ directories. Fixture inputs
(tests/fixtures/stooq_sample, tests/fixtures/bad_data) are real committed
files and stay pointed at the real repo path; they're read-only inputs, not
state a test could corrupt.
"""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _fixture_data_source(monkeypatch):
    """Default every test to fixture-mode Stooq data (never live network)."""
    monkeypatch.setenv("EQUIFLOW_DATA_SOURCE", "fixture")


@pytest.fixture()
def isolated_data_dir(tmp_path, monkeypatch):
    """Redirect all of config's raw/warehouse/duckdb/results paths into a
    fresh tmp_path, so tests never touch the real repo's data/ or results/.
    """
    from equiflow import config

    raw_dir = tmp_path / "raw"
    warehouse_dir = tmp_path / "warehouse"
    duckdb_path = tmp_path / "equiflow.duckdb"
    results_dir = tmp_path / "results"

    monkeypatch.setattr(config, "RAW_DIR", raw_dir)
    monkeypatch.setattr(config, "WAREHOUSE_DIR", warehouse_dir)
    monkeypatch.setattr(config, "DUCKDB_PATH", duckdb_path)
    monkeypatch.setattr(config, "RESULTS_DIR", results_dir)

    raw_dir.mkdir(parents=True, exist_ok=True)
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    results_dir.mkdir(parents=True, exist_ok=True)

    return {
        "raw_dir": raw_dir,
        "warehouse_dir": warehouse_dir,
        "duckdb_path": duckdb_path,
        "results_dir": results_dir,
    }


@pytest.fixture()
def sample_fixture_date() -> str:
    """A date known to exist in tests/fixtures/stooq_sample/ for every ticker."""
    return "2023-01-04"
