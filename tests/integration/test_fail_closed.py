"""The 5 hand-crafted malformed CSVs, each driven through the real
run_pipeline(), asserting it raises AND that no Parquet partition was
written afterward -- proving downstream genuinely never ran, not just that
an exception was raised somewhere.
"""

from __future__ import annotations

import shutil

import pytest

from equiflow.config import FIXTURE_BAD_DATA_DIR, raw_partition_path, warehouse_partition_dir
from equiflow.pipeline import run_pipeline
from equiflow.validate import EquiflowValidationError

BAD_FIXTURES = [
    "negative_price.csv",
    "null_close.csv",
    "missing_column.csv",
    "duplicate_rows.csv",
    "wrong_date.csv",
]


@pytest.mark.parametrize("fixture_name", BAD_FIXTURES)
def test_bad_data_fails_closed(isolated_data_dir, monkeypatch, fixture_name):
    ds = "2023-01-03"
    bad_path = FIXTURE_BAD_DATA_DIR / fixture_name

    # monkeypatch extract_exchange so the US partition is the malformed
    # fixture instead of a real extract -- UK/DE still extract normally
    # from the real fixture data.
    import equiflow.pipeline as pipeline_mod

    real_extract_exchange = pipeline_mod.extract_exchange

    def fake_extract_exchange(ds_arg, exchange):
        if exchange == "US":
            out_path = raw_partition_path(ds_arg, exchange)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(bad_path, out_path)
            return out_path
        return real_extract_exchange(ds_arg, exchange)

    monkeypatch.setattr(pipeline_mod, "extract_exchange", fake_extract_exchange)

    with pytest.raises(EquiflowValidationError):
        run_pipeline(ds)

    # no Parquet partition written for ANY exchange -- validate_raw fails
    # before transform_partitions runs for any of them, not just the bad one.
    for exchange in ("US", "UK", "DE"):
        assert not warehouse_partition_dir(ds, exchange).exists()
