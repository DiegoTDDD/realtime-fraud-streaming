"""The deploy sample: every Gold window but the partial first one, as one Parquet file."""

import pandas as pd
import pytest
from deltalake import write_deltalake

from spark import export_sample


@pytest.fixture
def paths(tmp_path, monkeypatch):
    gold = tmp_path / "gold"
    monkeypatch.setattr(export_sample, "GOLD_DIR", str(gold))
    monkeypatch.setattr(export_sample, "SAMPLE_DIR", str(tmp_path / "sample"))
    monkeypatch.setattr(export_sample, "SAMPLE_PATH", str(tmp_path / "sample" / "windows.parquet"))
    return gold, tmp_path / "sample" / "windows.parquet"


def test_the_sample_drops_the_partial_first_window(paths):
    gold, sample = paths
    windows = pd.DataFrame({
        "window_start": pd.to_datetime(
            ["2026-12-01 10:02", "2026-12-01 10:00", "2026-12-01 10:01"]
        ),
        "transactions": [30, 4, 31],
    })
    write_deltalake(str(gold), windows)
    export_sample.main()
    out = pd.read_parquet(sample)
    assert out["transactions"].tolist() == [31, 30]


def test_no_gold_table_stops_with_a_clear_message(paths):
    with pytest.raises(SystemExit, match="No Gold table found"):
        export_sample.main()
