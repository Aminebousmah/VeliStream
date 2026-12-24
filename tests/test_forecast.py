"""The features must see the past only. Checked on a small network written by hand."""

from datetime import datetime, timedelta

import pytest

pytest.importorskip("lightgbm")

import numpy as np
import pandas as pd

from forecast import features as ft
from forecast.history import connect
from forecast.train import alerts

START = datetime(2021, 1, 4, 5, 0)  # a Monday, 6 a.m. in Paris


@pytest.fixture(scope="module")
def history(tmp_path_factory):
    rng = np.random.default_rng(3)
    rows = []
    for step in range(4 * 24 * 14):  # two weeks, a reading every 15 minutes
        for station in range(8):
            bikes = int(rng.integers(0, 6))
            rows.append(
                {
                    "read_at": START + timedelta(minutes=15 * step),
                    "station": f"S{station}",
                    "capacity": 10,
                    "mechanical": bikes,
                    "electrical": 0,
                    "lat": 48.85 + station * 0.001,
                    "lon": 2.35,
                    "operative": True,
                }
            )
    path = tmp_path_factory.mktemp("history") / "stations.parquet"
    frame = pd.DataFrame(rows)
    frame.to_parquet(path)
    return frame, path


def examples(path, train_end="2021-01-12 00:00:00"):
    connection = connect("300MB")
    ft.build(connection, path.as_posix(), train_end)
    return ft.load(connection, None, None).set_index(["station", "read_at"]).sort_index()


def test_target_and_lags_are_the_right_readings(history):
    frame, path = history
    table = examples(path)
    series = frame[frame["station"] == "S3"].set_index("read_at")["mechanical"]
    moment = pd.Timestamp(START + timedelta(days=3))
    row = table.loc[("S3", moment)]
    now = series[moment]
    assert row["bikes"] == now
    assert row["bikes_later"] == series[moment + pd.Timedelta(minutes=60)]
    assert row["change_20m"] == now - series[moment - pd.Timedelta(minutes=15)]
    assert row["change_1h"] == now - series[moment - pd.Timedelta(minutes=60)]
    assert row["empty_later"] == (row["bikes_later"] == 0)
    assert row["weekday"] == 4  # Thursday, in Paris


def test_changing_the_future_changes_no_feature(history, tmp_path):
    frame, path = history
    cut = pd.Timestamp(START + timedelta(days=9))
    altered = frame.copy()
    altered.loc[altered["read_at"] > cut, "mechanical"] = 9
    other = tmp_path / "altered.parquet"
    altered.to_parquet(other)
    before, after = examples(path), examples(other)
    past = before.index.get_level_values("read_at") <= cut
    pd.testing.assert_frame_equal(before.loc[past, ft.FEATURES], after.loc[past, ft.FEATURES])
    # and the alteration was real
    assert not before.loc[~past, ft.FEATURES].equals(after.loc[~past, ft.FEATURES])


def test_alerts_count_precision_and_recall():
    y = np.array([1, 0, 1, 0, 0, 0, 0, 0, 0, 1])
    p = np.array([0.9, 0.8, 0.7, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.2])
    assert alerts(y, p, budget=0.2) == {"precision": 0.5, "recall": 0.3333}
