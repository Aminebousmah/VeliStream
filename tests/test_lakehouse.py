"""Spark job, run on real files and a real checkpoint. Kafka is replaced by a folder of messages."""

import json

import pytest

pytest.importorskip("delta")

from lakehouse import stream
from producer.models import StationStatus

BASE = 1_779_999_300  # the start of a quarter of an hour


def status(station: int, reported: int, bikes: int, fetched: int, ebikes: int = 1) -> str:
    return json.dumps(
        {
            "station_id": station,
            "station_code": str(station),
            "num_bikes_available": bikes,
            "num_mechanical": bikes - ebikes,
            "num_ebike": ebikes,
            "num_docks_available": 20 - bikes,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
            "last_reported": BASE + reported,
            "fetched_at": BASE + fetched,
        }
    )


@pytest.fixture(scope="module")
def spark():
    session = stream.get_spark()
    yield session
    session.stop()


def drop_file(folder, name: str, values: list[str], offset: int) -> None:
    rows = [
        {
            "topic": stream.TOPIC,
            "partition": 0,
            "offset": offset + i,
            "timestamp": "2026-11-01T00:00:00Z",
            "value": value,
        }
        for i, value in enumerate(values)
    ]
    (folder / name).write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")


def source(spark, folder):
    schema = "topic string, partition int, offset long, timestamp timestamp, value string"
    return spark.readStream.schema(schema).json(folder.as_posix())


def test_schema_is_the_contract_of_the_producer():
    assert set(stream.STATUS.fieldNames()) == set(StationStatus.model_fields)


def test_repetitions_are_kept_once_and_a_restart_loses_nothing(spark, tmp_path):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    layout = stream.Layout((tmp_path / "lake").as_posix())
    first = [
        status(1, 0, 5, 60),
        status(1, 0, 5, 120),  # same status, seen again a minute later
        status(2, 0, 3, 60),
        "not json",
        status(3, 0, 4, 60).replace('"num_ebike": 1', '"num_ebike": 0'),  # does not add up
    ]
    drop_file(inbox, "a.json", first, 0)
    stream.run(spark, source(spark, inbox), layout, once=True)
    assert stream.build_gold(spark, layout) == {"bronze": 5, "silver": 2, "gold": 2}

    # The job stopped. New messages arrived, among them one already known.
    drop_file(inbox, "b.json", [status(1, 0, 5, 180), status(1, 600, 9, 660)], 5)
    stream.run(spark, source(spark, inbox), layout, once=True)
    assert stream.build_gold(spark, layout) == {"bronze": 7, "silver": 3, "gold": 2}

    # Nothing new: nothing changes
    stream.run(spark, source(spark, inbox), layout, once=True)
    assert stream.build_gold(spark, layout) == {"bronze": 7, "silver": 3, "gold": 2}

    gold = spark.read.format("delta").load(layout.table("gold_occupancy"))
    station = gold.where("station_id = 1").first()
    assert station.bikes == pytest.approx(7)
    assert station.fill_rate == pytest.approx(0.35)
    assert station.lowest == 5
