"""Kafka to Delta on a real Redpanda. Start an empty broker with its topics, then run this file.

Three runs of the job, as after two restarts: new messages, then nothing new.
"""

import json
import sys
import tempfile
from pathlib import Path

from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lakehouse import stream  # noqa: E402

SERVERS = "localhost:19092"
BASE = 1_780_000_000


def publish(reported: int, repeats: int) -> None:
    producer = Producer({"bootstrap.servers": SERVERS, "acks": "all"})
    for repeat in range(repeats):
        for station in range(500):
            status = {
                "station_id": station,
                "station_code": str(station),
                "num_bikes_available": station % 20,
                "num_mechanical": station % 20,
                "num_ebike": 0,
                "num_docks_available": 20 - station % 20,
                "is_installed": True,
                "is_renting": True,
                "is_returning": True,
                "last_reported": BASE + reported,
                "fetched_at": BASE + reported + 60 * repeat,
            }
            producer.produce(stream.TOPIC, key=str(station), value=json.dumps(status))
    assert producer.flush(30) == 0, "messages not delivered"


def main() -> None:
    spark = stream.get_spark()
    # Meant for an empty topic: the counts below are exact
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
        layout = stream.Layout(Path(folder).as_posix())

        def step() -> dict[str, int]:
            stream.run(spark, stream.read_kafka(spark, SERVERS), layout, once=True)
            return stream.build_gold(spark, layout)

        publish(0, repeats=4)
        first = step()
        publish(3600, repeats=2)
        second = step()
        third = step()
        spark.stop()
    print(first, second, third)
    assert first == {"bronze": 2000, "silver": 500, "gold": 500}
    assert second == {"bronze": 3000, "silver": 1000, "gold": 1000}
    assert third == second


if __name__ == "__main__":
    main()
