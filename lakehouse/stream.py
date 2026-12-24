"""Kafka to Delta Lake with Spark Structured Streaming.

ClickHouse serves the dashboards. This job keeps the long history in open files, and reads the same
topic with its own consumer offsets: one can stop without the other noticing.

    bronze  every message, as received, with its Kafka coordinates
    silver  one row per (station_id, last_reported), whatever the number of repetitions
    gold    occupancy of each station by quarter of an hour
"""

from __future__ import annotations

import argparse
import json
import os
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

SPARK_KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12"
TOPIC = "velib.station_status"

# Same contract as producer/models.py. A test compares both.
STATUS = T.StructType(
    [
        T.StructField("station_id", T.LongType()),
        T.StructField("station_code", T.StringType()),
        T.StructField("num_bikes_available", T.IntegerType()),
        T.StructField("num_mechanical", T.IntegerType()),
        T.StructField("num_ebike", T.IntegerType()),
        T.StructField("num_docks_available", T.IntegerType()),
        T.StructField("is_installed", T.BooleanType()),
        T.StructField("is_renting", T.BooleanType()),
        T.StructField("is_returning", T.BooleanType()),
        T.StructField("last_reported", T.LongType()),
        T.StructField("fetched_at", T.LongType()),
    ]
)


@dataclass(frozen=True)
class Layout:
    root: str

    def table(self, name: str) -> str:
        return f"{self.root.rstrip('/')}/{name}"

    def checkpoint(self, name: str) -> str:
        return f"{self.root.rstrip('/')}/_checkpoints/{name}"


def get_spark() -> SparkSession:
    import pyspark
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName("velistream")
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "1g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    packages = [f"{SPARK_KAFKA}:{pyspark.__version__}"]
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()


def read_kafka(spark: SparkSession, servers: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        # A gap in the offsets means lost messages: stop rather than carry on in silence
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", 200_000)
        .load()
        .select("topic", "partition", "offset", "timestamp", F.col("value").cast("string"))
    )


def parse(messages: DataFrame) -> DataFrame:
    """Valid statuses only. What does not parse stays in bronze, where it can be looked at."""
    status = messages.select("offset", F.from_json("value", STATUS).alias("s")).select("s.*")
    return (
        status.where("station_id is not null and last_reported > 0")
        .where("num_mechanical + num_ebike = num_bikes_available")
        .withColumn("last_reported", F.timestamp_seconds("last_reported"))
        .withColumn("fetched_at", F.timestamp_seconds("fetched_at"))
        .withColumn("day", F.to_date("last_reported"))
    )


def upsert_statuses(batch: DataFrame, layout: Layout) -> None:
    """Merge on the logical key. A batch replayed after a crash therefore changes nothing."""
    from delta.tables import DeltaTable

    spark, target = batch.sparkSession, layout.table("silver_station_status")
    fresh = parse(batch).dropDuplicates(["station_id", "last_reported"])
    if not DeltaTable.isDeltaTable(spark, target):
        fresh.write.format("delta").partitionBy("day").save(target)
        return
    (
        DeltaTable.forPath(spark, target)
        .alias("t")
        # the day is in the condition so that only the partitions concerned are read
        .merge(
            fresh.alias("s"),
            "t.day = s.day and t.station_id = s.station_id and t.last_reported = s.last_reported",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def occupancy(statuses: DataFrame) -> DataFrame:
    total = F.col("num_bikes_available") + F.col("num_docks_available")
    return (
        statuses.where("is_renting")
        .groupBy("station_id", F.window("last_reported", "15 minutes").start.alias("slot"))
        .agg(
            F.avg("num_bikes_available").alias("bikes"),
            F.avg("num_ebike").alias("ebikes"),
            F.avg(F.when(total > 0, F.col("num_bikes_available") / total)).alias("fill_rate"),
            F.min("num_bikes_available").alias("lowest"),
        )
    )


def run(spark: SparkSession, source: DataFrame, layout: Layout, once: bool) -> None:
    trigger = {"availableNow": True} if once else {"processingTime": "30 seconds"}
    bronze = (
        source.writeStream.format("delta")
        .option("checkpointLocation", layout.checkpoint("bronze"))
        .trigger(**trigger)
        .start(layout.table("bronze_messages"))
    )
    silver = (
        source.writeStream.foreachBatch(lambda batch, _: upsert_statuses(batch, layout))
        .option("checkpointLocation", layout.checkpoint("silver"))
        .trigger(**trigger)
        .start()
    )
    if once:
        bronze.awaitTermination()
        silver.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()


def build_gold(spark: SparkSession, layout: Layout) -> dict[str, int]:
    silver = spark.read.format("delta").load(layout.table("silver_station_status"))
    target = layout.table("gold_occupancy")
    occupancy(silver).write.format("delta").mode("overwrite").save(target)
    return {
        "bronze": spark.read.format("delta").load(layout.table("bronze_messages")).count(),
        "silver": silver.count(),
        "gold": spark.read.format("delta").load(target).count(),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    )
    parser.add_argument("--root", default="data/lakehouse")
    parser.add_argument("--once", action="store_true", help="Process what is waiting, then stop.")
    args = parser.parse_args()
    spark, layout = get_spark(), Layout(args.root)
    run(spark, read_kafka(spark, args.servers), layout, args.once)
    if args.once:
        print(json.dumps(build_gold(spark, layout)))


if __name__ == "__main__":
    main()
