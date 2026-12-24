"""Training table, built in SQL: one row per station and reading, with what happened an hour later.

Every feature reads the past only. The one exception on purpose is the target. The usual profile of
a station is computed on the training period alone, otherwise it would carry the answer.
"""

from __future__ import annotations

import duckdb
import pandas as pd

HORIZON = 60  # minutes
TOLERANCE = 12  # readings are irregular: accept one at 60 minutes, give or take
FEATURES = [
    "bikes", "electrical", "capacity", "fill_rate", "change_20m", "change_1h", "empty_share_3h",
    "neighbour_fill", "usual_fill_now", "usual_fill_later", "usual_empty_later", "hour_sin",
    "hour_cos", "weekday", "is_weekend", "lat", "lon",
]  # fmt: skip


def build(
    connection: duckdb.DuckDBPyConnection, history: str, train_end: str, sample: float = 1.0
) -> None:
    """Create the `examples` table. `sample` keeps a share of the readings, not of the stations."""
    connection.execute(f"""
        create or replace table readings as
        select
            read_at, station, capacity, lat, lon, electrical,
            mechanical + electrical as bikes,
            least((mechanical + electrical) / capacity, 1.0) as fill_rate,
            -- Paris time: demand follows people, not UTC
            timezone('Europe/Paris', timezone('UTC', read_at)) as local_at
        from read_parquet('{history}')
        where operative and capacity > 0
        order by station, read_at;

        create or replace table usual as
        select
            station,
            isodow(local_at) >= 6 as weekend,
            cast(hour(local_at) * 2 + floor(minute(local_at) / 30) as integer) as half_hour,
            avg(fill_rate) as fill,
            avg(cast(bikes = 0 as integer)) as empty
        from readings
        where read_at <= timestamp '{train_end}'
        group by all;
    """)
    # Nearest stations: when they are empty too, people walk here
    connection.execute("""
        create or replace table neighbours as
        with places as (
            select station, any_value(lat) as lat, any_value(lon) as lon from readings group by 1
        )
        select a.station, b.station as near
        from places as a
        inner join places as b
            on a.station <> b.station and abs(a.lat - b.lat) < 0.02 and abs(a.lon - b.lon) < 0.03
        qualify row_number() over (
            partition by a.station
            order by power((a.lat - b.lat) * 111.2, 2) + power((a.lon - b.lon) * 73.2, 2), b.station
        ) <= 5;
    """)
    connection.execute(f"""
        create or replace table sampled as
        select * from readings where hash(read_at) % 10000 < {int(sample * 10000)};

        create or replace table nearby as
        select s.read_at, s.station, avg(r.fill_rate) as neighbour_fill
        from sampled as s
        inner join neighbours as n on s.station = n.station
        inner join readings as r on n.near = r.station and s.read_at = r.read_at
        group by all;

        create or replace table examples as
        with lagged as (
            select
                *,
                last_value(bikes) over (w range between interval 4 hour preceding
                    and interval 15 minute preceding) as bikes_20m,
                last_value(bikes) over (w range between interval 4 hour preceding
                    and interval 52 minute preceding) as bikes_1h,
                avg(cast(bikes = 0 as integer)) over (w range between interval 3 hour preceding
                    and current row) as empty_share_3h,
                first_value(bikes) over (w range
                    between interval {HORIZON - TOLERANCE} minute following
                    and interval {HORIZON + TOLERANCE} minute following) as bikes_later
            from readings
            window w as (partition by station order by read_at)
        )
        select
            l.read_at, l.station, l.bikes, l.electrical, l.capacity, l.fill_rate,
            l.bikes - l.bikes_20m as change_20m,
            l.bikes - l.bikes_1h as change_1h,
            l.empty_share_3h,
            n.neighbour_fill,
            now_.fill as usual_fill_now,
            later.fill as usual_fill_later,
            later.empty as usual_empty_later,
            sin(2 * pi() * (hour(l.local_at) + minute(l.local_at) / 60) / 24) as hour_sin,
            cos(2 * pi() * (hour(l.local_at) + minute(l.local_at) / 60) / 24) as hour_cos,
            isodow(l.local_at) as weekday,
            cast(isodow(l.local_at) >= 6 as integer) as is_weekend,
            l.lat, l.lon,
            l.bikes_later,
            cast(l.bikes_later = 0 as integer) as empty_later
        from lagged as l
        left join nearby as n on l.station = n.station and l.read_at = n.read_at
        left join usual as now_
            on l.station = now_.station
            and now_.weekend = (isodow(l.local_at) >= 6)
            and now_.half_hour = hour(l.local_at) * 2 + floor(minute(l.local_at) / 30)
        left join usual as later
            on l.station = later.station
            and later.weekend = (isodow(l.local_at + interval {HORIZON} minute) >= 6)
            and later.half_hour = hour(l.local_at + interval {HORIZON} minute) * 2
                + floor(minute(l.local_at + interval {HORIZON} minute) / 30)
        where l.bikes_later is not null
            and hash(l.read_at) % 10000 < {int(sample * 10000)};
    """)


def load(connection: duckdb.DuckDBPyConnection, start: str | None, end: str | None) -> pd.DataFrame:
    """Rows with start < read_at <= end, in time order, in single precision to spare memory."""
    numeric = ", ".join(f"cast({c} as float) as {c}" for c in FEATURES)
    low = f"read_at > timestamp '{start}'" if start else "true"
    high = f"read_at <= timestamp '{end}'" if end else "true"
    return connection.execute(
        f"select read_at, station, {numeric}, bikes_later, empty_later from examples "
        f"where {low} and {high} order by read_at, station"
    ).df()
