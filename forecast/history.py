"""Public history of the Vélib' network: download, check, and turn into a typed Parquet file.

About 11 million readings from November 2020 to April 2021, one per station every 17 minutes or so.
"""

from __future__ import annotations

import hashlib
import shutil
import urllib.request
import zipfile
from pathlib import Path

import duckdb

URL = "https://github.com/lovasoa/historique-velib-opendata/releases/download/new/stations.zip"
SHA256 = "ccdb67732d0cd69f5611d9c070c03d7f5fb3b0e272fc9f31632cdaaab1e7a01c"
CSV = "historique_stations.csv"


def connect(memory: str = "2GB") -> duckdb.DuckDBPyConnection:
    connection = duckdb.connect()
    connection.execute(f"set memory_limit = '{memory}'; set preserve_insertion_order = false")
    return connection


def download(folder: Path) -> Path:
    """Fetch the archive once and check it."""
    folder.mkdir(parents=True, exist_ok=True)
    archive = folder / "stations.zip"
    if not archive.exists():
        partial = archive.with_suffix(".part")
        with urllib.request.urlopen(URL, timeout=120) as response, partial.open("wb") as out:
            shutil.copyfileobj(response, out, 1 << 20)
        partial.rename(archive)
    digest = hashlib.sha256()
    with archive.open("rb") as handle:
        while block := handle.read(1 << 20):
            digest.update(block)
    if digest.hexdigest() != SHA256:
        raise ValueError("unexpected checksum: the published history changed")
    return archive


def to_parquet(archive: Path, target: Path, memory: str = "2GB") -> int:
    csv = target.parent / CSV
    with zipfile.ZipFile(archive) as z, z.open(CSV) as source, csv.open("wb") as out:
        shutil.copyfileobj(source, out, 1 << 20)
    try:
        connection = connect(memory)
        # Two readings of a station at the same minute would break the lags: keep one
        connection.execute(f"""
            copy (
                select
                    strptime(read_at, '%Y-%m-%dT%H:%MZ') as read_at,
                    name as station,
                    any_value(cast(capacity as integer)) as capacity,
                    any_value(cast(mechanical as integer)) as mechanical,
                    any_value(cast(electrical as integer)) as electrical,
                    any_value(cast(split_part(geo, ',', 1) as double)) as lat,
                    any_value(cast(split_part(geo, ',', 2) as double)) as lon,
                    any_value(operative = 'True') as operative
                from read_csv('{csv.as_posix()}', header = false, ignore_errors = true, columns = {{
                    'read_at': 'varchar', 'capacity': 'varchar', 'mechanical': 'varchar',
                    'electrical': 'varchar', 'name': 'varchar', 'geo': 'varchar',
                    'operative': 'varchar'
                }})
                where read_at like '20%'
                group by all
            ) to '{target.as_posix()}' (format parquet, compression zstd)
        """)
    finally:
        csv.unlink(missing_ok=True)
    count = connection.execute(f"select count(*) from '{target.as_posix()}'").fetchone()
    assert count is not None
    return int(count[0])
