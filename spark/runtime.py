"""Application-owned Spark session shared by load, query and test entry points."""
from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

from pyspark.sql import SparkSession


@contextmanager
def open_session(
    master: str | None = None, app_name: str = "movie-warehouse"
) -> Iterator[SparkSession]:
    """Open a session at application entry; pass it to all work in that run."""
    builder = SparkSession.builder.appName(app_name)
    if master is not None:
        builder = builder.master(master)
    session = builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    try:
        yield session
    finally:
        session.stop()
