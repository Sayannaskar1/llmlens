"""Shared fixtures. One Spark session serves every Spark test (starting Spark takes about 15 seconds)."""

import pytest


@pytest.fixture(scope="session")
def spark():
    from llmlens.spark.session import SparkUnavailable, get_spark, stop_spark

    try:
        session = get_spark(ui=True, shuffle_partitions=4, driver_memory="2g")
    except SparkUnavailable as exc:
        pytest.skip(str(exc))
    yield session
    stop_spark()
