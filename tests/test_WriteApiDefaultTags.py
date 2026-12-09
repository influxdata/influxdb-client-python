import asyncio
from collections import namedtuple
from dataclasses import dataclass
from unittest.mock import Mock

import pytest

from influxdb_client import InfluxDBClient
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
from influxdb_client.client.write_api import SYNCHRONOUS, WriteOptions

Car = namedtuple("Car", ["engine", "speed"])


@dataclass
class DataCar:
    engine: str
    speed: int


RECORDS = [Car("12V", 125), DataCar("12V", 125)]
KWARGS = dict(record_measurement_name="car", record_tag_keys=["engine"], record_field_keys=["speed"])
EXPECTED_BODY = b"car,engine=12V,host=local speed=125i"


@pytest.mark.parametrize("record", RECORDS)
@pytest.mark.parametrize("options", [SYNCHRONOUS, WriteOptions()])
def test_write_object_with_default_tags(options, record):
    with InfluxDBClient("http://localhost", "token", org="org", default_tags={"host": "local"}) as client:
        with client.write_api(write_options=options) as writer:
            post = Mock()
            writer._write_service.post_write = post
            writer.write(bucket="bucket", record=record, **KWARGS)

    post.assert_called_once()
    assert post.call_args[1]["body"] == EXPECTED_BODY


@pytest.mark.parametrize("record", RECORDS)
def test_async_write_object_with_default_tags(record):
    post = Mock()

    async def post_write(**kwargs):
        post(**kwargs)
        return None, 204, {}

    async def write():
        async with InfluxDBClientAsync("http://localhost", "token", org="org",
                                       default_tags={"host": "local"}) as client:
            writer = client.write_api()
            writer._write_service.post_write_async = post_write
            await writer.write(bucket="bucket", record=record, **KWARGS)

    asyncio.run(write())
    post.assert_called_once()
    assert post.call_args[1]["body"] == EXPECTED_BODY
