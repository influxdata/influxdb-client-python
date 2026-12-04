import asyncio
from unittest.mock import Mock

import pytest

from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
from influxdb_client.client.write_api import SYNCHRONOUS, WriteOptions


def records():
    for value in (1, 2):
        yield Point("measurement").field("value", value)


EXPECTED_BODY = b"measurement,host=local,region=west value=1i\nmeasurement,host=local,region=west value=2i"


def test_async_write_iterator_with_default_tags():
    post = Mock()

    async def post_write(**kwargs):
        post(**kwargs)
        return None, 204, {}

    async def write():
        async with InfluxDBClientAsync("http://localhost", "token", org="org",
                                       default_tags={"host": "local", "region": "west"}) as client:
            writer = client.write_api()
            writer._write_service.post_write_async = post_write
            assert await writer.write(bucket="bucket", record=records())

    asyncio.run(write())
    post.assert_called_once()
    assert post.call_args[1]["body"] == EXPECTED_BODY


@pytest.mark.parametrize("options", [SYNCHRONOUS, WriteOptions()])
def test_write_nested_iterator_with_default_tags(options):
    with InfluxDBClient("http://localhost", "token", org="org",
                        default_tags={"host": "local", "region": "west"}) as client:
        with client.write_api(write_options=options) as writer:
            post = Mock()
            writer._write_service.post_write = post
            writer.write(bucket="bucket", record=[records()])

    post.assert_called_once()
    assert post.call_args[1]["body"] == EXPECTED_BODY
