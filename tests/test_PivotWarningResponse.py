"""Pivot advice must apply to the actual response, including metadata queries."""
import asyncio
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import warnings

import pytest

from influxdb_client import InfluxDBClient
from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
from influxdb_client.client.warnings import MissingPivotFunction

BUCKETS = '''#datatype,string,long,string,string,string,string,long
#group,false,false,false,false,false,false,false
#default,_result,,,,,,
,result,table,name,id,organizationID,retentionPolicy,retentionPeriod
,,0,scratch,bucket-id,org-id,,0
'''
TAGS = '''#datatype,string,long,string
#group,false,false,false
#default,_result,,
,result,table,_value
,,0,cpu
'''
SERIES = '''#datatype,string,long,dateTime:RFC3339,double,string
#group,false,false,false,false,true
#default,_result,,,,
,result,table,_time,_value,_field
,,0,2023-09-07T18:00:00Z,21.5,temperature
'''
PIVOTED = '''#datatype,string,long,dateTime:RFC3339,double
#group,false,false,false,false
#default,_result,,,
,result,table,_time,temperature
,,0,2023-09-07T18:00:00Z,21.5
'''


@contextmanager
def query_server(body):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            requests.append((self.path, json.loads(self.rfile.read(int(self.headers['Content-Length'])))))
            data = body.encode('utf-8')
            self.send_response(200)
            self.send_header('Content-Type', 'text/csv')
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    worker = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.01), daemon=True)
    worker.start()
    try:
        yield 'http://127.0.0.1:' + str(server.server_port), requests
    finally:
        server.shutdown()
        server.server_close()
        worker.join(5)
        assert not worker.is_alive()


async def query_async(url, query, stream):
    async with InfluxDBClientAsync(url=url, org='test', token='test') as client:
        api = client.query_api()
        if stream:
            return [frame async for frame in await api.query_data_frame_stream(query)]
        result = await api.query_data_frame(query)
        return result if isinstance(result, list) else [result]


@pytest.mark.parametrize('async_mode,stream', [(False, False), (False, True), (True, False), (True, True)])
@pytest.mark.parametrize('query,body,expected_warnings,rows,columns', [
    ('buckets()', BUCKETS, 0, 1, {'name', 'retentionPeriod'}),
    ('schema.measurementTagValues(bucket:"test", measurement:"temperature", tag:"host")',
     TAGS, 0, 1, {'_value'}),
    ('customQuery()', PIVOTED, 0, 1, {'_time', 'temperature'}),
    ('from(bucket:"test") |> range(start:-1h)', '\n', 0, 0, set()),
    ('from(bucket:"test") |> range(start:-1h)', SERIES, 1, 1, {'_time', '_field', '_value'}),
    ('customQuery()', BUCKETS + '\n' + SERIES + '\n' + SERIES, 1, 3, {'_field', 'name'}),
])
def test_warning_uses_response_columns(async_mode, stream, query, body, expected_warnings, rows, columns):
    with query_server(body) as (url, requests), warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter('always', MissingPivotFunction)
        if async_mode:
            frames = asyncio.run(query_async(url, query, stream))
        else:
            with InfluxDBClient(url=url, org='test', token='test') as client:
                api = client.query_api()
                if stream:
                    frames = list(api.query_data_frame_stream(query))
                else:
                    result = api.query_data_frame(query)
                    frames = result if isinstance(result, list) else [result]
        assert sum(len(frame) for frame in frames) == rows
        assert columns <= {column for frame in frames for column in frame.columns}
        assert len(requests) == 1
        assert requests[0][0].startswith('/api/v2/query?')
        assert requests[0][1]['query'] == query
        assert len([w for w in recorded if w.category is MissingPivotFunction]) == expected_warnings
