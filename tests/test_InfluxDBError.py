import unittest
from unittest import mock

from urllib3 import HTTPResponse

from influxdb_client.client import exceptions
from influxdb_client.client.exceptions import InfluxDBError


class TestInfluxDBError(unittest.TestCase):
    def test_response(self):
        response = HTTPResponse()
        self.assertEqual(response, InfluxDBError(response=response).response)

    def test_message(self):

        response = HTTPResponse()
        response.headers.add('X-Platform-Error-Code', 'too many requests 1')
        self.assertEqual("too many requests 1", str(InfluxDBError(response=response)))

        response = HTTPResponse()
        response.headers.add('X-Influx-Error', 'too many requests 2')
        self.assertEqual("too many requests 2", str(InfluxDBError(response=response)))

        response = HTTPResponse()
        response.headers.add('X-InfluxDb-Error', 'too many requests 3')
        self.assertEqual("too many requests 3", str(InfluxDBError(response=response)))

        response = HTTPResponse(body='{"code":"too many requests","message":"org 04014de4ed590000 has exceeded limited_write plan limit"}')
        response.headers.add('X-InfluxDb-Error', 'error 3')
        self.assertEqual("org 04014de4ed590000 has exceeded limited_write plan limit", str(InfluxDBError(response=response)))

        response = HTTPResponse(body='org 04014de4ed590000 has exceeded limited_write plan limit')
        response.headers.add('X-InfluxDb-Error', 'error 3')
        self.assertEqual("org 04014de4ed590000 has exceeded limited_write plan limit", str(InfluxDBError(response=response)))

        response = HTTPResponse(reason='too many requests 4')
        self.assertEqual("too many requests 4", str(InfluxDBError(response=response)))

    def test_message_error_key(self):
        response = HTTPResponse(body='{"error":"compilation failed: error at @1:170"}')
        self.assertEqual("compilation failed: error at @1:170", str(InfluxDBError(response=response)))

        response = HTTPResponse(body=b'{"error":"compilation failed: error at @1:170"}')
        self.assertEqual("compilation failed: error at @1:170", str(InfluxDBError(response=response)))

        # "message" takes precedence over "error"
        response = HTTPResponse(body='{"code":"invalid","message":"message text","error":"error text"}')
        self.assertEqual("message text", str(InfluxDBError(response=response)))

    def test_message_json_without_error_text(self):
        # JSON without "message" and with a non-string "error" is kept as is
        for body in ['{"code":"invalid"}', '{"error":{"code":1}}', '{"error":null}', '[{"error":"error text"}]', '{}']:
            response = HTTPResponse(body=body)
            self.assertEqual(body, InfluxDBError(response=response).message)

    def test_message_debug_log(self):
        logger = 'influxdb_client.client.exceptions'

        with mock.patch.object(exceptions, 'logger') as mock_logger:
            InfluxDBError(response=HTTPResponse(body='{"error":"compilation failed"}'))
        mock_logger.debug.assert_not_called()

        with self.assertLogs(logger, level='DEBUG') as logs:
            InfluxDBError(response=HTTPResponse(body='not a JSON'))
        self.assertEqual(1, len(logs.output))
        self.assertIn("Cannot parse error response to JSON", logs.output[0])

        with self.assertLogs(logger, level='DEBUG') as logs:
            InfluxDBError(response=HTTPResponse(body='{"code":"invalid"}'))
        self.assertEqual(1, len(logs.output))
        self.assertIn("Cannot find 'message' or 'error'", logs.output[0])

    def test_message_get_retry_after(self):
        response = HTTPResponse(reason="too many requests")
        response.headers.add('Retry-After', '63')

        influx_db_error = InfluxDBError(response=response)
        self.assertEqual("too many requests", str(influx_db_error))
        self.assertEqual("63", influx_db_error.retry_after)

        influx_db_error = InfluxDBError(response=HTTPResponse(reason="too many requests"))
        self.assertEqual("too many requests", str(influx_db_error))
        self.assertEqual(None, influx_db_error.retry_after)

    def test_no_response(self):
        influx_db_error = InfluxDBError(response=None)
        self.assertEqual("no response", str(influx_db_error))
        self.assertIsNone(influx_db_error.response)
        self.assertIsNone(influx_db_error.retry_after)
