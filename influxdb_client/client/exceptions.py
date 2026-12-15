"""Exceptions utils for InfluxDB."""

import logging

from urllib3 import HTTPResponse

logger = logging.getLogger('influxdb_client.client.exceptions')


class InfluxDBError(Exception):
    """Raised when a server error occurs."""

    def __init__(self, response: HTTPResponse = None, message: str = None):
        """Initialize the InfluxDBError handler."""
        if response is not None:
            self.response = response
            self.message = self._get_message(response)
            if isinstance(response, HTTPResponse):  # response is HTTPResponse
                self.headers = response.headers
                self.retry_after = response.headers.get('Retry-After')
            else:  # response is RESTResponse
                self.headers = response.getheaders()
                self.retry_after = response.getheader('Retry-After')
        else:
            self.response = None
            self.message = message or 'no response'
            self.retry_after = None
        super().__init__(self.message)

    def _get_message(self, response):
        # Body
        if response.data:
            import json
            try:
                json_data = json.loads(response.data)
            except Exception as e:
                logger.debug(f"Cannot parse error response to JSON: {response.data}, {e}")
                return response.data

            if isinstance(json_data, dict):
                # InfluxDB 2.x uses "message", the InfluxDB 1.x compatibility endpoints use "error"
                if "message" in json_data:
                    return json_data["message"]
                error = json_data.get("error")
                if isinstance(error, str):
                    return error

            logger.debug(f"Cannot find 'message' or 'error' in the error response: {response.data}")
            return response.data

        # Header
        for header_key in ["X-Platform-Error-Code", "X-Influx-Error", "X-InfluxDb-Error"]:
            header_value = response.getheader(header_key)
            if header_value is not None:
                return header_value

        # Http Status
        return response.reason
