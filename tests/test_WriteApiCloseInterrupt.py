# coding: utf-8
"""Ctrl+C and max_close_wait must not leave a batching retry holding the process."""

import os
import signal
import subprocess
import sys
import textwrap
import time
import unittest


def _repo_root():
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _script(max_close_wait, body):
    source = """
        from influxdb_client import InfluxDBClient, Point, WriteOptions

        options = WriteOptions(
            batch_size=1,
            flush_interval=10,
            jitter_interval=0,
            retry_interval=15_000,
            max_retries=5,
            max_retry_delay=30_000,
            max_retry_time=180_000,
            exponential_base=2,
            max_close_wait=%d,
        )
        """ % max_close_wait
    body = textwrap.dedent(body).strip("\n")
    indented = "\n".join(("        " + line if line else "") for line in body.splitlines())
    return textwrap.dedent(source.rstrip(" ") + "\n" + indented + "\n")


class WriteApiCloseInterruptTest(unittest.TestCase):
    """A refused write retries for a long time on a non-daemon pool thread."""

    def _popen(self, script):
        return subprocess.Popen(
            [sys.executable, "-c", script],
            cwd=_repo_root(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,
        )

    def _communicate(self, proc, timeout):
        try:
            out, err = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            out, err = proc.communicate()
            self.fail("process still running after %.1fs\nstdout=%r\nstderr=%r" % (timeout, out, err))
        return proc.returncode, out, err

    def test_max_close_wait_lets_the_process_exit_during_retry(self):
        """close() gives up after max_close_wait and the interpreter must exit too."""
        script = _script(500, """
            import time

            started = time.monotonic()
            with InfluxDBClient(url="http://127.0.0.1:9", token="t", org="org") as client:
                with client.write_api(write_options=options) as api:
                    api.write("bucket", record=Point("m").field("v", 1))
                    time.sleep(0.4)
            print("EXITED %.3f" % (time.monotonic() - started), flush=True)
            """)
        code, out, err = self._communicate(self._popen(script), timeout=4)
        self.assertEqual(0, code, err)
        self.assertIn("EXITED", out)
        elapsed = float(out.strip().split()[-1])
        self.assertLess(elapsed, 3.0, out)

    def test_keyboard_interrupt_in_with_block_exits(self):
        """__exit__ must propagate KeyboardInterrupt instead of waiting out the retry."""
        script = _script(300_000, """
            import time

            with InfluxDBClient(url="http://127.0.0.1:9", token="t", org="org") as client:
                with client.write_api(write_options=options) as api:
                    api.write("bucket", record=Point("m").field("v", 1))
                    time.sleep(0.4)
                    print("READY", flush=True)
                    time.sleep(60)
            """)
        proc = self._popen(script)
        ready = proc.stdout.readline()
        self.assertEqual("READY\n", ready, "child did not reach the interrupt point")
        proc.send_signal(signal.SIGINT)
        code, out, err = self._communicate(proc, timeout=3)
        self.assertNotEqual(0, code, err)
        self.assertIn("KeyboardInterrupt", err)

    def test_keyboard_interrupt_during_close_exits(self):
        """Ctrl+C while close() is waiting on a retry must not wait out the backoff."""
        script = _script(300_000, """
            import time

            with InfluxDBClient(url="http://127.0.0.1:9", token="t", org="org") as client:
                with client.write_api(write_options=options) as api:
                    api.write("bucket", record=Point("m").field("v", 1))
                    time.sleep(0.4)
                    print("READY", flush=True)
            print("CLOSED", flush=True)
            """)
        proc = self._popen(script)
        ready = proc.stdout.readline()
        self.assertEqual("READY\n", ready, "child did not reach close()")
        # Let close() enter its wait loop so the signal is not delivered during startup.
        time.sleep(0.3)
        proc.send_signal(signal.SIGINT)
        code, out, err = self._communicate(proc, timeout=3)
        self.assertNotEqual(0, code, err)
        self.assertIn("KeyboardInterrupt", err)
        self.assertNotIn("CLOSED", out)


if __name__ == "__main__":
    unittest.main()
