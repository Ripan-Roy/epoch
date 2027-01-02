"""Shared Stream follow wire vectors and synchronous delivery."""

import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from epoch_sdk import RegionalScope, RegionalStreamClient
from epoch_sdk.errors import EpochProtocolError

WIRE = (Path(__file__).resolve().parents[3] / "tests/fixtures/stream-follow.ndjson").read_bytes()
ROUTE = b'{"resource_generation":"5","tablet_epoch":"3","term":"2","accepts_writes":true}'


class FollowTest(unittest.TestCase):
    def setUp(self) -> None:
        self.body = WIRE
        self.requests = []
        self.delivered = threading.Event()
        test = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                path = urlsplit(self.path)
                test.requests.append((path, self.headers))
                follow = path.path.endswith("/follow")
                self.send_response(200)
                self.send_header(
                    "Content-Type", "application/x-ndjson" if follow else "application/json"
                )
                self.end_headers()
                if not follow:
                    self.wfile.write(ROUTE)
                elif test.body == WIRE:
                    first, last = WIRE.split(b"\n", 1)
                    self.wfile.write(first + b"\n")
                    if test.delivered.wait(2):
                        self.wfile.write(last)
                else:
                    self.wfile.write(test.body)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(worker.join)
        self.addCleanup(server.shutdown)
        self.client = RegionalStreamClient(
            [f"http://127.0.0.1:{server.server_port}"],
            token="token",
            scope=RegionalScope("acme", "shop", "dev", "core"),
            timeout=3,
        )

    def test_incremental(self):
        received = []

        def deliver(frame):
            received.append(frame["next_offset"])
            self.delivered.set()

        self.client.follow("orders", 1, 7, frames=2, resource_generation="5", receive=deliver)
        self.assertEqual(received, ["7", "10"])
        self.assertEqual(len(self.requests), 2)
        path, headers = self.requests[-1]
        self.assertEqual(
            path.path,
            "/v1/organizations/acme/projects/shop/environments/dev/namespaces/core/streams/orders/shards/1/follow",
        )
        self.assertEqual(parse_qs(path.query), {"offset": ["7"], "frames": ["2"]})
        self.assertEqual(headers["Authorization"], "Bearer token")
        self.assertEqual(headers["Accept"], "application/x-ndjson")
        self.assertEqual(headers["x-epoch-resource-generation"], "5")
        self.assertEqual(headers["x-epoch-tablet-epoch"], "3")
        self.assertEqual(headers["x-epoch-read-consistency"], "linearizable")

    def test_invalid_session(self):
        for count in (True, 0, 65):
            with self.assertRaises(ValueError):
                self.client.follow("orders", 1, 7, frames=count, receive=print)
        self.assertFalse(self.requests)
        with self.assertRaises(EpochProtocolError):
            self.client.follow("orders", 1, 7, frames=2, resource_generation="4", receive=print)
        self.assertEqual(len(self.requests), 1)

    def test_fail_closed_without_replay(self):
        for body, count in [
            (WIRE[:-1], 1),
            (WIRE + b"x", 2),
            (WIRE.replace(b'"next_offset":"7"', b'"next_offset":"8"'), 0),
            (WIRE.replace(b'"tablet_epoch":"3"', b'"tablet_epoch":"4"'), 0),
            (WIRE.replace(b'"partition":1', b'"partition":0'), 1),
            (
                WIRE.replace(
                    b'"read_barrier_applied_index":"18"', b'"read_barrier_applied_index":"1"'
                ),
                0,
            ),
        ]:
            self.body = body
            self.requests.clear()
            received = []
            with self.subTest(body=body), self.assertRaises(EpochProtocolError):
                self.client.follow("orders", 1, 7, frames=2, receive=received.append)
            self.assertEqual(len(received), count)
            self.assertEqual(len(self.requests), 2)
