import asyncio
import base64
import struct
import unittest
import zlib

from analysis import interval
from csload import request
from hdrlog import encode
from evidence import attribution, evaluate, matrix, stabilization
from csload import open_loop
from types import SimpleNamespace
import io
from matrix import validate_readback


class BenchTests(unittest.TestCase):
    def test_matrix_refuses_unobserved_policy_or_pressure(self):
        settings = {"policy": "adaptive", "pressure": "memory"}
        with self.assertRaises(ValueError):
            validate_readback(settings, {"isolated": True, "endpoint": "http://127.0.0.1:8080",
                                         "policy": "baseline", "pressure": "memory",
                                         "observations": {"policy": "config", "pressure": "cgroup"}})
        with self.assertRaises(ValueError):
            validate_readback(settings, {"isolated": True, "endpoint": "http://example.com",
                                         "policy": "adaptive", "pressure": "memory"})
        validate_readback(settings, {"isolated": True, "endpoint": "http://127.0.0.1:8080",
                                     "policy": "adaptive", "pressure": "memory",
                                     "observations": {"policy": {"effective": "adaptive"},
                                                      "pressure": {"current_bytes": 80, "limit_bytes": 100}}})

    def test_evidence_keeps_errors_deadlines_and_missing_tenants(self):
        rows = [
            {"status": 200, "error": None, "duration_ns": 1000000,
             "scheduled_ns": 0, "body_end_ns": 20000000, "path": "a"},
            {"status": 200, "error": None, "duration_ns": 1000000,
             "scheduled_ns": 0, "body_end_ns": 1000000, "path": "a",
             "predicted_ms": 3},
            {"status": 503, "error": None, "duration_ns": 1000000,
             "scheduled_ns": 0, "body_end_ns": 1000000, "path": "b"},
        ]
        result = evaluate(rows, 1, 10, ["a", "b"], 2)
        self.assertEqual(result["goodput"], 1)
        self.assertEqual(result["successful"], 2)
        self.assertEqual(result["fairness"], .5)
        self.assertEqual(result["prediction_mae_ms"], 2)
        self.assertEqual(result["cost_per_good_request"], 2)
        self.assertEqual(attribution({"server_timing": "init;dur=0.001"}), "unknown")
        self.assertEqual(attribution({"instance_source": "warm_reuse"}), "warm_reuse")

    def test_stabilization_requires_sustained_windows_and_matrix_pairs(self):
        self.assertIsNone(stabilization([1, 1, 4, 4], windows=3))
        self.assertEqual(stabilization([1, 4, 4, 4], windows=3), 1)
        cells = matrix(1729)
        self.assertEqual(cells, matrix(1729))
        for cell in cells:
            self.assertEqual(cell["treatment"]["seed"], cell["control"]["seed"])
            self.assertEqual(cell["treatment"]["requests"], cell["control"]["requests"])
            self.assertNotEqual(cell["treatment"]["policy"], cell["control"]["policy"])

    def test_open_loop_records_overload_without_hiding_scheduled_latency(self):
        async def run():
            async def serve(reader, writer):
                await reader.readuntil(b"\r\n\r\n")
                await asyncio.sleep(.04)
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nok\n")
                await writer.drain()
                writer.close()
            server = await asyncio.start_server(serve, "127.0.0.1", 0)
            async with server:
                a = SimpleNamespace(host="127.0.0.1", port=server.sockets[0].getsockname()[1],
                                    rate=1000, secs=.02, conc=1, seed=1, n=1,
                                    prefix="cs-", path=None, timeout=1, validate_body=True)
                rows = await open_loop(a, 0, io.StringIO(), io.StringIO())
            self.assertEqual(len(rows), 20)
            self.assertTrue(any(r["error"] == "client_overload" for r in rows))
            completed = next(r for r in rows if r["status"] == 200)
            self.assertGreaterEqual(completed["body_end_ns"]-completed["scheduled_ns"],
                                    completed["duration_ns"])
        asyncio.run(run())

    def test_hdr_single_sample_preserves_bucket_and_count(self):
        for value in (0, 1, 2047, 2048, 1000000, 60000000000):
            wire = base64.b64decode(encode(value))
            cookie, size = struct.unpack(">II", wire[:8])
            self.assertEqual(cookie, 0x1c849314)
            self.assertEqual(size, len(wire)-8)
            decoded = zlib.decompress(wire[8:])
            header = struct.unpack(">IIIIQQd", decoded[:40])
            self.assertEqual(header[:4], (0x1c849313, len(decoded)-40, 0, 3))
            words, n, shift = [], 0, 0
            for b in decoded[40:]:
                n |= (b & 127) << shift
                if b & 128:
                    shift += 7
                else:
                    words.append((n >> 1) ^ -(n & 1))
                    n, shift = 0, 0
            index = sum(-word if word < 0 else 1 for word in words[:-1])
            bucket = max(0, value.bit_length()-11)
            self.assertEqual(index, bucket*1024+(value >> bucket))
            self.assertEqual(words[-1], 1)

    def test_interval_is_seeded_and_preserves_run_denominator(self):
        result = interval([-2, 0, 5])
        self.assertEqual(result, interval([-2, 0, 5]))
        self.assertEqual(result["median"], 0)
        self.assertEqual(result["range"], [-2, 5])
        self.assertEqual(result["n"], 3)
        self.assertIsNone(interval([]))

    def test_chunked_body_trailers_leave_next_response_intact(self):
        class Writer:
            def write(self, _):
                pass

            async def drain(self):
                pass

        async def run():
            reader = asyncio.StreamReader()
            reader.feed_data(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nok\n\r\n0\r\nX-Trailer: yes\r\n\r\nHTTP/1.1 503 Error\r\nContent-Length: 0\r\n\r\n")
            reader.feed_eof()
            conn = (reader, Writer())
            first = await request(conn, "localhost", 80, "/", 1)
            second = await request(conn, "localhost", 80, "/", 1)
            self.assertEqual(first[2], b"ok\n")
            self.assertEqual(second[0], 503)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
