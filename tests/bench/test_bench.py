import asyncio
import base64
import struct
import unittest
import zlib

from analysis import interval
from csload import request
from hdrlog import encode


class BenchTests(unittest.TestCase):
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
