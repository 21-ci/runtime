"""HDR Histogram V2 interval-log encoder, one nanosecond sample per interval.

Wire format: HdrHistogram AbstractHistogram V2 (public-domain reference).
https://github.com/HdrHistogram/HdrHistogram/blob/master/src/main/java/org/HdrHistogram/AbstractHistogram.java
Raw JSONL preserves exact values; HDR uses three significant digits.
"""
import base64
import struct
import zlib


def varint(n):
    n = (n << 1) ^ (n >> 63)
    result = bytearray()
    while n >= 128:
        result.append((n & 127) | 128)
        n >>= 7
    result.append(n)
    return result


def encode(value):
    bucket = max(0, value.bit_length() - 11)
    index = bucket * 1024 + (value >> bucket)
    payload = (varint(-index) if index > 1 else varint(0) * index) + varint(1)
    header = struct.pack(">IIIIQQd", 0x1c849313, len(payload), 0, 3, 1, max(2, value), 1.0)
    compressed = zlib.compress(header + payload)
    return base64.b64encode(struct.pack(">II", 0x1c849314, len(compressed)) + compressed).decode()


def write_sample(stream, start_ns, duration_ns, origin_ns):
    stream.write(f"{(start_ns-origin_ns)/1e9:.9f},{duration_ns/1e9:.9f},{duration_ns/1e6:.6f},{encode(duration_ns)}\n")
