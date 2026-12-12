"""Gorilla XOR chunk encoder and STREAMED_XOR_CHUNKS tape builder.

Test-support code (not part of the read-back entry point).  The XOR chunk
encoding mirrors Prometheus tsdb/chunkenc/xor.go exactly so generated tapes are
byte-compatible with real remote-read responses:

* the chunk starts with a 2-byte big-endian uint16 sample count;
* the first sample is a signed protobuf varint timestamp plus 64 value bits;
* the second sample is an unsigned protobuf varint delta plus an XOR value;
* later samples use a Gorilla delta-of-delta header plus an XOR value.
"""

from __future__ import annotations

import math
import random
import struct
from dataclasses import dataclass
from typing import List, Sequence, Tuple


# ---------------------------------------------------------------------------
# Bit-level writer (mirrors chunkenc.bstream)
# ---------------------------------------------------------------------------


class BitWriter:
    """MSB-first bit writer; writeByte interleaves with partial-bit state."""

    __slots__ = ("stream", "count")

    def __init__(self) -> None:
        self.stream = bytearray()
        self.count = 0  # free bits remaining in the last byte; 0 means none.

    def write_bit(self, bit: int) -> None:
        if self.count == 0:
            self.stream.append(0)
            self.count = 8
        index = len(self.stream) - 1
        if bit:
            self.stream[index] |= 1 << (self.count - 1)
        self.count -= 1

    def write_byte(self, byte: int) -> None:
        if self.count == 0:
            self.stream.append(byte)
            return
        index = len(self.stream) - 1
        # Fill the current byte with the high bits, then start a new byte with
        # the remaining low bits -- exactly bstream.writeByte.
        self.stream[index] |= (byte >> (8 - self.count)) & 0xFF
        self.stream.append((byte << self.count) & 0xFF)

    def write_bits(self, value: int, nbits: int) -> None:
        value &= (1 << nbits) - 1
        value <<= 64 - nbits
        while nbits >= 8:
            self.write_byte((value >> 56) & 0xFF)
            value = (value << 8) & ((1 << 64) - 1)
            nbits -= 8
        while nbits > 0:
            self.write_bit((value >> 63) & 1)
            value = (value << 1) & ((1 << 64) - 1)
            nbits -= 1

    def bytes(self) -> bytes:
        return bytes(self.stream)


# ---------------------------------------------------------------------------
# Standard protobuf varints (the on-wire form used by binary.PutUvarint)
# ---------------------------------------------------------------------------


def put_uvarint(value: int) -> bytes:
    out = bytearray()
    value &= (1 << 64) - 1
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def put_varint(value: int) -> bytes:
    # binary.PutVarint: zig-zag then unsigned.
    unsigned = value << 1
    if value < 0:
        unsigned = ~unsigned
    return put_uvarint(unsigned & ((1 << 64) - 1))


def _leading_zeros_64(value: int) -> int:
    if value == 0:
        return 64
    return 64 - value.bit_length()


def _trailing_zeros_64(value: int) -> int:
    if value == 0:
        return 64
    count = 0
    while value & 1 == 0:
        count += 1
        value >>= 1
    return count


def _bit_range(value: int, nbits: int) -> bool:
    # Mirrors chunkenc.bitRange.
    return -((1 << (nbits - 1)) - 1) <= value <= 1 << (nbits - 1)


def _xor_write(
    writer: BitWriter,
    new_bits: int,
    current_bits: int,
    leading: List[int],
    trailing: List[int],
) -> None:
    delta = new_bits ^ current_bits
    if delta == 0:
        writer.write_bit(0)
        return
    writer.write_bit(1)

    new_leading = _leading_zeros_64(delta)
    new_trailing = _trailing_zeros_64(delta)
    if new_leading >= 32:
        new_leading = 31

    if (
        leading[0] != 0xFF
        and new_leading >= leading[0]
        and new_trailing >= trailing[0]
    ):
        # Reuse the stored leading/trailing window.
        writer.write_bit(0)
        significant = 64 - leading[0] - trailing[0]
        writer.write_bits(delta >> trailing[0], significant)
        return

    leading[0], trailing[0] = new_leading, new_trailing
    writer.write_bit(1)
    writer.write_bits(new_leading, 5)
    significant = 64 - new_leading - new_trailing
    # A 64-bit significant field does not fit 6 bits; zero is sent and the
    # reader restores 64.
    writer.write_bits(significant, 6)
    writer.write_bits(delta >> new_trailing, significant)


def encode_xor_chunk(samples: Sequence[Tuple[int, float]]) -> bytes:
    """Encode ``(timestamp_ms, float)`` pairs into a Prometheus XOR chunk.

    The returned bytes start with the 2-byte big-endian sample-count header,
    matching ``XORChunk.Bytes()``.  No separate encoding-type prefix is used.
    """

    writer = BitWriter()
    # Reserve the 2-byte header; it is patched once the sample count is known.
    writer.stream.append(0)
    writer.stream.append(0)
    writer.count = 0

    leading = [0xFF]
    trailing = [0]
    previous_timestamp = 0
    previous_bits = 0
    previous_delta = 0
    count = 0

    for timestamp, value in samples:
        bits = struct.unpack("<Q", struct.pack("<d", value))[0]
        if count == 0:
            for byte in put_varint(timestamp):
                writer.write_byte(byte)
            writer.write_bits(bits, 64)
        elif count == 1:
            delta = timestamp - previous_timestamp
            for byte in put_uvarint(delta):
                writer.write_byte(byte)
            _xor_write(writer, bits, previous_bits, leading, trailing)
            previous_delta = delta
        else:
            delta = timestamp - previous_timestamp
            dod = delta - previous_delta
            if dod == 0:
                writer.write_bit(0)
            elif _bit_range(dod, 14):
                writer.write_bits(0b10, 2)
                writer.write_bits(dod & ((1 << 14) - 1), 14)
            elif _bit_range(dod, 17):
                writer.write_bits(0b110, 3)
                writer.write_bits(dod & ((1 << 17) - 1), 17)
            elif _bit_range(dod, 20):
                writer.write_bits(0b1110, 4)
                writer.write_bits(dod & ((1 << 20) - 1), 20)
            else:
                writer.write_bits(0b1111, 4)
                writer.write_bits(dod & ((1 << 64) - 1), 64)
            _xor_write(writer, bits, previous_bits, leading, trailing)
            previous_delta = delta

        previous_timestamp = timestamp
        previous_bits = bits
        count += 1

    writer.stream[0] = (count >> 8) & 0xFF
    writer.stream[1] = count & 0xFF
    return writer.bytes()


# ---------------------------------------------------------------------------
# Minimal protobuf encoding for the remote read messages
# ---------------------------------------------------------------------------


def _varint(value: int) -> bytes:
    out = bytearray()
    value &= (1 << 64) - 1
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _tag(field: int, wire: int) -> bytes:
    return _varint((field << 3) | wire)


def _len_field(field: int, payload: bytes) -> bytes:
    return _tag(field, 2) + _varint(len(payload)) + payload


def _varint_field(field: int, value: int) -> bytes:
    return _tag(field, 0) + _varint(value)


def encode_label(name: str, value: str) -> bytes:
    payload = _len_field(1, name.encode("utf-8"))
    payload += _len_field(2, value.encode("utf-8"))
    return payload


def encode_chunk(
    min_time: int, max_time: int, data: bytes, chunk_type: int = 0
) -> bytes:
    payload = _varint_field(1, min_time)
    payload += _varint_field(2, max_time)
    payload += _len_field(3, data)
    if chunk_type:
        payload += _varint_field(4, chunk_type)
    return payload


def encode_series(
    labels: Sequence[Tuple[str, str]], chunks: Sequence[bytes]
) -> bytes:
    payload = b"".join(_len_field(1, encode_label(n, v)) for n, v in labels)
    payload += b"".join(_len_field(2, chunk) for chunk in chunks)
    return payload


def encode_frame(
    query_index: int,
    series_messages: Sequence[bytes],
    accepted: bool | None = None,
) -> bytes:
    payload = b"".join(_len_field(1, message) for message in series_messages)
    if query_index:
        payload += _varint_field(2, query_index)
    if accepted is not None:
        payload += _varint_field(3, 1 if accepted else 0)
    return _varint(len(payload)) + payload


def frame_stream(frames: Sequence[bytes]) -> bytes:
    return b"".join(frames)


# ---------------------------------------------------------------------------
# Value generators
# ---------------------------------------------------------------------------


STALE_NAN_BITS = 0x7FF8000000000002  # Prometheus stale marker.
NEG_ZERO_BITS = 0x8000000000000000
PAYLOAD_NAN_BITS = 0x7FF80000000000AB


def bits_to_float(bits: int) -> float:
    return struct.unpack("<d", struct.pack("<Q", bits))[0]


@dataclass
class TapeSpec:
    series_count: int
    samples_per_series: int
    samples_per_chunk: int
    chunks_per_frame: int
    seed: int = 1234


def make_series_samples(
    labels: Sequence[Tuple[str, str]],
    count: int,
    rng: random.Random,
    start_ts: int = 1_700_000_000_000,
    interval_ms: int = 15_000,
) -> List[Tuple[int, float]]:
    samples: List[Tuple[int, float]] = []
    timestamp = start_ts
    previous_interval = interval_ms
    for index in range(count):
        if index == 10:
            value = bits_to_float(NEG_ZERO_BITS)
        elif index == 20:
            value = bits_to_float(STALE_NAN_BITS)
        elif index == 30:
            value = bits_to_float(PAYLOAD_NAN_BITS)
        elif index == 40:
            value = -0.0
        else:
            value = rng.uniform(-1e9, 1e9)
        samples.append((timestamp, value))
        if index == 0:
            interval = interval_ms
        else:
            interval = max(
                1, previous_interval + rng.choice((-50, -17, 0, 17, 50))
            )
        timestamp += interval
        previous_interval = interval
    return samples


def chunks_for_samples(
    samples: Sequence[Tuple[int, float]], chunk_size: int
) -> List[bytes]:
    """Split samples into XOR chunks wrapped in Chunk protobuf messages."""

    chunks: List[bytes] = []
    for start in range(0, len(samples), chunk_size):
        part = samples[start:start + chunk_size]
        data = encode_xor_chunk(part)
        chunks.append(encode_chunk(part[0][0], part[-1][0], data))
    return chunks
