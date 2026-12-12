"""Read-back entry point for Prometheus Remote Read STREAMED_XOR_CHUNKS tapes.

The :mod:`prometheus_client.parser` module only understands Prometheus/OpenMetrics
text exposition.  This module instead re-reads the binary body of a streamed
remote-read response (an HTTP
``application/vnd.apache.thrift.compact; proto=io.prometheus.client.ChunkedReadResponse``
body, with the transport framing removed).

The body is a sequence of length-delimited protobuf
``prometheus.ChunkedReadResponse`` frames.  Every frame carries one query index
and one or more chunked series; each series carries labels and XOR-compressed
float chunks in the Prometheus Gorilla encoding.

Only XOR float chunks are accepted: remote queries are never sent and native
histograms are not supported.  Samples preserve their IEEE-754 bit pattern,
including negative zero and stale NaNs.

The public entry point is :func:`read_streamed_xor_chunks`.  It accepts either a
binary (``bytes``-like) body or a forward-only binary stream whose ``read()``
may return arbitrarily sized chunks, and yields immutable events:

* :class:`ReadbackSample` -- one trusted sample, delivered per series in
  increasing timestamp order;
* :class:`FrameDiagnostic` -- a fully bounded but invalid frame (bad message
  payload, unparseable protobuf, truncated XOR block, out-of-range timestamp);
  no sample from that frame enters the result and later frames are still read;
* :class:`TapeDiagnostic` -- the tape itself cannot be read to completion
  (oversized frame, illegal length field, truncated frame); reading stops, but
  samples from previously verified frames remain available;
* :class:`ConflictDiagnostic` -- the same series/query/timestamp was seen with
  different bit patterns; none of the conflicting values is delivered.

Malformed input never raises out of the entry point and never keeps state on
the module, so a bad tape cannot affect reading the next tape.
"""

from __future__ import annotations

import io
import struct
from array import array
from bisect import bisect_left
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Tuple, Union

__all__ = [
    "ReadbackEvent",
    "ReadbackSample",
    "FrameDiagnostic",
    "TapeDiagnostic",
    "ConflictDiagnostic",
    "MAX_FRAME_BODY_SIZE",
    "read_streamed_xor_chunks",
    "decode_canonical_labels",
]

#: Maximum accepted size of a single frame body, 2 MiB.
MAX_FRAME_BODY_SIZE = 2 * 1024 * 1024

# Protobuf wire types.
_WIRE_VARINT = 0
_WIRE_FIXED64 = 1
_WIRE_LEN = 2
_WIRE_FIXED32 = 5

# prometheus.ChunkedReadResponse field numbers.
_F_QSR_SERIES = 1
_F_QSR_QUERY_INDEX = 2

# prometheus.ChunkedSeries field numbers.
_F_SERIES_LABELS = 1
_F_SERIES_CHUNKS = 2

# prometheus.Label field numbers.
_F_LABEL_NAME = 1
_F_LABEL_VALUE = 2

# prometheus.Chunk field numbers.
_F_CHUNK_MIN_TIME = 1
_F_CHUNK_MAX_TIME = 2
_F_CHUNK_DATA = 3
_F_CHUNK_TYPE = 4

# prometheus.Chunk.Encoding values (XOR is the protobuf zero value).
_ENC_XOR = 0
_ENC_NATIVE_HISTOGRAM = 1
_ENC_FLOAT_HISTOGRAM = 2

_UINT64_TOP = 1 << 64
_INT64_LIMIT = 1 << 63


class _FrameError(Exception):
    """A fully bounded frame is invalid; the tape itself stays readable."""


class _TapeError(Exception):
    """The tape framing is broken or truncated; reading must stop."""


# ---------------------------------------------------------------------------
# Events
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReadbackEvent:
    """Base class for all events yielded by the read-back entry point."""


@dataclass(frozen=True, slots=True)
class ReadbackSample(ReadbackEvent):
    """One trusted historical sample.

    ``value`` is the ordinary Python float reconstructed from the stored bit
    pattern; ``value_bits`` is the raw uint64 pattern so that negative zero,
    NaN payloads (including the stale NaN) and other non-canonical values can
    be compared bit-for-bit.
    """

    query_index: int
    labels: Tuple[Tuple[str, str], ...]
    timestamp_ms: int
    value: float
    value_bits: int


@dataclass(frozen=True, slots=True)
class FrameDiagnostic(ReadbackEvent):
    """A complete frame boundary was found but the frame cannot be trusted."""

    frame_index: int
    offset: int
    reason: str


@dataclass(frozen=True, slots=True)
class TapeDiagnostic(ReadbackEvent):
    """The tape cannot be read to completion.

    Frames verified before this diagnostic remain available for review.
    """

    offset: int
    reason: str


@dataclass(frozen=True, slots=True)
class ConflictDiagnostic(ReadbackEvent):
    """Two different bit patterns were stored for one series/query/timestamp."""

    query_index: int
    labels: Tuple[Tuple[str, str], ...]
    timestamp_ms: int


# ---------------------------------------------------------------------------
# Minimal protobuf helpers
# ---------------------------------------------------------------------------


def _read_varint(buf: bytes, pos: int, end: int) -> Tuple[int, int]:
    result = 0
    shift = 0
    start = pos
    while True:
        if pos >= end:
            raise _FrameError("truncated varint")
        if shift >= 64:
            raise _FrameError("varint overflow")
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        shift += 7
        if not byte & 0x80:
            break
        if pos - start >= 10:
            raise _FrameError("varint longer than 10 bytes")
    if result >= _UINT64_TOP:
        result -= _UINT64_TOP
    return result, pos


def _signed_int64(value: int) -> int:
    return value - _UINT64_TOP if value >= _INT64_LIMIT else value


def _encode_varint(value: int) -> bytes:
    out = bytearray()
    while value > 0x7F:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _field_scan(buf: bytes, start: int, end: int):
    """Yield ``(field_number, wire_type, value, new_pos)`` for every field."""

    pos = start
    while pos < end:
        tag, pos = _read_varint(buf, pos, end)
        field_number = tag >> 3
        wire_type = tag & 7
        if field_number == 0:
            raise _FrameError("protobuf tag with field number 0")
        if wire_type == _WIRE_VARINT:
            value, pos = _read_varint(buf, pos, end)
        elif wire_type == _WIRE_FIXED64:
            if end - pos < 8:
                raise _FrameError("truncated fixed64 field")
            value = bytes(buf[pos:pos + 8])
            pos += 8
        elif wire_type == _WIRE_FIXED32:
            if end - pos < 4:
                raise _FrameError("truncated fixed32 field")
            value = bytes(buf[pos:pos + 4])
            pos += 4
        elif wire_type == _WIRE_LEN:
            length, pos = _read_varint(buf, pos, end)
            if pos + length > end:
                raise _FrameError("length-delimited field exceeds frame")
            value = bytes(buf[pos:pos + length])
            pos += length
        elif wire_type in (3, 4):
            raise _FrameError("protobuf groups are not supported")
        else:
            raise _FrameError(f"unknown protobuf wire type {wire_type}")
        yield field_number, wire_type, value


def _parse_label(buf: bytes) -> Tuple[bytes, bytes]:
    name: bytes | None = None
    value: bytes | None = None
    for field_number, wire_type, raw in _field_scan(buf, 0, len(buf)):
        if wire_type != _WIRE_LEN:
            raise _FrameError(f"label field {field_number} has unexpected wire type")
        if field_number == _F_LABEL_NAME:
            name = raw
        elif field_number == _F_LABEL_VALUE:
            value = raw
        # unknown fields are skipped, as protobuf requires.
    if name is None:
        raise _FrameError("label without a name")
    return name, value if value is not None else b""


def _parse_chunk(buf: bytes):
    min_time = None
    max_time = None
    data: bytes | None = None
    chunk_type = 0
    for field_number, wire_type, raw in _field_scan(buf, 0, len(buf)):
        if field_number == _F_CHUNK_MIN_TIME:
            if wire_type != _WIRE_VARINT:
                raise _FrameError("chunk min_time_millis has unexpected wire type")
            min_time = _signed_int64(raw)
        elif field_number == _F_CHUNK_MAX_TIME:
            if wire_type != _WIRE_VARINT:
                raise _FrameError("chunk max_time_millis has unexpected wire type")
            max_time = _signed_int64(raw)
        elif field_number == _F_CHUNK_DATA:
            if wire_type != _WIRE_LEN:
                raise _FrameError("chunk data has unexpected wire type")
            data = raw
        elif field_number == _F_CHUNK_TYPE:
            if wire_type != _WIRE_VARINT:
                raise _FrameError("chunk type has unexpected wire type")
            chunk_type = raw
        # unknown fields are skipped.
    if min_time is None or max_time is None:
        raise _FrameError("chunk without min_time_millis/max_time_millis")
    if data is None:
        raise _FrameError("chunk without data")
    return min_time, max_time, data, chunk_type


def _canonicalize(label_pairs: List[Tuple[bytes, bytes]]) -> Tuple[bytes, Tuple[Tuple[str, str], ...]]:
    """Sort labels by name (then value), reject duplicates and non-UTF-8."""

    label_pairs.sort()
    decoded: List[Tuple[str, str]] = []
    for i, (name, value) in enumerate(label_pairs):
        if i and name == label_pairs[i - 1][0]:
            raise _FrameError(f"duplicate label name {name!r}")
        try:
            decoded.append((name.decode("utf-8"), value.decode("utf-8")))
        except UnicodeDecodeError as exc:
            raise _FrameError(f"non-UTF-8 label: {exc}") from exc
    out = bytearray()
    for name, value in label_pairs:
        out += _encode_varint(len(name))
        out += name
        out += _encode_varint(len(value))
        out += value
    return bytes(out), tuple(decoded)


def decode_canonical_labels(raw: bytes) -> Tuple[Tuple[str, str], ...]:
    """Decode the internal canonical label blob into ``(name, value)`` pairs."""

    pos = 0
    end = len(raw)
    labels: List[Tuple[str, str]] = []
    while pos < end:
        nlen, pos = _read_varint(raw, pos, end)
        name = raw[pos:pos + nlen]
        pos += nlen
        vlen, pos = _read_varint(raw, pos, end)
        value = raw[pos:pos + vlen]
        pos += vlen
        labels.append((name.decode("utf-8"), value.decode("utf-8")))
    return tuple(labels)


# ---------------------------------------------------------------------------
# Gorilla XOR chunk decoding (mirrors Prometheus tsdb/chunkenc/xor.go)
# ---------------------------------------------------------------------------


class _BitReader:
    """MSB-first bit reader over an immutable bytes object.

    Mirrors chunkenc.bstreamReader: bits are consumed from the most-significant
    bit of each byte toward the least-significant.  Byte-aligned protobuf
    varints interleave correctly with the partial-bit state because
    ``read_byte`` is defined in terms of the same bit positions.
    """

    __slots__ = ("data", "base", "bit_pos", "bit_end")

    def __init__(self, data: bytes, start_bit: int = 0) -> None:
        self.data = data
        self.base = start_bit
        # Positions are relative to start_bit so EOF/padding detection is
        # independent of any header bytes preceding the bit stream.
        self.bit_pos = 0
        self.bit_end = len(data) * 8 - start_bit

    def read_bit(self) -> int:
        pos = self.bit_pos
        if pos >= self.bit_end:
            raise EOFError
        self.bit_pos = pos + 1
        absolute = self.base + pos
        return (self.data[absolute >> 3] >> (7 - (absolute & 7))) & 1

    def read_bits(self, count: int) -> int:
        if count == 0:
            return 0
        end = self.bit_pos + count
        if end > self.bit_end:
            raise EOFError
        value = 0
        pos = self.bit_pos
        data = self.data
        base = self.base
        while pos < end:
            absolute = base + pos
            byte_index = absolute >> 3
            bit_index = absolute & 7
            available = 8 - bit_index
            take = min(available, end - pos)
            chunk = (data[byte_index] >> (available - take)) & ((1 << take) - 1)
            value = (value << take) | chunk
            pos += take
        self.bit_pos = end
        return value

    def read_byte(self) -> int:
        return self.read_bits(8)

    def read_uvarint(self) -> int:
        # binary.ReadUvarint over the bit stream: byte-aligned base-128 varint.
        result = 0
        shift = 0
        while True:
            byte = self.read_byte()
            if shift >= 64:
                raise _FrameError("unsigned varint overflow in XOR block")
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7

    def read_varint(self) -> int:
        # binary.ReadVarint: one unsigned varint holding a zig-zag encoding.
        unsigned = self.read_uvarint()
        value = unsigned >> 1
        if unsigned & 1:
            value = ~value
        return value


def _sign_extend(value: int, bits: int) -> int:
    sign_bit = 1 << (bits - 1)
    value &= (1 << bits) - 1
    return value - (1 << bits) if value & sign_bit else value


def _xor_read(
    reader: "_BitReader",
    value_bits: int,
    leading: int,
    trailing: int,
) -> Tuple[int, int, int]:
    """Mirror chunkenc.xorRead; return (new_value_bits, leading, trailing)."""

    if reader.read_bit() == 0:
        # Value is unchanged.
        return value_bits, leading, trailing

    if reader.read_bit() == 0:
        # Reuse the stored leading/trailing window.
        significant = 64 - leading - trailing
        middle = reader.read_bits(significant)
        return value_bits ^ (middle << trailing), leading, trailing

    new_leading = reader.read_bits(5)
    significant = reader.read_bits(6)
    if significant == 0:
        # Encoder overflow case: 64 significant bits could not fit 6 bits.
        significant = 64
    new_trailing = 64 - new_leading - significant
    middle = reader.read_bits(significant)
    value_bits ^= middle << new_trailing
    return value_bits, new_leading, new_trailing


def _decode_xor_chunk(
    data: bytes,
    min_time: int,
    max_time: int,
    chunk_index: int,
) -> List[Tuple[int, int]]:
    """Decode one Prometheus XOR chunk into ``(timestamp_ms, value_bits)``.

    ``data`` is the raw ``Chunk.data`` payload: a 2-byte big-endian sample
    count followed by the Gorilla bit stream, as produced by
    ``XORChunk.Bytes()``.
    """

    if len(data) < 2:
        raise _FrameError(
            f"chunk {chunk_index}: incomplete XOR block header "
            f"({len(data)} bytes, need 2)"
        )
    declared_samples = (data[0] << 8) | data[1]
    if declared_samples == 0:
        return []

    reader = _BitReader(data, start_bit=16)
    samples: List[Tuple[int, int]] = []

    def check_range(ts: int) -> None:
        if ts < min_time or ts > max_time:
            raise _FrameError(
                f"chunk {chunk_index}: sample timestamp {ts} falls outside "
                f"declared range [{min_time}, {max_time}]"
            )

    try:
        # First sample: signed varint timestamp, then 64 raw value bits.
        timestamp = reader.read_varint()
        value_bits = reader.read_bits(64)
    except EOFError as exc:
        raise _FrameError(
            f"chunk {chunk_index}: truncated XOR block before first sample"
        ) from exc
    check_range(timestamp)
    samples.append((timestamp, value_bits))

    leading = 0xFF
    trailing = 0
    timestamp_delta = 0

    for sample_number in range(1, declared_samples):
        try:
            if sample_number == 1:
                # Second sample: an unsigned varint delta and an XOR value.
                timestamp_delta = reader.read_uvarint()
                timestamp += timestamp_delta
                value_bits, leading, trailing = _xor_read(
                    reader, value_bits, leading, trailing
                )
            else:
                # Later samples: a delta-of-delta header built from up to four
                # leading-one bits, then an XOR value.
                header = 0
                for _ in range(4):
                    header <<= 1
                    bit = reader.read_bit()
                    header |= bit
                    if bit == 0:
                        break

                dod_size = 0
                dod = 0
                if header == 0b0:
                    dod_size = 0
                elif header == 0b10:
                    dod_size = 14
                elif header == 0b110:
                    dod_size = 17
                elif header == 0b1110:
                    dod_size = 20
                elif header == 0b1111:
                    dod_size = 64
                else:
                    raise _FrameError(
                        f"chunk {chunk_index}: invalid delta-of-delta header "
                        f"{header:04b}"
                    )

                if dod_size:
                    raw = reader.read_bits(dod_size)
                    if dod_size != 64 and raw > 1 << (dod_size - 1):
                        raw -= 1 << dod_size
                    elif dod_size == 64:
                        raw = _sign_extend(raw, 64)
                    dod = raw
                    timestamp_delta = (timestamp_delta + dod) & ((1 << 64) - 1)
                timestamp += _sign_extend(timestamp_delta, 64)
                value_bits, leading, trailing = _xor_read(
                    reader, value_bits, leading, trailing
                )

            if timestamp <= (samples[-1][0] if samples else timestamp):
                raise _FrameError(
                    f"chunk {chunk_index}: non-increasing timestamp {timestamp}"
                )
            check_range(timestamp)
            samples.append((timestamp, value_bits))
        except EOFError as exc:
            raise _FrameError(
                f"chunk {chunk_index}: truncated XOR block before sample "
                f"{sample_number + 1} of {declared_samples}"
            ) from exc

    # All declared samples were produced; any trailing bits are byte-alignment
    # padding and must be zero.
    remaining = reader.bit_end - reader.bit_pos
    if remaining:
        try:
            padding = reader.read_bits(remaining)
        except EOFError as exc:
            raise _FrameError(
                f"chunk {chunk_index}: truncated XOR block padding"
            ) from exc
        if padding != 0:
            raise _FrameError(
                f"chunk {chunk_index}: corrupt XOR block, non-zero padding bits"
            )
    return samples


# ---------------------------------------------------------------------------
# Frame message parsing
# ---------------------------------------------------------------------------


def _parse_frame(
    body: bytes,
) -> Tuple[int, List[Tuple[bytes, Tuple[Tuple[str, str], ...], List[Tuple[int, int]]]]]:
    """Parse one bounded ChunkedReadResponse frame body.

    Raises :class:`_FrameError` for any invalid content; nothing parsed here is
    merged into global state until the whole frame succeeds.
    """

    query_index = 0
    frame_series: List[
        Tuple[bytes, Tuple[Tuple[str, str], ...], List[Tuple[int, int]]]
    ] = []

    for field_number, wire_type, raw in _field_scan(body, 0, len(body)):
        if field_number == _F_QSR_SERIES:
            if wire_type != _WIRE_LEN:
                raise _FrameError("chunked_series field has unexpected wire type")
            label_pairs: List[Tuple[bytes, bytes]] = []
            chunked_samples: List[Tuple[int, int]] = []
            chunk_index = 0
            for s_field, s_wire, s_raw in _field_scan(raw, 0, len(raw)):
                if s_field == _F_SERIES_LABELS:
                    if s_wire != _WIRE_LEN:
                        raise _FrameError("labels field has unexpected wire type")
                    label_pairs.append(_parse_label(s_raw))
                elif s_field == _F_SERIES_CHUNKS:
                    if s_wire != _WIRE_LEN:
                        raise _FrameError("chunks field has unexpected wire type")
                    min_time, max_time, data, chunk_type = _parse_chunk(s_raw)
                    if chunk_type == _ENC_NATIVE_HISTOGRAM:
                        raise _FrameError(
                            f"chunk {chunk_index}: native histogram blocks are "
                            "not supported by this read-back entry"
                        )
                    if chunk_type == _ENC_FLOAT_HISTOGRAM:
                        raise _FrameError(
                            f"chunk {chunk_index}: float histogram blocks are "
                            "not supported by this read-back entry"
                        )
                    if chunk_type != _ENC_XOR:
                        raise _FrameError(
                            f"chunk {chunk_index}: unknown chunk encoding {chunk_type}"
                        )
                    chunked_samples.extend(
                        _decode_xor_chunk(data, min_time, max_time, chunk_index)
                    )
                    chunk_index += 1
                # unknown series fields are skipped.
            canonical, labels = _canonicalize(label_pairs)
            frame_series.append((canonical, labels, chunked_samples))
        elif field_number == _F_QSR_QUERY_INDEX:
            if wire_type != _WIRE_VARINT:
                raise _FrameError("query_index field has unexpected wire type")
            query_index = _signed_int64(raw)
        # field 3 (accepted) and any unknown fields are intentionally skipped.
    return query_index, frame_series


# ---------------------------------------------------------------------------
# Frame framing over arbitrary forward-only streams
# ---------------------------------------------------------------------------


def _read_exact(stream: Any, size: int) -> bytes:
    chunks: List[bytes] = []
    remaining = size
    while remaining:
        chunk = stream.read(remaining)
        if not chunk:
            break
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise _TapeError("stream.read() returned a non-binary object")
        chunks.append(bytes(chunk))
        remaining -= len(chunk)
    return b"".join(chunks)


def _read_length_varint(stream: Any, frame_offset: int) -> int:
    result = 0
    for index in range(10):
        byte_chunk = _read_exact(stream, 1)
        if not byte_chunk:
            if index == 0:
                raise EOFError
            raise _TapeError(
                f"frame length varint truncated at byte offset "
                f"{frame_offset + index}"
            )
        byte = byte_chunk[0]
        if index == 9 and (byte & 0x80):
            raise _TapeError(
                f"illegal frame length field at byte offset {frame_offset}: "
                "varint longer than 10 bytes"
            )
        result |= (byte & 0x7F) << (7 * index)
        if not byte & 0x80:
            return result
    raise _TapeError(
        f"illegal frame length field at byte offset {frame_offset}: overflow"
    )


def _varint_size(value: int) -> int:
    size = 1
    while value > 0x7F:
        value >>= 7
        size += 1
    return size


# ---------------------------------------------------------------------------
# Per-series trusted sample state
# ---------------------------------------------------------------------------


class _SeriesState:
    """Compact, timestamp-ordered store for one (query, label set) series."""

    __slots__ = ("timestamps", "value_bits", "conflicts")

    def __init__(self) -> None:
        self.timestamps: array = array("q")
        self.value_bits: array = array("Q")
        self.conflicts: set[int] = set()

    def add(self, timestamp: int, bits: int) -> bool:
        """Return True if a fresh conflict was created at this timestamp."""

        if timestamp in self.conflicts:
            return False
        position = bisect_left(self.timestamps, timestamp)
        if position < len(self.timestamps) and self.timestamps[position] == timestamp:
            if self.value_bits[position] == bits:
                return False  # bit-identical duplicate: deliver once.
            del self.timestamps[position]
            del self.value_bits[position]
            self.conflicts.add(timestamp)
            return True
        self.timestamps.insert(position, timestamp)
        self.value_bits.insert(position, bits)
        return False


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


def read_streamed_xor_chunks(
    source: Union[bytes, bytearray, memoryview, Any],
    *,
    max_frame_body_size: int = MAX_FRAME_BODY_SIZE,
) -> Iterator[ReadbackEvent]:
    """Read back one STREAMED_XOR_CHUNKS response body.

    ``source`` is the response body with HTTP transport framing removed.  It
    may be a bytes-like object or any forward-only binary stream; individual
    ``read()`` calls may return arbitrarily few bytes.

    Yields :class:`ReadbackEvent` objects.  Frame and tape diagnostics are
    reported as events rather than raised exceptions; a bad tape cannot crash
    the consumer or affect the next call because no state is shared between
    invocations.
    """

    if isinstance(source, (bytes, bytearray, memoryview)):
        stream: Any = io.BytesIO(bytes(source))
    elif hasattr(source, "read"):
        stream = source
    else:
        raise TypeError("source must be bytes-like or a binary stream")

    # Key is (query_index, canonical label blob); value holds the trusted
    # samples in compact typed arrays so a multi-million-sample tape stays
    # within a small, bounded resident footprint.
    series: Dict[Tuple[int, bytes], _SeriesState] = {}
    label_cache: Dict[bytes, Tuple[Tuple[str, str], ...]] = {}
    frame_index = 0
    body_offset = 0

    while True:
        frame_offset = body_offset
        try:
            frame_length = _read_length_varint(stream, frame_offset)
        except EOFError:
            break  # clean end of tape.
        except _TapeError as exc:
            yield TapeDiagnostic(frame_offset, str(exc))
            break
        body_offset += _varint_size(frame_length)

        if frame_length > max_frame_body_size:
            yield TapeDiagnostic(
                frame_offset,
                f"frame body of {frame_length} bytes exceeds the "
                f"{max_frame_body_size} byte limit",
            )
            break

        body = _read_exact(stream, frame_length)
        body_offset += len(body)
        if len(body) < frame_length:
            yield TapeDiagnostic(
                frame_offset,
                f"tape truncated inside frame: header declares "
                f"{frame_length} body bytes, only {len(body)} present",
            )
            break

        frame_index += 1
        try:
            query_index, frame_series = _parse_frame(body)
        except _FrameError as exc:
            # Complete frame boundary: discard only this frame and keep going.
            yield FrameDiagnostic(frame_index - 1, frame_offset, str(exc))
            continue

        # The whole frame verified: merge it into the per-series state.
        for canonical, labels, samples in frame_series:
            label_cache.setdefault(canonical, labels)
            key = (query_index, canonical)
            state = series.get(key)
            if state is None:
                state = _SeriesState()
                series[key] = state
            for timestamp, bits in samples:
                if state.add(timestamp, bits):
                    yield ConflictDiagnostic(
                        query_index, label_cache[canonical], timestamp
                    )

    # Trusted samples are delivered only after the readable tape is exhausted,
    # so each series can be emitted in increasing timestamp order even when
    # chunks overlap or the series spans many frames.
    for query_index, canonical in sorted(series.keys()):
        state = series[(query_index, canonical)]
        labels = label_cache[canonical]
        for timestamp, bits in zip(state.timestamps, state.value_bits):
            (value,) = struct.unpack("<d", struct.pack("<Q", bits))
            yield ReadbackSample(query_index, labels, timestamp, value, bits)
