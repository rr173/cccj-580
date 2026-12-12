"""Unit tests for the STREAMED_XOR_CHUNKS read-back entry point.

Run with: python3 -I /workspace/review_tools/test_remote_read.py
"""

from __future__ import annotations

import io
import math
import os
import random
import struct
import sys
import unittest

sys.path.insert(0, "/workspace")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from prometheus_client.remote_read import (  # noqa: E402
    ConflictDiagnostic,
    FrameDiagnostic,
    MAX_FRAME_BODY_SIZE,
    ReadbackSample,
    TapeDiagnostic,
    read_streamed_xor_chunks,
)
from tape_codec import (  # noqa: E402
    NEG_ZERO_BITS,
    PAYLOAD_NAN_BITS,
    STALE_NAN_BITS,
    bits_to_float,
    chunks_for_samples,
    encode_chunk,
    encode_frame,
    encode_series,
    encode_xor_chunk,
    frame_stream,
)


def _len_field_bytes(field: int, payload: bytes) -> bytes:
    from tape_codec import _tag, _varint

    return _tag(field, 2) + _varint(len(payload)) + payload


def bits(value: float) -> int:
    return struct.unpack("<Q", struct.pack("<d", value))[0]


def collect(source):
    events = list(read_streamed_xor_chunks(source))
    return (
        [e for e in events if isinstance(e, ReadbackSample)],
        [e for e in events if isinstance(e, FrameDiagnostic)],
        [e for e in events if isinstance(e, TapeDiagnostic)],
        [e for e in events if isinstance(e, ConflictDiagnostic)],
    )


class ChoppingStream:
    """Forward-only stream whose read() returns arbitrary small chunks."""

    def __init__(self, data: bytes, sizes):
        self._buf = io.BytesIO(data)
        self._sizes = list(sizes)
        self._i = 0

    def read(self, size: int = -1) -> bytes:
        if self._i < len(self._sizes):
            wanted = self._sizes[self._i]
            self._i += 1
        else:
            wanted = 7
        return self._buf.read(min(size, wanted) if size >= 0 else wanted)


def build_tape(series_specs, query_index=0, chunk_size=5):
    messages = []
    expected = {}
    for name, samples in series_specs:
        labels = (("__name__", "metric"), ("job", name))
        chunks = chunks_for_samples(samples, chunk_size)
        messages.append(encode_series(labels, chunks))
        expected[(query_index, labels)] = samples
    return encode_frame(query_index, messages), expected


class RemoteReadTests(unittest.TestCase):
    def test_basic_roundtrip_with_choppy_stream(self):
        rng = random.Random(1)
        samples_a = [(1_000 + i * 1000, rng.uniform(-100, 100)) for i in range(37)]
        samples_b = [(5_000 + i * 250, float(i) * 0.5) for i in range(23)]
        frame, expected = build_tape(
            [("alpha", samples_a), ("beta", samples_b)], chunk_size=7
        )
        tape = frame_stream([frame, frame])
        samples, frame_errors, tape_errors, conflicts = collect(
            ChoppingStream(tape, [1, 2, 3, 5, 11, 1])
        )
        self.assertFalse(frame_errors)
        self.assertFalse(tape_errors)
        self.assertFalse(conflicts)
        by_series = {}
        for event in samples:
            key = (event.query_index, event.labels)
            by_series.setdefault(key, []).append(
                (event.timestamp_ms, event.value_bits)
            )
        self.assertEqual(set(by_series), set(expected))
        for key, want in expected.items():
            got = by_series[key]
            self.assertEqual(
                got,
                sorted(((ts, bits(v)) for ts, v in want), key=lambda item: item[0]),
            )

    def test_special_floats_keep_bit_patterns(self):
        special = [
            (10, bits_to_float(NEG_ZERO_BITS)),
            (20, bits_to_float(STALE_NAN_BITS)),
            (30, bits_to_float(PAYLOAD_NAN_BITS)),
            (40, float("inf")),
            (50, float("-inf")),
            (60, -0.0),
            (70, 0.0),
        ]
        labels = (("__name__", "m"),)
        chunk = encode_chunk(10, 70, encode_xor_chunk(special))
        frame = encode_frame(0, [encode_series(labels, [chunk])])
        samples, _, _, _ = collect(frame)
        got = {event.timestamp_ms: event for event in samples}
        self.assertEqual(got[10].value_bits, NEG_ZERO_BITS)
        self.assertEqual(math.copysign(1, got[10].value), -1)
        self.assertEqual(got[20].value_bits, STALE_NAN_BITS)
        self.assertEqual(got[30].value_bits, PAYLOAD_NAN_BITS)
        self.assertTrue(math.isnan(got[20].value) and math.isnan(got[30].value))
        self.assertEqual(got[40].value, float("inf"))
        self.assertEqual(got[50].value, float("-inf"))
        self.assertEqual(got[60].value_bits, NEG_ZERO_BITS)
        self.assertEqual(got[70].value_bits, 0)

    def test_query_indices_are_separated(self):
        labels = (("__name__", "m"), ("host", "x"))
        samples = [(i * 1000, 1.5) for i in range(10)]
        chunk = encode_chunk(0, 9000, encode_xor_chunk(samples))
        series_msg = encode_series(labels, [chunk])
        tape = frame_stream(
            [encode_frame(0, [series_msg]), encode_frame(4, [series_msg])]
        )
        samples_out, _, _, _ = collect(tape)
        self.assertEqual({event.query_index for event in samples_out}, {0, 4})
        self.assertEqual(len(samples_out), 20)
        self.assertTrue(all(event.labels == labels for event in samples_out))

    def test_conflict_is_reported_and_neither_value_trusted(self):
        labels = (("__name__", "m"),)
        samples = [(i * 1000, float(i)) for i in range(6)]
        chunk_a = encode_chunk(0, 5000, encode_xor_chunk(samples))
        altered = [
            (ts, value + 100.0 if ts == 3000 else value) for ts, value in samples
        ]
        chunk_b = encode_chunk(0, 5000, encode_xor_chunk(altered))
        frame = encode_frame(
            0,
            [encode_series(labels, [chunk_a]), encode_series(labels, [chunk_b])],
        )
        samples_out, _, _, conflicts = collect(frame)
        self.assertEqual(len(conflicts), 1)
        conflict = conflicts[0]
        self.assertEqual(conflict.timestamp_ms, 3000)
        self.assertEqual(conflict.query_index, 0)
        self.assertEqual(conflict.labels, labels)
        delivered_ts = [event.timestamp_ms for event in samples_out]
        self.assertNotIn(3000, delivered_ts)
        self.assertEqual(delivered_ts, [0, 1000, 2000, 4000, 5000])
        frame2 = encode_frame(0, [encode_series(labels, [chunk_b])])
        _, _, _, conflicts2 = collect(frame_stream([frame, frame2]))
        self.assertEqual(len(conflicts2), 1)

    def test_bit_identical_duplicate_delivered_once(self):
        labels = (("__name__", "m"),)
        samples = [(i * 1000, float(i)) for i in range(4)]
        chunk = encode_chunk(0, 3000, encode_xor_chunk(samples))
        frame = encode_frame(
            0,
            [encode_series(labels, [chunk]), encode_series(labels, [chunk])],
        )
        samples_out, _, _, conflicts = collect(frame)
        self.assertFalse(conflicts)
        self.assertEqual(
            [event.timestamp_ms for event in samples_out], [0, 1000, 2000, 3000]
        )

    def test_bad_frame_does_not_block_later_frames(self):
        labels = (("__name__", "m"),)
        good_samples = [(i * 1000, float(i)) for i in range(4)]
        good_chunk = encode_chunk(
            0, 3000, encode_xor_chunk(good_samples)
        )
        good_frame = encode_frame(0, [encode_series(labels, [good_chunk])])

        truncated_data = encode_xor_chunk(good_samples)[:-5]
        bad_chunk = encode_chunk(0, 3000, truncated_data)
        bad_frame = encode_frame(0, [encode_series(labels, [bad_chunk])])

        bogus_body = bytes([(1 << 3) | 2, 0xFF, 0x7F])
        bogus_frame = bytes([len(bogus_body)]) + bogus_body

        tape = frame_stream([good_frame, bad_frame, bogus_frame, good_frame])
        samples_out, frame_errors, tape_errors, _ = collect(tape)
        self.assertFalse(tape_errors)
        self.assertEqual(len(frame_errors), 2)
        self.assertTrue(all(e.reason for e in frame_errors))
        self.assertEqual(frame_errors[0].offset, len(good_frame))
        self.assertEqual(
            [event.timestamp_ms for event in samples_out], [0, 1000, 2000, 3000]
        )

    def test_timestamp_outside_declared_range_rejects_frame(self):
        labels = (("__name__", "m"),)
        samples = [(i * 1000, float(i)) for i in range(4)]
        data = encode_xor_chunk(samples)
        chunk = encode_chunk(0, 2000, data)
        frame = encode_frame(0, [encode_series(labels, [chunk])])
        samples_out, frame_errors, _, _ = collect(frame)
        self.assertFalse(samples_out)
        self.assertEqual(len(frame_errors), 1)
        self.assertIn("outside", frame_errors[0].reason)

    def test_tape_truncation_inside_frame_is_terminal(self):
        labels = (("__name__", "m"),)
        samples = [(i * 1000, float(i)) for i in range(4)]
        good = encode_frame(
            0,
            [encode_series(labels, [
                encode_chunk(0, 3000, encode_xor_chunk(samples))
            ])],
        )
        frame = encode_frame(
            0,
            [encode_series(labels, [
                encode_chunk(0, 3000, encode_xor_chunk(samples))
            ])],
        )
        truncated = frame[:-4]
        samples_out, frame_errors, tape_errors, _ = collect(good + truncated)
        self.assertFalse(frame_errors)
        self.assertEqual(len(tape_errors), 1)
        self.assertIn("truncated inside frame", tape_errors[0].reason)
        self.assertEqual(tape_errors[0].offset, len(good))
        self.assertEqual(len(samples_out), 4)

    def test_oversized_frame_is_terminal(self):
        from tape_codec import _varint as frame_varint

        labels = (("__name__", "m"),)
        frame = encode_frame(0, [encode_series(labels, [])])
        # A length that exceeds the 2 MiB cap; detection happens before the
        # (absent) body is read, so this must be an oversize tape diagnostic
        # rather than a truncation one.
        oversized = frame_varint(MAX_FRAME_BODY_SIZE + 1)
        samples_out, _, tape_errors, _ = collect(frame + oversized)
        self.assertEqual(len(tape_errors), 1)
        self.assertIn("exceeds", tape_errors[0].reason)

    def test_illegal_length_varint_is_terminal(self):
        _, _, tape_errors, _ = collect(bytes([0xFF] * 10))
        self.assertEqual(len(tape_errors), 1)
        self.assertEqual(tape_errors[0].offset, 0)

    def test_bad_tape_does_not_affect_next_read(self):
        list(read_streamed_xor_chunks(b"\xff\xff\xff"))
        labels = (("__name__", "m"),)
        samples = [(i, float(i)) for i in range(3)]
        good = encode_frame(
            0,
            [encode_series(labels, [
                encode_chunk(0, 2, encode_xor_chunk(samples))
            ])],
        )
        samples_out, frame_errors, tape_errors, _ = collect(good)
        self.assertFalse(frame_errors and tape_errors)
        self.assertEqual(len(samples_out), 3)

    def test_histogram_chunk_rejected(self):
        labels = (("__name__", "m"),)
        samples = [(i, float(i)) for i in range(3)]
        data = encode_xor_chunk(samples)
        chunk = encode_chunk(0, 2, data, chunk_type=1)
        frame = encode_frame(0, [encode_series(labels, [chunk])])
        samples_out, frame_errors, _, _ = collect(frame)
        self.assertFalse(samples_out)
        self.assertIn("histogram", frame_errors[0].reason)

    def test_samples_delivered_in_timestamp_order_with_overlap(self):
        labels = (("__name__", "m"),)
        # Two independently encoded chunks whose time ranges overlap.  At the
        # shared timestamps the value bit pattern is identical so there is no
        # conflict; the union must still be delivered in increasing order.
        first = [(100 + i * 10, float(i)) for i in range(5)]
        # Overlaps first on 120/130/140 with the same values, then extends it.
        second = [(120 + i * 10, float(2 + i)) for i in range(5)]
        chunk_first = encode_chunk(100, 140, encode_xor_chunk(first))
        chunk_second = encode_chunk(120, 160, encode_xor_chunk(second))
        tape = frame_stream([
            encode_frame(0, [encode_series(labels, [chunk_second])]),
            encode_frame(0, [encode_series(labels, [chunk_first])]),
        ])
        samples_out, _, _, conflicts = collect(tape)
        timestamps = [event.timestamp_ms for event in samples_out]
        self.assertEqual(timestamps, sorted(timestamps))
        self.assertEqual(timestamps, [100, 110, 120, 130, 140, 150, 160])
        self.assertFalse(conflicts)

    def test_empty_tape_yields_nothing(self):
        self.assertEqual(collect(b""), ([], [], [], []))

    def test_non_utf8_label_rejects_frame(self):
        from tape_codec import _varint as frame_varint, _tag, _len_field

        labels = (("__name__", "m"),)
        samples = [(0, 1.0)]
        good = encode_frame(
            0,
            [encode_series(labels, [
                encode_chunk(0, 0, encode_xor_chunk(samples))
            ])],
        )
        # Label with an invalid UTF-8 name but otherwise valid protobuf.
        # Nesting: frame field1 (series) -> series field1 (label) -> label.
        bad_name = b"\xff\xfe"
        label_submsg = _len_field_bytes(1, bad_name)
        series_msg = _len_field_bytes(1, label_submsg)
        frame_body = _len_field_bytes(1, series_msg)
        from tape_codec import _varint as frame_varint
        bad_frame = frame_varint(len(frame_body)) + frame_body
        samples_out, frame_errors, _, _ = collect(frame_stream([bad_frame, good]))
        self.assertEqual(len(frame_errors), 1)
        self.assertIn("UTF-8", frame_errors[0].reason)
        self.assertEqual(len(samples_out), 1)

    def test_frame_size_limit_boundary(self):
        from tape_codec import _varint as frame_varint, _tag

        # Unknown field 15 (single-byte tag), wire type 2: tag + length varint
        # + payload, sized so the whole frame body lands exactly on the cap.
        tag = _tag(15, 2)
        for length_varint_size in (2, 3):
            padding_len = MAX_FRAME_BODY_SIZE - len(tag) - length_varint_size
            if len(frame_varint(padding_len)) == length_varint_size:
                break
        body = tag + frame_varint(padding_len) + b"\x00" * padding_len
        self.assertEqual(len(body), MAX_FRAME_BODY_SIZE)
        samples_out, _, tape_errors, _ = collect(frame_varint(len(body)) + body)
        self.assertFalse(tape_errors)
        self.assertFalse(samples_out)

        one_more = body + b"\x00"
        _, _, tape_errors, _ = collect(frame_varint(len(one_more)) + one_more)
        self.assertEqual(len(tape_errors), 1)
        self.assertIn("exceeds", tape_errors[0].reason)

    def test_duplicate_label_name_rejects_frame(self):
        from tape_codec import _varint as frame_varint, encode_label

        # A series carrying two label sub-messages that share one name.
        label1 = encode_label("a", "1")
        label2 = encode_label("a", "2")
        series_msg = (
            _len_field_bytes(1, label1) + _len_field_bytes(1, label2)
        )
        frame_body = _len_field_bytes(1, series_msg)
        frame = frame_varint(len(frame_body)) + frame_body
        _, frame_errors, _, _ = collect(frame)
        self.assertEqual(len(frame_errors), 1)
        self.assertIn("duplicate label", frame_errors[0].reason)


if __name__ == "__main__":
    unittest.main(verbosity=2)
