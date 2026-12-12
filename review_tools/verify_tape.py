"""Consume a STREAMED_XOR_CHUNKS tape through the read-back entry point.

The consumer verifies every event as it arrives and discards it immediately,
so nothing is retained beyond running counters.  This is the same access
pattern the acceptance memory-budget check uses.

Usage:
    python3 -I verify_tape.py <tape.bin> <truth.json> [--choppy]
"""

from __future__ import annotations

import io
import json
import os
import sys

sys.path.insert(0, "/workspace")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from prometheus_client.remote_read import (  # noqa: E402
    ConflictDiagnostic,
    FrameDiagnostic,
    ReadbackSample,
    TapeDiagnostic,
    read_streamed_xor_chunks,
)


class ChoppyStream:
    """Forward-only stream that hands back a varying, tiny number of bytes."""

    def __init__(self, data: bytes) -> None:
        self._buf = io.BytesIO(data)
        self._n = 0

    def read(self, size: int = -1) -> bytes:
        self._n += 1
        wanted = (self._n * 7) % 13 or 1
        if size is not None and size >= 0:
            wanted = min(wanted, size)
        return self._buf.read(wanted)


def main() -> int:
    tape_path = sys.argv[1]
    truth_path = sys.argv[2]
    choppy = "--choppy" in sys.argv

    with open(tape_path, "rb") as handle:
        data = handle.read()
    with open(truth_path, encoding="utf-8") as handle:
        truth = json.load(handle)

    source = ChoppyStream(data) if choppy else io.BytesIO(data)

    sample_count = 0
    frame_diags = 0
    tape_diags = 0
    conflicts = 0
    queries_seen: set[int] = set()
    special_seen: dict[str, int] = {}
    last_ts: dict[tuple, int] = {}
    conflict_keys: set[tuple] = set()

    expected_conflict_ts = {
        entry["conflict_timestamp"] for entry in truth["overlap_series"]
    }

    for event in read_streamed_xor_chunks(source):
        if isinstance(event, ReadbackSample):
            sample_count += 1
            key = (event.query_index, event.labels)
            previous = last_ts.get(key)
            if previous is not None and event.timestamp_ms <= previous:
                print(f"FAIL: non-increasing timestamp for {key}: "
                      f"{previous} -> {event.timestamp_ms}")
                return 1
            last_ts[key] = event.timestamp_ms
            queries_seen.add(event.query_index)

            bits = event.value_bits
            for name, expected_bits in truth["special_bits"].items():
                if bits == expected_bits:
                    special_seen[name] = special_seen.get(name, 0) + 1
        elif isinstance(event, FrameDiagnostic):
            frame_diags += 1
            print(f"frame diagnostic: frame={event.frame_index} "
                  f"offset={event.offset} reason={event.reason}")
        elif isinstance(event, TapeDiagnostic):
            tape_diags += 1
            print(f"tape diagnostic: offset={event.offset} reason={event.reason}")
        elif isinstance(event, ConflictDiagnostic):
            conflicts += 1
            conflict_keys.add(
                (event.query_index, event.labels, event.timestamp_ms)
            )
            if event.timestamp_ms not in expected_conflict_ts:
                print(f"FAIL: unexpected conflict at ts {event.timestamp_ms}")
                return 1

    print("--- summary ---")
    print(f"body bytes:                 {len(data):,}")
    print(f"samples delivered:          {sample_count:,}")
    print(f"frame diagnostics:          {frame_diags}")
    print(f"tape diagnostics:           {tape_diags}")
    print(f"conflict diagnostics:       {conflicts}")
    print(f"query indices seen:         {sorted(queries_seen)}")
    print(f"special bit patterns seen:  {special_seen}")
    print(f"distinct series observed:   {len(last_ts)}")

    ok = True
    if tape_diags != 0:
        print("FAIL: unexpected tape diagnostic"); ok = False
    if frame_diags < 1:
        print("FAIL: corrupt frame was not reported"); ok = False
    if conflicts < 1:
        print("FAIL: expected conflicts were not reported"); ok = False
    if not special_seen:
        print("FAIL: no special float bit patterns observed"); ok = False
    if truth.get("second_query_index") not in queries_seen:
        print("FAIL: second query index missing"); ok = False
    if 0 not in queries_seen:
        print("FAIL: primary query index missing"); ok = False

    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
