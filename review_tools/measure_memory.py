"""Measure read-back peak RSS growth against the acceptance budget.

The baseline is taken once the interpreter is initialized but before any tape
byte is read.  The tape is then consumed through the public entry point using a
choppy forward-only stream; every event is verified and dropped immediately so
no result set is retained.  Peak RSS is read from /proc/self/status (VmHWM),
which reports the high-water mark in kilobytes for this process.

Usage:
    python3 -I measure_memory.py <tape.bin> <truth.json>
"""

from __future__ import annotations

import io
import json
import os
import resource
import sys
import time

sys.path.insert(0, "/workspace")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from prometheus_client.remote_read import (  # noqa: E402
    ConflictDiagnostic,
    FrameDiagnostic,
    ReadbackSample,
    TapeDiagnostic,
    read_streamed_xor_chunks,
)

BUDGET_MIB = 48


class ChoppyStream:
    """File-backed forward-only stream with arbitrary small read sizes.

    Reading straight from the file object means the whole body is never held at
    once; only the bytes in flight (bounded by one <= 2 MiB frame) are resident.
    """

    def __init__(self, path: str) -> None:
        self._file = open(path, "rb")  # noqa: SIM115 (closed at process end)
        self._n = 0

    def read(self, size: int = -1) -> bytes:
        self._n += 1
        wanted = (self._n * 5) % 11 or 1
        if size is not None and size >= 0:
            wanted = min(wanted, size)
        return self._file.read(wanted)


def rss_kb() -> tuple[int, int]:
    with open("/proc/self/status", encoding="ascii") as handle:
        values = {}
        for line in handle:
            if line.startswith(("VmRSS:", "VmHWM:")):
                key, rest = line.split(":", 1)
                values[key] = int(rest.strip().split()[0])
    return values["VmRSS"], values["VmHWM"]


def main() -> int:
    tape_path, truth_path = sys.argv[1], sys.argv[2]
    with open(truth_path, encoding="utf-8") as handle:
        truth = json.load(handle)
    expected_conflict_ts = {
        entry["conflict_timestamp"] for entry in truth["overlap_series"]
    }

    # Baseline: initialized, nothing read yet.  Warm imports are already done.
    base_rss, base_hwm = rss_kb()

    counters = {"sample": 0, "frame": 0, "tape": 0, "conflict": 0}
    last_ts: dict[tuple, int] = {}
    started = time.perf_counter()
    for event in read_streamed_xor_chunks(ChoppyStream(tape_path)):
        if isinstance(event, ReadbackSample):
            counters["sample"] += 1
            key = (event.query_index, event.labels)
            previous = last_ts.get(key)
            if previous is not None and event.timestamp_ms <= previous:
                print("FAIL: non-increasing timestamp")
                return 1
            last_ts[key] = event.timestamp_ms
        elif isinstance(event, FrameDiagnostic):
            counters["frame"] += 1
        elif isinstance(event, TapeDiagnostic):
            counters["tape"] += 1
        elif isinstance(event, ConflictDiagnostic):
            counters["conflict"] += 1
            if event.timestamp_ms not in expected_conflict_ts:
                print("FAIL: unexpected conflict timestamp")
                return 1
    elapsed = time.perf_counter() - started

    end_rss, end_hwm = rss_kb()
    # Peak growth attributable to reading/consuming the tape.  VmHWM is the
    # resident-set high-water mark for this whole process.
    peak_growth_kb = end_hwm - base_hwm
    peak_growth_mib = peak_growth_kb / 1024

    print("--- memory ---")
    print(f"baseline RSS / HWM:         {base_rss:,} / {base_hwm:,} KiB")
    print(f"final RSS / HWM:            {end_rss:,} / {end_hwm:,} KiB")
    print(f"peak RSS growth:            {peak_growth_mib:.2f} MiB "
          f"(budget {BUDGET_MIB} MiB)")
    print("--- consumption ---")
    print(f"samples:                    {counters['sample']:,}")
    print(f"frame / tape / conflicts:   {counters['frame']} / "
          f"{counters['tape']} / {counters['conflict']}")
    print(f"distinct series retained:   {len(last_ts)}")
    print(f"consume wall time:          {elapsed:.1f} s")

    ok = (
        peak_growth_mib <= BUDGET_MIB
        and counters["tape"] == 0
        and counters["frame"] >= 1
        and counters["conflict"] >= 1
        and counters["sample"] >= 2_000_000
    )
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
