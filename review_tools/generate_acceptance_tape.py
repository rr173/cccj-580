"""Build the acceptance STREAMED_XOR_CHUNKS tape and its ground truth.

Layout (see review task requirements):
* >= 24 MiB body, >= 2,000,000 distinct legal samples;
* long series whose chunks span many frames;
* chunks whose time ranges overlap, including bit-identical duplicates and one
  genuine value conflict;
* two query indices that must stay separated;
* one frame whose outer framing is valid but whose inner XOR block is
  truncated, followed by further legal frames.
"""

from __future__ import annotations

import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tape_codec import (  # noqa: E402
    STALE_NAN_BITS,
    chunks_for_samples,
    encode_chunk,
    encode_frame,
    encode_series,
    encode_xor_chunk,
    frame_stream,
    make_series_samples,
)

OUT_DIR = "/workspace/tapes_data"
TAPE_PATH = os.path.join(OUT_DIR, "acceptance.bin")
TRUTH_PATH = os.path.join(OUT_DIR, "acceptance_truth.json")

SERIES_COUNT = 8
SAMPLES_PER_SERIES = 295_000          # 2,360,000 base samples (>= 2,000,000)
CHUNK_SIZE = 120
CHUNKS_PER_FRAME = 3
OVERLAP_SERIES = 2                    # these series get overlapping chunks
RNG_SEED = 20261212


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    rng = random.Random(RNG_SEED)

    all_series = []
    total_samples = 0
    for series_index in range(SERIES_COUNT):
        labels = (
            ("__name__", "probe_latency_seconds"),
            ("instance", f"host-{series_index:02d}.example.test"),
            ("zone", "a" if series_index % 2 == 0 else "b"),
        )
        samples = make_series_samples(labels, SAMPLES_PER_SERIES, rng)
        chunks = chunks_for_samples(samples, CHUNK_SIZE)
        all_series.append((labels, samples, chunks))
        total_samples += len(samples)

    # A second query with one small series to prove query-index separation.
    second_labels = (("__name__", "probe_latency_seconds"), ("instance", "host-other"))
    second_samples = make_series_samples(second_labels, 5_000, random.Random(7))
    second_chunks = chunks_for_samples(second_samples, CHUNK_SIZE)
    all_series.append((second_labels, second_samples, second_chunks))
    total_samples += len(second_samples)

    # Overlapping chunks: repeat an earlier chunk verbatim (bit-identical
    # duplicate) for two series, and add one genuine conflicting value.
    overlap_duplicate_ts = {}
    conflict_ts = {}
    for series_index in range(OVERLAP_SERIES):
        labels, samples, chunks = all_series[series_index]
        duplicate_chunk = chunks[3]
        chunks.insert(5, duplicate_chunk)
        overlap_duplicate_ts[series_index] = samples[CHUNK_SIZE * 3][0]

        # Build a conflicting chunk overlapping chunk 7's time range but with
        # a different value at one timestamp.
        start = 7 * CHUNK_SIZE
        part = samples[start:start + CHUNK_SIZE]
        conflict_timestamp = part[5][0]
        conflict_ts[series_index] = conflict_timestamp
        altered = [(ts, value + 1.5 if ts == conflict_timestamp else value)
                   for ts, value in part]
        conflict_data = encode_xor_chunk(altered)
        chunks.insert(9, encode_chunk(altered[0][0], altered[-1][0], conflict_data))

    # Interleave series chunks across frames so every long series spans many
    # frames.  Round-robin one chunk per series per frame.
    cursors = [0] * len(all_series)
    frames = []
    frame_ordinal = 0

    while True:
        frame_series_messages = []
        finished = True
        for series_index, (labels, _samples, chunks) in enumerate(all_series):
            if cursors[series_index] >= len(chunks):
                continue
            finished = False
            take = min(CHUNKS_PER_FRAME, len(chunks) - cursors[series_index])
            query_index = 1 if series_index == SERIES_COUNT else 0
            message = encode_series(
                labels, chunks[cursors[series_index]:cursors[series_index] + take]
            )
            frame_series_messages.append((query_index, message))
            cursors[series_index] += take
        if not frame_series_messages:
            break
        query_zero = [m for q, m in frame_series_messages if q == 0]
        query_one = [m for q, m in frame_series_messages if q == 1]
        if query_zero:
            frames.append(encode_frame(0, query_zero))
            frame_ordinal += 1
        if query_one:
            frames.append(encode_frame(1, query_one))
            frame_ordinal += 1

    # Build one frame whose outer framing is valid but whose inner XOR block is
    # truncated: the chunk's 2-byte length header still advertises the full
    # payload while the data bytes are cut short.  Insert it with legal frames
    # both before and after so recovery can be verified.
    corrupt_labels = (("__name__", "probe_latency_seconds"), ("instance", "corrupt-00"))
    corrupt_samples = make_series_samples(corrupt_labels, 60, random.Random(99))
    full_data = encode_xor_chunk(corrupt_samples)
    # Keep the 2-byte sample-count header but cut the Gorilla bit stream; the
    # declared sample count can no longer be fully decoded.
    truncated_data = full_data[:-40]
    corrupt_chunk = encode_chunk(
        corrupt_samples[0][0], corrupt_samples[-1][0], truncated_data
    )
    corrupt_frame = encode_frame(0, [encode_series(corrupt_labels, [corrupt_chunk])])

    corrupted_frame_ordinal = min(12, len(frames) - 1)
    frames.insert(corrupted_frame_ordinal, corrupt_frame)
    legal_frames_after_corrupt = len(frames) - corrupted_frame_ordinal - 1

    tape = frame_stream(frames)
    with open(TAPE_PATH, "wb") as handle:
        handle.write(tape)

    truth = {
        "tape_path": TAPE_PATH,
        "body_bytes": len(tape),
        "frame_count": len(frames),
        "total_generated_samples": total_samples,
        "corrupted_frame_ordinal": corrupted_frame_ordinal,
        "legal_frames_after_corrupt": legal_frames_after_corrupt,
        "overlap_series": [
            {
                "series_index": index,
                "duplicate_timestamp": overlap_duplicate_ts[index],
                "conflict_timestamp": conflict_ts[index],
            }
            for index in range(OVERLAP_SERIES)
        ],
        "second_query_index": 1,
        "special_bits": {
            "stale_nan": STALE_NAN_BITS,
            "negative_zero": 0x8000000000000000,
            "payload_nan": 0x7FF80000000000AB,
        },
        "series": [
            {
                "labels": list(labels),
                "sample_count": len(samples),
                "first_ts": samples[0][0],
                "last_ts": samples[-1][0],
                "query_index": 1 if index == SERIES_COUNT else 0,
            }
            for index, (labels, samples, _chunks) in enumerate(all_series)
        ],
    }
    with open(TRUTH_PATH, "w", encoding="utf-8") as handle:
        json.dump(truth, handle, indent=2)

    print(f"wrote {TAPE_PATH}: {len(tape):,} bytes, {len(frames)} frames")
    print(f"wrote {TRUTH_PATH}")
    print(f"corrupted frame ordinal: {corrupted_frame_ordinal}, "
          f"legal frames after it: {legal_frames_after_corrupt}")



if __name__ == "__main__":
    main()
