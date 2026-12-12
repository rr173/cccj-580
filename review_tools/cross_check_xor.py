"""Independent cross-check decoder written straight from the Go control flow.

This intentionally duplicates the algorithm in a different, literal style
mirroring tsdb/chunkenc/xor.go, so agreement across thousands of random chunks
guards against a shared transcription mistake in the production decoder.
"""

from __future__ import annotations

import struct
import sys

sys.path.insert(0, "/workspace")
sys.path.insert(0, "/workspace/review_tools")

from tape_codec import encode_xor_chunk  # noqa: E402


class GoStyleReader:
    def __init__(self, blob: bytes) -> None:
        self.b = blob
        self.i = 0  # bit position

    def read_bit(self) -> int:
        byte_index = self.i >> 3
        if byte_index >= len(self.b):
            raise EOFError
        bit = (self.b[byte_index] >> (7 - (self.i & 7))) & 1
        self.i += 1
        return bit

    def read_bits(self, n: int) -> int:
        v = 0
        for _ in range(n):
            v = (v << 1) | self.read_bit()
        return v

    def read_uvarint(self) -> int:
        result = 0
        shift = 0
        while True:
            byte = self.read_bits(8)
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7

    def read_varint(self) -> int:
        ux = self.read_uvarint()
        v = ux >> 1
        if ux & 1:
            v = ~v
        return v


def go_style_decode(blob: bytes) -> list[tuple[int, int]]:
    num_total = (blob[0] << 8) | blob[1]
    r = GoStyleReader(blob)
    r.read_bits(16)  # header

    out: list[tuple[int, int]] = []
    if num_total == 0:
        return out

    leading = 0xFF
    trailing = 0
    t_delta = 0

    # numRead == 0
    t = r.read_varint()
    val = r.read_bits(64)
    out.append((t, val))

    for num_read in range(1, num_total):
        if num_read == 1:
            t_delta = r.read_uvarint()
            t += t_delta
        else:
            d = 0
            for _ in range(4):
                d <<= 1
                bit = r.read_bit()
                if bit == 0:
                    break
                d |= 1
            sz = 0
            dod = 0
            if d == 0b10:
                sz = 14
            elif d == 0b110:
                sz = 17
            elif d == 0b1110:
                sz = 20
            elif d == 0b1111:
                bits = r.read_bits(64)
                dod = bits - (1 << 64) if bits >= (1 << 63) else bits
            if sz:
                bits = r.read_bits(sz)
                if bits > (1 << (sz - 1)):
                    bits -= 1 << sz
                dod = bits
            t_delta = (t_delta + dod) & ((1 << 64) - 1)
            if t_delta >= (1 << 63):
                t_delta_signed = t_delta - (1 << 64)
            else:
                t_delta_signed = t_delta
            t += t_delta_signed

        # xorRead
        bit = r.read_bit()
        if bit != 0:
            second = r.read_bit()
            if second == 0:
                new_leading, new_trailing = leading, trailing
                mbits = 64 - new_leading - new_trailing
            else:
                new_leading = r.read_bits(5)
                mbits = r.read_bits(6)
                if mbits == 0:
                    mbits = 64
                new_trailing = 64 - new_leading - mbits
                leading, trailing = new_leading, new_trailing
            middle = r.read_bits(mbits)
            val ^= middle << new_trailing
        out.append((t, val))
    return out


def main() -> int:
    import random

    rng = random.Random(2026)
    total_chunks = 0
    for trial in range(400):
        n = rng.randint(2, 400)
        deltas = [rng.randint(1, 50_000), rng.randint(1, 50_000)]
        while len(deltas) < n - 1:
            deltas.append(max(1, deltas[-1] + rng.randint(-2000, 2000)))
        ts = [rng.randint(0, 10**12)]
        for d in deltas:
            ts.append(ts[-1] + d)
        # Mix regular doubles with random bit patterns.
        samples = []
        for i, t in enumerate(ts):
            if i % 37 == 0:
                bits = rng.getrandbits(64)
                value = struct.unpack("<d", struct.pack("<Q", bits))[0]
            else:
                value = rng.uniform(-1e12, 1e12)
            samples.append((t, value))

        blob = encode_xor_chunk(samples)
        reference = go_style_decode(blob)

        from prometheus_client.remote_read import _decode_xor_chunk

        got = _decode_xor_chunk(blob, ts[0], ts[-1], 0)
        assert got == reference, f"decoder disagreement on trial {trial}"
        # And both must equal the input (timestamps + exact value bits).
        expected_bits = [
            (t, struct.unpack("<Q", struct.pack("<d", v))[0]) for t, v in samples
        ]
        assert got == expected_bits, f"input mismatch on trial {trial}"
        total_chunks += 1
    print(f"cross-validated {total_chunks} random chunks against Go-style decoder")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
