"""SplitMix64 PRNG.

``random.Random`` is not specified to produce the same stream across Python
versions, and ``hash()`` of a string is salted per process. A simulation that
must be bit-for-bit reproducible uses neither: this generator is a handful of
integer operations whose output is fixed forever.
"""

from __future__ import annotations

_MASK = (1 << 64) - 1
_FNV_OFFSET = 0xCBF29CE484222325
_FNV_PRIME = 0x100000001B3


def _fnv1a64(data: bytes) -> int:
    h = _FNV_OFFSET
    for b in data:
        h = ((h ^ b) * _FNV_PRIME) & _MASK
    return h


class Rng:
    def __init__(self, seed: int) -> None:
        self.seed = seed & _MASK
        self.state = self.seed

    def next_u64(self) -> int:
        self.state = (self.state + 0x9E3779B97F4A7C15) & _MASK
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & _MASK
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & _MASK
        return z ^ (z >> 31)

    def below(self, n: int) -> int:
        """Uniform-ish integer in [0, n). Modulo bias is ~n/2**64, negligible."""
        if n <= 0:
            raise ValueError("n must be positive")
        return self.next_u64() % n

    def between(self, lo: int, hi: int) -> int:
        """Integer in [lo, hi] inclusive."""
        return lo + self.below(hi - lo + 1)

    def child(self, label: str) -> "Rng":
        """Independent stream for ``label``; adding a consumer elsewhere
        never perturbs the streams of existing ones."""
        return Rng(_fnv1a64(f"{self.seed}:{label}".encode()))
