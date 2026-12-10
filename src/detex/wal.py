"""Write-ahead log.

Frame layout (all integers big-endian)::

    +-----------+-----------+------------------------------+
    | len  (4B) | crc32(4B) | body: canonical JSON (len B) |
    +-----------+-----------+------------------------------+

``crc32`` covers the 4 length bytes plus the body. The body is
``{"s": seq, "k": kind, "p": payload}`` with ``seq`` consecutive from 1.

Opening a log scans it. A bad *final* frame (short header, short body, or CRC
mismatch ending exactly at EOF) is a torn write from a crash: it is truncated
away. A bad frame followed by more data is real corruption and raises, because
silently dropping durable records would be worse than refusing to start.

Limitation: a corrupted length field that points past EOF is
indistinguishable from a torn tail and is treated as one.
"""

from __future__ import annotations

import json
import os
import struct
import zlib
from dataclasses import dataclass
from typing import Optional

from .faults import FaultInjector
from .types import canonical

_HEADER = struct.Struct(">II")


class WALCorruption(Exception):
    pass


@dataclass(frozen=True)
class Record:
    seq: int
    kind: str
    payload: dict


class MemStore:
    """In-memory 'disk'. Tracks which prefix was fsynced so a crash can be
    simulated that loses everything after it."""

    def __init__(self) -> None:
        self.data = bytearray()
        self.synced = 0

    def read_all(self) -> bytes:
        return bytes(self.data)

    def write(self, b: bytes) -> None:
        self.data += b

    def sync(self) -> None:
        self.synced = len(self.data)

    def truncate(self, n: int) -> None:
        del self.data[n:]
        self.synced = min(self.synced, n)

    def drop_unsynced(self) -> None:
        del self.data[self.synced :]


class FileStore:
    def __init__(self, path: str) -> None:
        self.path = path
        exists = os.path.exists(path)
        self._f = open(path, "r+b" if exists else "w+b")
        if not exists:
            self._fsync_dir()

    def _fsync_dir(self) -> None:
        fd = os.open(os.path.dirname(os.path.abspath(self.path)), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def read_all(self) -> bytes:
        self._f.seek(0)
        data = self._f.read()
        return data

    def write(self, b: bytes) -> None:
        self._f.seek(0, os.SEEK_END)
        self._f.write(b)
        self._f.flush()

    def sync(self) -> None:
        os.fsync(self._f.fileno())

    def truncate(self, n: int) -> None:
        self._f.truncate(n)
        self._f.flush()
        os.fsync(self._f.fileno())

    def close(self) -> None:
        self._f.close()


class WAL:
    def __init__(self, store, fault: Optional[FaultInjector] = None) -> None:
        self.store = store
        self.fault = fault
        self.truncated_bytes = 0
        self._records: list[Record] = []
        self._scan()

    def _point(self, name: str) -> None:
        if self.fault is not None:
            self.fault.point(name)

    def _scan(self) -> None:
        data = self.store.read_all()
        off = 0
        while off < len(data):
            if len(data) - off < _HEADER.size:
                break  # torn header
            length, crc = _HEADER.unpack_from(data, off)
            end = off + _HEADER.size + length
            if end > len(data):
                break  # torn body
            body = data[off + _HEADER.size : end]
            if zlib.crc32(data[off : off + 4] + body) != crc:
                if end == len(data):
                    break  # torn final frame
                raise WALCorruption(f"bad checksum at offset {off}")
            obj = json.loads(body)
            if obj["s"] != len(self._records) + 1:
                raise WALCorruption(
                    f"sequence gap at offset {off}: got {obj['s']}, "
                    f"expected {len(self._records) + 1}"
                )
            self._records.append(Record(obj["s"], obj["k"], obj["p"]))
            off = end
        if off < len(data):
            self.truncated_bytes = len(data) - off
            self.store.truncate(off)

    def records(self) -> list[Record]:
        return list(self._records)

    def append(self, kind: str, payload: dict, sync: bool = True) -> int:
        seq = len(self._records) + 1
        body = canonical({"s": seq, "k": kind, "p": payload}).encode()
        length = len(body).to_bytes(4, "big")
        frame = _HEADER.pack(len(body), zlib.crc32(length + body)) + body
        cut = len(frame) // 2
        # Two writes with a fault point between them so a crash can leave a
        # genuinely torn record on disk.
        self.store.write(frame[:cut])
        self._point("wal.mid_write")
        self.store.write(frame[cut:])
        self._records.append(Record(seq, kind, json.loads(body)["p"]))
        if sync:
            self._point("wal.before_sync")
            self.store.sync()
            self._point("wal.after_sync")
        return seq
