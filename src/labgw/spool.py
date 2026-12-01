"""Disk-backed FIFO used to buffer records while Kafka is unreachable.

Records are appended to fixed-size segment files as length-prefixed frames.
A single reader follows the writer; fully-read segments are deleted and the
read position is persisted in a cursor file so a restarted gateway resumes
where it left off.
"""

from __future__ import annotations

import json
import os
import struct
from pathlib import Path

_HDR = struct.Struct("<BHIq")  # topic index, key length, value length, timestamp (ms)

Frame = tuple[int, bytes, bytes, int]


class Spool:
    def __init__(self, path: str | os.PathLike, segment_bytes: int = 64 << 20):
        self.dir = Path(path)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.segment_bytes = segment_bytes
        self._cursor_path = self.dir / "cursor"

        existing = sorted(int(p.stem.split("-")[1]) for p in self.dir.glob("seg-*.log"))
        c_seg, c_off = self._load_cursor()
        for seg in existing:
            if seg < c_seg:  # fully consumed before the last shutdown
                self._seg_path(seg).unlink(missing_ok=True)
        pending = [s for s in existing if s >= c_seg]

        # Always start writing in a fresh segment so a torn tail frame from a
        # crash can never be followed by valid data.
        self._w_seg = max(existing[-1] + 1 if existing else 0, c_seg)
        if pending:
            self._r_seg = pending[0]
            self._r_off = c_off if pending[0] == c_seg else 0
        else:
            self._r_seg, self._r_off = self._w_seg, 0
        self._backlog = sum(self._seg_path(s).stat().st_size for s in pending) - (
            self._r_off if pending else 0
        )
        self._w = open(self._seg_path(self._w_seg), "ab", buffering=1 << 20)
        self._w_off = 0
        self._r = None

    def _seg_path(self, seg: int) -> Path:
        return self.dir / f"seg-{seg:012d}.log"

    def _load_cursor(self) -> tuple[int, int]:
        try:
            data = json.loads(self._cursor_path.read_text())
            return int(data["segment"]), int(data["offset"])
        except (OSError, ValueError, KeyError):
            return 0, 0

    def commit(self) -> None:
        """Persist the read position."""
        tmp = self._cursor_path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"segment": self._r_seg, "offset": self._r_off}))
        os.replace(tmp, self._cursor_path)

    # -- writing --------------------------------------------------------

    def append(self, topic: int, key: bytes, value: bytes, ts_ms: int) -> None:
        size = _HDR.size + len(key) + len(value)
        self._w.write(_HDR.pack(topic, len(key), len(value), ts_ms) + key + value)
        self._w_off += size
        self._backlog += size
        if self._w_off >= self.segment_bytes:
            self._roll()

    def _roll(self) -> None:
        self.flush(sync=True)
        self._w.close()
        self._w_seg += 1
        self._w = open(self._seg_path(self._w_seg), "ab", buffering=1 << 20)
        self._w_off = 0

    def flush(self, sync: bool = False) -> None:
        self._w.flush()
        if sync:
            os.fsync(self._w.fileno())

    # -- reading --------------------------------------------------------

    @property
    def backlog_bytes(self) -> int:
        """Bytes written but not yet read back."""
        return max(self._backlog, 0)

    @property
    def empty(self) -> bool:
        return self._backlog <= 0

    def read(self, max_frames: int) -> list[Frame]:
        """Return up to ``max_frames`` frames in FIFO order ([] when caught up)."""
        out: list[Frame] = []
        flushed = False
        while len(out) < max_frames:
            if self._r is None:
                self._r = open(self._seg_path(self._r_seg), "rb", buffering=1 << 20)
                self._r.seek(self._r_off)
            frame = self._read_frame()
            if frame is not None:
                out.append(frame)
            elif self._r_seg < self._w_seg:
                # Segment exhausted (any torn tail is discarded): delete and advance.
                self._r.close()
                self._r = None
                path = self._seg_path(self._r_seg)
                self._backlog -= path.stat().st_size - self._r_off
                path.unlink(missing_ok=True)
                self._r_seg, self._r_off = self._r_seg + 1, 0
            elif not flushed:
                self._w.flush()
                flushed = True
            else:
                break
        return out

    def _read_frame(self) -> Frame | None:
        r = self._r
        hdr = r.read(_HDR.size)
        if len(hdr) == _HDR.size:
            topic, klen, vlen, ts_ms = _HDR.unpack(hdr)
            body = r.read(klen + vlen)
            if len(body) == klen + vlen:
                size = _HDR.size + klen + vlen
                self._r_off += size
                self._backlog -= size
                return topic, body[:klen], body[klen:], ts_ms
        r.seek(self._r_off)  # incomplete frame: writer has not flushed it yet
        return None

    def close(self) -> None:
        self.flush(sync=True)
        self.commit()
        self._w.close()
        if self._r is not None:
            self._r.close()
