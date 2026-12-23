"""A probe's output directory: its plan, one JSON line per call, and the raw payloads.

    plan.json        what the run set out to do (written once; a restart reuses it)
    records.jsonl    one line per call outcome, appended as it happens
    raw/<key>.gz     the gzipped response body of each call that got one

The last record written for a key wins. A record is written after its payload, so a crash
leaves at worst a payload without a record, which a restart simply fetches again.
"""

import gzip
import os
from pathlib import Path
from typing import ClassVar, Protocol, Self

PLAN_FILE = "plan.json"
RECORDS_FILE = "records.jsonl"
RAW_DIR = "raw"


def _ends_a_line(path: Path) -> bool:
    with path.open("rb") as handle:
        handle.seek(-1, os.SEEK_END)
        return handle.read(1) == b"\n"


class Record(Protocol):
    @property
    def key(self) -> str: ...

    @property
    def terminal(self) -> bool:
        """Whether a restart leaves this call alone."""
        ...

    def to_json(self) -> str: ...

    @classmethod
    def from_json(cls, line: str) -> Self: ...


class Plan(Protocol):
    def to_json(self) -> str: ...

    @classmethod
    def from_json(cls, text: str) -> Self: ...


class RecordDir[R: Record, P: Plan]:
    record_type: ClassVar[type[Record]]
    plan_type: ClassVar[type[Plan]]

    def __init__(self, root: Path) -> None:
        self.root = root
        self._latest: dict[str, R] = {}
        self._history: list[R] = []
        root.mkdir(parents=True, exist_ok=True)
        self._load_records()

    def _load_records(self) -> None:
        path = self.root / RECORDS_FILE
        if not path.exists():
            return
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                record: R = self.record_type.from_json(line)  # type: ignore[assignment]
            except (ValueError, TypeError, KeyError):
                continue  # a line cut short by a crash
            self._history.append(record)
            self._latest[record.key] = record

    @property
    def records(self) -> list[R]:
        """Every record in the order written."""
        return list(self._history)

    @property
    def latest_records(self) -> list[R]:
        """The last record of each key."""
        return list(self._latest.values())

    def load_plan(self) -> P | None:
        path = self.root / PLAN_FILE
        if not path.exists():
            return None
        return self.plan_type.from_json(path.read_text(encoding="utf-8"))  # type: ignore[return-value]

    def save_plan(self, plan: P) -> None:
        self.atomic_write(self.root / PLAN_FILE, plan.to_json().encode("utf-8"))

    def latest(self, key: str) -> R | None:
        return self._latest.get(key)

    def terminal(self, key: str) -> R | None:
        """The key's record unless it is absent or one a restart retries."""
        record = self._latest.get(key)
        return record if record is not None and record.terminal else None

    def append(self, record: R) -> None:
        path = self.root / RECORDS_FILE
        # A crash can leave a last line without its newline; end it so this record is not glued to it.
        torn = path.exists() and path.stat().st_size > 0 and not _ends_a_line(path)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(("\n" if torn else "") + record.to_json() + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        self._history.append(record)
        self._latest[record.key] = record

    def write_raw(self, key: str, content: bytes) -> str:
        """Store a response body gzipped; returns its path relative to the directory."""
        relative = f"{RAW_DIR}/{key}.gz"
        self.atomic_write(self.root / relative, gzip.compress(content, compresslevel=6))
        return relative

    def read_raw(self, relative: str) -> bytes:
        return gzip.decompress((self.root / relative).read_bytes())

    @staticmethod
    def atomic_write(path: Path, content: bytes) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_bytes(content)
        tmp.replace(path)
