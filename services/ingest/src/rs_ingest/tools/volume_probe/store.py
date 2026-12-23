"""The volume probe's output directory: its plan, one record per call, and the raw payloads.

A call's key names it (`batch/500`, `daily/AAPL`, `history/AAPL`); the calls that compare one
session carry its date (`2026-10-28/round/02/bars/AAPL`, `2026-10-28/after/daily/AAPL`).
"""

import json
from dataclasses import asdict, dataclass, replace
from datetime import date

from rs_ingest.tools.record_dir import RecordDir
from rs_ingest.tools.sweep_probe.payloads import parse_json_object

# Statuses that are Schwab's answer: a restart does not ask again.
ANSWERED = frozenset({200, 400, 404})

# Size groups by normal dollar volume, each with the least it holds.
SIZE_GROUPS = (
    ("under $1M", 0.0),
    ("$1M to $10M", 1e6),
    ("$10M to $100M", 1e7),
    ("$100M and over", 1e8),
)
BENCHMARK = "SPY"


@dataclass(frozen=True)
class Record:
    """One call, after its retry."""

    key: str
    at: str  # when the call was made, UTC ISO
    symbol: str | None = None
    status: int | None = None  # None: no response
    bytes: int | None = None
    latency_s: float | None = None
    asked: int | None = None  # symbols in a quote call
    returned: int | None = None  # quotes plus symbols named invalid in its answer
    raw: str | None = None
    detail: str | None = None  # why the answer is not usable

    @property
    def ok(self) -> bool:
        return self.status == 200 and self.detail is None

    @property
    def terminal(self) -> bool:
        return self.status in ANSWERED and self.detail is None

    def to_json(self) -> str:
        return json.dumps({k: v for k, v in asdict(self).items() if v is not None}, separators=(",", ":"))

    @classmethod
    def from_json(cls, line: str) -> "Record":
        return cls(**json.loads(line))


@dataclass(frozen=True)
class Plan:
    seed: int
    session_day: date  # the session whose live volume is compared
    listings: int  # of the Universe
    company_shares: int
    pool: tuple[str, ...]  # company shares to size, in draw order
    batch_symbols: tuple[str, ...]  # for the quote-call ladder
    per_group: int
    compare_per_group: int
    sample: dict[str, tuple[str, ...]] | None = None  # size group -> symbols, once sized

    def key(self, call: str) -> str:
        """The key of a call that belongs to the session compared."""
        return f"{self.session_day.isoformat()}/{call}"

    def with_sample(self, sample: dict[str, tuple[str, ...]]) -> "Plan":
        return replace(self, sample=sample)

    @property
    def sampled(self) -> tuple[str, ...]:
        return tuple(symbol for symbols in (self.sample or {}).values() for symbol in symbols)

    @property
    def compared(self) -> tuple[str, ...]:
        """The stocks whose live volume is compared: SPY and the first of each size group."""
        first = (symbols[: self.compare_per_group] for symbols in (self.sample or {}).values())
        return (BENCHMARK, *(symbol for symbols in first for symbol in symbols))

    @property
    def checked(self) -> tuple[str, ...]:
        """The stocks whose history is asked again for anything older: SPY and one of each size."""
        return (BENCHMARK, *(symbols[0] for symbols in (self.sample or {}).values() if symbols))

    def to_json(self) -> str:
        data = asdict(self)
        data["session_day"] = self.session_day.isoformat()
        return json.dumps(data, indent=2)

    @classmethod
    def from_json(cls, text: str) -> "Plan":
        data = json.loads(text)
        data["session_day"] = date.fromisoformat(data["session_day"])
        data["pool"] = tuple(data["pool"])
        data["batch_symbols"] = tuple(data["batch_symbols"])
        if data["sample"] is not None:
            data["sample"] = {group: tuple(symbols) for group, symbols in data["sample"].items()}
        return cls(**data)


class VolumeProbeDir(RecordDir[Record, Plan]):
    record_type = Record
    plan_type = Plan

    def rounds(self, plan: Plan) -> list[Record]:
        """The quote record of each live round taken so far."""
        rounds: list[Record] = []
        while (record := self.latest(plan.key(f"round/{len(rounds) + 1:02d}/quote"))) is not None:
            rounds.append(record)
        return rounds

    def payload(self, record: Record) -> dict[str, object]:
        """The stored JSON object of a record's answer; empty when there is none."""
        if record.raw is None:
            return {}
        try:
            return parse_json_object(self.read_raw(record.raw)) or {}
        except (OSError, EOFError):
            return {}
