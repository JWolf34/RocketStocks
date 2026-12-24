"""Alert payload models: what ingest stores in `alerts.payload` and the bot
renders typed. An alert never changes after it is written, so every fact is the
value at write time, and a fact that could not be gathered says why instead of
being omitted. `version` is bumped on any breaking change to a payload shape.
"""

from collections.abc import Mapping
from datetime import date
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, PositiveInt

from rs_domain._types import UtcDatetime


class FactUnavailable(BaseModel):
    """A fact that could not be gathered; `reason` is shown to the reader."""

    model_config = ConfigDict(frozen=True)

    status: Literal["unavailable"] = "unavailable"
    reason: str


class PriceMoveFact(BaseModel):
    """Alert-time quote against the previous session's close."""

    model_config = ConfigDict(frozen=True)

    status: Literal["ok"] = "ok"
    last_price: float
    previous_close: float
    change_pct: float
    quote_time: UtcDatetime


class NextEarningsFact(BaseModel):
    """`estimated` marks a date derived from the last results filing rather than
    listed by the earnings calendar. `time_of_day` is `pre_market`,
    `after_hours` or None when the source does not say."""

    model_config = ConfigDict(frozen=True)

    status: Literal["ok"] = "ok"
    date: date
    estimated: bool
    time_of_day: str | None = None


class SurgeFacts(BaseModel):
    """Unknown keys are ignored on read, so an older payload still parses: version 1 also
    carried a `recent_filings` fact, versions 1 and 2 a `volume` and a `benchmark` fact."""

    model_config = ConfigDict(frozen=True)

    price_move: Annotated[PriceMoveFact | FactUnavailable, Field(discriminator="status")]
    next_earnings: Annotated[NextEarningsFact | FactUnavailable, Field(discriminator="status")]


class PopularitySurgePayload(BaseModel):
    """The decision inputs (what the rule saw) plus the facts block."""

    model_config = ConfigDict(frozen=True)

    # 2 dropped the `recent_filings` fact, 3 the `volume` and `benchmark` facts; every stored
    # version stays readable.
    version: Literal[1, 2, 3] = 3
    rule_version: str
    polled_at: UtcDatetime
    fired: tuple[Literal["mention_surge", "rank_jump"], ...]
    rank: PositiveInt
    mentions: NonNegativeInt
    rank_24h_ago: NonNegativeInt | None
    mentions_24h_ago: NonNegativeInt | None
    rank_gain: int | None
    mention_ratio: float | None
    mention_multiplier: float
    mention_min_prior: NonNegativeInt
    facts: SurgeFacts


class PopularityFigures(BaseModel):
    """The Popularity a reply on a Popularity surge hit was judged on."""

    model_config = ConfigDict(frozen=True)

    trigger: Literal["popularity_surge"] = "popularity_surge"
    rank: PositiveInt
    mentions: NonNegativeInt
    rank_24h_ago: NonNegativeInt | None
    mentions_24h_ago: NonNegativeInt | None


class VolumeSurgeFigures(BaseModel):
    """The reading a Volume surge hit fired on and what it was judged against. `polled_at`
    is the reading's mark, the As-of time of both its price and its volume. `change` and
    `benchmark_change` are fractions since the previous close and `typical_move` is the size
    of the stock's typical daily move; `price_missing` says why the price was not compared,
    and is None when it was."""

    model_config = ConfigDict(frozen=True)

    trigger: Literal["volume_surge"] = "volume_surge"
    polled_at: UtcDatetime
    fired: tuple[Literal["unusual_volume", "price_move"], ...]
    price: float
    volume: NonNegativeInt
    normal_by_time: float
    volume_multiple: float
    change: float | None = None
    benchmark_change: float | None = None
    typical_move: float | None = None
    move_multiple: float | None = None
    price_missing: str | None = None


class VolumeSurgePayload(BaseModel):
    model_config = ConfigDict(frozen=True)

    version: Literal[1] = 1
    rule_version: str
    figures: VolumeSurgeFigures
    next_earnings: Annotated[NextEarningsFact | FactUnavailable, Field(discriminator="status")]


class EscalationPayload(BaseModel):
    """What a reply in an Alert's thread says escalated, written by the selector. What was
    said before is that of the reply's own Trigger: `new_rules` are the sub-rules none of
    its Alert or replies on the stock carried; `strength_before` is the highest strength it
    announced for the stock that day and
    `strength_after` the reply's, both percentiles (0 to 1) among the Trigger's hits
    of the 30 Eastern days before, set only when strength rose by the margin.
    `first_of_trigger` says the reply's Trigger had not announced the stock that day,
    and `figures` what it judged the hit on."""

    model_config = ConfigDict(frozen=True)

    version: Literal[1] = 1
    polled_at: UtcDatetime
    # The sub-rules' stored names, whichever Trigger's they are.
    new_rules: tuple[str, ...] = ()
    strength_before: float | None = None
    strength_after: float | None = None
    first_of_trigger: bool = False
    figures: Annotated[PopularityFigures | VolumeSurgeFigures, Field(discriminator="trigger")] | None = None


def fired_rules(payload: Mapping[str, Any]) -> tuple[str, ...]:
    """The sub-rules a stored Alert or reply payload names, read without parsing the rest:
    among its figures for Volume surge and for a reply, at the top for a Popularity surge Alert."""
    figures = payload.get("figures")
    return tuple((figures if isinstance(figures, dict) else payload).get("fired") or ())
