"""The selector: which Trigger hits become Alerts, and which reply to one. `Hit` is
all it, and the path that stores its verdicts, needs to know of any Trigger's hit.

A pure function from a hit, its Trigger, its strength and what its Eastern day already
holds to a verdict. A candidate posts at once when its strength clears the bar and the
day's budget is not used up: an online selector cannot know the day's strongest,
so the bar is tuned (from the Trigger's trailing 30 days) so a typical day yields
about the budget. A stock below the bar earlier can still get its first Alert
later that day; one over budget cannot, as the budget never frees within a day.
Once a stock has its Alert, later hits are repeats unless they escalate, in which
case they reply in its thread, up to a few times; replies never use the budget.

The budget is shared by all Triggers, with a most for any one of them. A hit of a Trigger
that has already announced the stock that day escalates against what that Trigger said;
the first hit of another Trigger escalates when it clears its own bar. Strengths of
different Triggers are never compared.
"""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Protocol

from rs_domain import ALERT_STALE_AFTER, Verdict

# Alerts per Eastern day, all stocks, while one Trigger posts; replies are not counted.
DAILY_BUDGET = 5
# Stocks a typical day has at or above the bar. The budget is what a typical day
# should yield, so the bar targets it; lowering this leaves headroom for busy days.
BAR_TARGET_PER_DAY = DAILY_BUDGET
# While two Triggers post: the budget they share, the most either may take of it, and the
# stocks a typical day has at or above each one's bar.
SHARED_DAILY_BUDGET = 6
SHARED_TRIGGER_BUDGET = 4
SHARED_BAR_TARGET = 3
# How far a hit's strength must rise above the highest strength already announced for
# the stock that day to reply on strength alone; strengths are percentiles in [0, 1].
REPLY_STRENGTH_MARGIN = 0.10
MAX_REPLIES_PER_STOCK_DAY = 3


class Hit(Protocol):
    """One stock a Trigger's rule fired on: at the poll `polled_at`, under
    `rule_version`, on the sub-rules in `fired` (their stored names)."""

    @property
    def ticker(self) -> str: ...
    @property
    def polled_at(self) -> datetime: ...
    @property
    def rule_version(self) -> str: ...
    @property
    def fired(self) -> Sequence[str]: ...


@dataclass(frozen=True)
class Budget:
    """The most Alerts of an Eastern day: in all, and from any one Trigger."""

    total: int
    per_trigger: int


SHARED_BUDGET = Budget(SHARED_DAILY_BUDGET, SHARED_TRIGGER_BUDGET)


@dataclass(frozen=True)
class Said:
    """What one Trigger's Alert and replies on a stock said on the Eastern day: the
    sub-rules they carried and the highest strength announced (None when unknown, as for
    an Alert decided before strength was stored)."""

    carried: frozenset[str]
    highest_strength: float | None


@dataclass(frozen=True)
class StockDay:
    """A stock's Alert and replies on the Eastern day: what each Trigger said, by name, and
    how many replies have been sent in all."""

    said: Mapping[str, Said] = field(default_factory=dict)
    replies: int = 0


@dataclass(frozen=True)
class DayState:
    """What the hit's Eastern day holds: Alerts posted so far (all stocks, against the
    budget), those of the hit's Trigger among them, and the hit's stock's Alert, None
    when the stock has none."""

    alerts_posted: int
    stock: StockDay | None
    trigger_posted: int = 0


@dataclass(frozen=True)
class Escalation:
    """What a hit on an alerted stock adds: sub-rules not yet carried, and the strength
    it rose from when it rose by the margin. `first_of_trigger` says its Trigger had not
    announced the stock that day."""

    new_rules: tuple[str, ...]
    previous_strength: float | None
    strength_up: bool
    first_of_trigger: bool = False


def escalation(hit: Hit, trigger: str, strength: float | None, stock: StockDay) -> Escalation | None:
    """How the hit of `trigger` escalates beyond what the stock's Alert and replies carried,
    or None. A Trigger's first hit on the stock always adds something; whether it clears
    that Trigger's bar is the selector's to judge."""
    said = stock.said.get(trigger)
    if said is None:
        return Escalation(
            new_rules=tuple(hit.fired), previous_strength=None, strength_up=False, first_of_trigger=True
        )
    new_rules = tuple(rule for rule in hit.fired if rule not in said.carried)
    strength_up = (
        strength is not None
        and said.highest_strength is not None
        and strength >= said.highest_strength + REPLY_STRENGTH_MARGIN
    )
    if not new_rules and not strength_up:
        return None
    return Escalation(new_rules=new_rules, previous_strength=said.highest_strength, strength_up=strength_up)


def select(
    hit: Hit,
    *,
    trigger: str,
    strength: float | None,
    bar: float | None,
    day: DayState,
    decided_at: datetime,
    budget: Budget | None = None,
) -> Verdict:
    """The verdict on a hit of `trigger` with `strength` (None when its stock has no
    Baseline, so it cannot be shown Unusual) against `bar` (None when there is no
    reference to rank against), decided at `decided_at`. `budget` is that of a Trigger
    posting alone when not given."""
    if decided_at - hit.polled_at > ALERT_STALE_AFTER:
        return Verdict.STALE
    clears = strength is not None and bar is not None and strength >= bar
    if day.stock is not None:
        found = escalation(hit, trigger, strength, day.stock)
        if found is None or day.stock.replies >= MAX_REPLIES_PER_STOCK_DAY:
            return Verdict.REPEAT
        if found.first_of_trigger and not clears:
            return Verdict.BELOW_BAR
        return Verdict.REPLY
    if not clears:
        return Verdict.BELOW_BAR
    budget = budget or Budget(DAILY_BUDGET, DAILY_BUDGET)
    if day.alerts_posted >= budget.total or day.trigger_posted >= budget.per_trigger:
        return Verdict.OVER_BUDGET
    return Verdict.POSTED


def announce(
    stock: StockDay | None, trigger: str, fired: Collection[str], strength: float | None, *, reply: bool
) -> StockDay:
    """The stock's day after one more announcement by `trigger` (its Alert, or a reply to it)."""
    before = stock or StockDay()
    said = before.said.get(trigger, Said(frozenset(), None))
    strengths = [s for s in (said.highest_strength, strength) if s is not None]
    after = Said(said.carried | frozenset(fired), max(strengths, default=None))
    return StockDay(said={**before.said, trigger: after}, replies=before.replies + int(reply))
