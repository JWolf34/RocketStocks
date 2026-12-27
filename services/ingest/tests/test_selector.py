"""The selector is a pure function of a hit, its strength and what its Eastern day holds."""

from datetime import UTC, datetime, timedelta

from rs_analysis.popularity_surge import SubRule, SurgeEvent, SurgeInputs
from rs_domain import ALERT_STALE_AFTER, Verdict
from rs_ingest.selector import (
    DAILY_BUDGET,
    MAX_REPLIES_PER_STOCK_DAY,
    REPLY_STRENGTH_MARGIN,
    SHARED_BUDGET,
    Budget,
    DayState,
    Said,
    StockDay,
    announce,
    escalation,
    select,
)

HIT_AT = datetime(2026, 10, 19, 14, 0, tzinfo=UTC)
NOW = HIT_AT + timedelta(seconds=20)
BAR = 0.9
POPULARITY = "popularity_surge"
VOLUME = "volume_surge"


def hit(*fired: SubRule) -> SurgeEvent:
    return SurgeEvent(
        ticker="ABC",
        polled_at=HIT_AT,
        fired=fired or (SubRule.MENTION_SURGE,),
        inputs=SurgeInputs(
            rank=40,
            mentions=90,
            rank_24h_ago=None,
            mentions_24h_ago=20,
            rank_gain=None,
            mention_ratio=4.5,
            mention_multiplier=3.0,
            mention_min_prior=15,
        ),
    )


def verdict(
    strength: float | None = 0.95,
    *,
    event: SurgeEvent | None = None,
    alerts: int = 0,
    stock: StockDay | None = None,
    decided_at: datetime = NOW,
    trigger: str = POPULARITY,
    budget: Budget | None = None,
    of_trigger: int = 0,
) -> Verdict:
    return select(
        event or hit(),
        trigger=trigger,
        strength=strength,
        bar=BAR,
        day=DayState(alerts_posted=alerts, stock=stock, trigger_posted=of_trigger),
        decided_at=decided_at,
        budget=budget,
    )


def alerted(strength: float | None = 0.95, *carried: str, replies: int = 0) -> StockDay:
    said = Said(frozenset(carried or {"mention_surge"}), strength)
    return StockDay(said={POPULARITY: said}, replies=replies)


class TestAStockWithoutAnAlertToday:
    def test_posts_a_hit_that_clears_the_bar_with_budget_left(self):
        assert verdict(0.95) is Verdict.POSTED

    def test_a_strength_exactly_at_the_bar_clears_it(self):
        assert verdict(BAR) is Verdict.POSTED

    def test_a_hit_under_the_bar_is_below_bar(self):
        assert verdict(0.89) is Verdict.BELOW_BAR

    def test_a_hit_with_no_baseline_cannot_be_shown_unusual(self):
        assert verdict(None) is Verdict.BELOW_BAR

    def test_a_hit_that_clears_the_bar_after_the_budget_is_used_is_over_budget(self):
        assert verdict(0.99, alerts=DAILY_BUDGET) is Verdict.OVER_BUDGET
        assert verdict(0.99, alerts=DAILY_BUDGET - 1) is Verdict.POSTED

    def test_below_the_bar_is_below_bar_even_when_the_budget_is_used(self):
        assert verdict(0.5, alerts=DAILY_BUDGET) is Verdict.BELOW_BAR

    def test_a_stock_below_the_bar_earlier_still_gets_its_first_alert_later(self):
        # A below-bar hit leaves nothing on the stock's day, so a later hit that
        # clears the bar, with budget left, posts.
        assert verdict(0.5) is Verdict.BELOW_BAR
        assert verdict(0.97, alerts=DAILY_BUDGET - 1, stock=None) is Verdict.POSTED

    def test_a_stock_over_budget_stays_so_as_the_budget_never_frees_within_a_day(self):
        assert verdict(0.97, alerts=DAILY_BUDGET) is Verdict.OVER_BUDGET
        assert verdict(0.99, alerts=DAILY_BUDGET) is Verdict.OVER_BUDGET

class TestAStockAlreadyAlertedToday:
    def test_a_hit_that_adds_nothing_is_a_repeat(self):
        assert verdict(0.95, stock=alerted(0.95)) is Verdict.REPEAT

    def test_a_repeat_never_posts_even_when_it_would_clear_the_bar(self):
        assert verdict(0.99, alerts=0, stock=alerted(0.95)) is Verdict.REPEAT

    def test_a_sub_rule_the_alert_did_not_carry_is_a_reply(self):
        both = hit(SubRule.MENTION_SURGE, SubRule.RANK_JUMP)

        assert verdict(0.95, event=both, stock=alerted(0.95)) is Verdict.REPLY

    def test_a_sub_rule_already_carried_by_an_earlier_reply_is_not_new(self):
        both = hit(SubRule.MENTION_SURGE, SubRule.RANK_JUMP)
        carried = alerted(0.95, "mention_surge", "rank_jump", replies=1)

        assert verdict(0.95, event=both, stock=carried) is Verdict.REPEAT

    def test_a_new_sub_rule_replies_whatever_its_strength(self):
        assert verdict(0.2, event=hit(SubRule.RANK_JUMP), stock=alerted(0.95)) is Verdict.REPLY

    def test_strength_up_by_the_margin_is_a_reply(self):
        stock = alerted(0.80)

        assert verdict(0.80 + REPLY_STRENGTH_MARGIN, stock=stock) is Verdict.REPLY
        assert verdict(0.80 + REPLY_STRENGTH_MARGIN - 0.001, stock=stock) is Verdict.REPEAT

    def test_strength_up_is_measured_from_the_highest_announced_so_far(self):
        after_a_reply = announce(alerted(0.70), POPULARITY, ["mention_surge"], 0.81, reply=True)

        assert after_a_reply.said[POPULARITY].highest_strength == 0.81
        assert verdict(0.81 + REPLY_STRENGTH_MARGIN - 0.001, stock=after_a_reply) is Verdict.REPEAT

    def test_a_stock_announced_before_strength_was_stored_escalates_only_by_sub_rule(self):
        unknown = alerted(None)

        assert verdict(1.0, stock=unknown) is Verdict.REPEAT
        assert verdict(1.0, event=hit(SubRule.RANK_JUMP), stock=unknown) is Verdict.REPLY

    def test_a_hit_with_no_baseline_can_still_reply_on_a_new_sub_rule(self):
        assert verdict(None, event=hit(SubRule.RANK_JUMP), stock=alerted(0.95)) is Verdict.REPLY

    def test_replies_stop_at_the_cap_and_later_escalations_are_repeats(self):
        escalating = hit(SubRule.RANK_JUMP)
        one_left = alerted(0.95, replies=MAX_REPLIES_PER_STOCK_DAY - 1)
        none_left = alerted(0.95, replies=MAX_REPLIES_PER_STOCK_DAY)

        assert verdict(0.95, event=escalating, stock=one_left) is Verdict.REPLY
        assert verdict(0.95, event=escalating, stock=none_left) is Verdict.REPEAT

    def test_a_reply_needs_neither_budget_nor_the_bar(self):
        escalating = hit(SubRule.RANK_JUMP)

        assert verdict(0.1, event=escalating, alerts=DAILY_BUDGET, stock=alerted(0.95)) is Verdict.REPLY


class TestStale:
    def test_a_hit_decided_more_than_an_hour_after_its_boundary_is_stale(self):
        assert verdict(0.99, decided_at=HIT_AT + ALERT_STALE_AFTER + timedelta(seconds=1)) is Verdict.STALE

    def test_a_hit_decided_within_the_hour_is_not(self):
        assert verdict(0.99, decided_at=HIT_AT + ALERT_STALE_AFTER) is Verdict.POSTED

    def test_a_stale_reply_is_not_sent(self):
        late = HIT_AT + ALERT_STALE_AFTER + timedelta(minutes=5)

        assert verdict(0.95, event=hit(SubRule.RANK_JUMP), stock=alerted(0.95), decided_at=late) is Verdict.STALE


class TestEscalation:
    def test_names_the_new_rules_and_what_the_strength_rose_from(self):
        both = hit(SubRule.MENTION_SURGE, SubRule.RANK_JUMP)

        found = escalation(both, POPULARITY, 0.99, alerted(0.80))

        assert found is not None
        assert found.new_rules == (SubRule.RANK_JUMP,)
        assert found.previous_strength == 0.80
        assert found.strength_up

    def test_is_none_when_nothing_is_added(self):
        assert escalation(hit(), POPULARITY, 0.9, alerted(0.9)) is None


class TestAnnounce:
    def test_the_alert_starts_the_stock_day(self):
        after = announce(None, POPULARITY, ["mention_surge"], 0.93, reply=False)

        assert after == StockDay(said={POPULARITY: Said(frozenset({"mention_surge"}), 0.93)}, replies=0)

    def test_a_reply_adds_its_rules_keeps_the_highest_strength_and_counts_itself(self):
        after = announce(alerted(0.95), POPULARITY, ["rank_jump"], 0.91, reply=True)

        assert after == StockDay(said={POPULARITY: Said(frozenset({"mention_surge", "rank_jump"}), 0.95)}, replies=1)



class TestTwoTriggers:
    def test_at_most_six_post_a_day_and_four_from_one_trigger(self):
        assert verdict(alerts=5, of_trigger=3, budget=SHARED_BUDGET) is Verdict.POSTED
        assert verdict(alerts=6, of_trigger=2, budget=SHARED_BUDGET) is Verdict.OVER_BUDGET
        assert verdict(alerts=4, of_trigger=4, budget=SHARED_BUDGET) is Verdict.OVER_BUDGET

    def test_another_triggers_hit_replies_only_when_it_clears_its_own_bar(self):
        assert verdict(BAR, trigger=VOLUME, stock=alerted(0.99)) is Verdict.REPLY
        assert verdict(0.89, trigger=VOLUME, stock=alerted(0.1)) is Verdict.BELOW_BAR
        assert verdict(None, trigger=VOLUME, stock=alerted(0.1)) is Verdict.BELOW_BAR

    def test_a_triggers_later_hits_are_compared_only_with_its_own(self):
        both = announce(alerted(0.99), VOLUME, ["mention_surge"], 0.70, reply=True)
        # Up by the margin on its own 0.70, though far under the other Trigger's 0.99.
        assert verdict(0.81, trigger=VOLUME, stock=both) is Verdict.REPLY
        assert verdict(0.75, trigger=VOLUME, stock=both) is Verdict.REPEAT

    def test_the_reply_limit_covers_both_triggers(self):
        spent = alerted(0.95, replies=MAX_REPLIES_PER_STOCK_DAY)
        assert verdict(0.99, trigger=VOLUME, stock=spent) is Verdict.REPEAT

    def test_replies_never_use_the_budget(self):
        assert verdict(0.95, trigger=VOLUME, alerts=6, stock=alerted(), budget=SHARED_BUDGET) is Verdict.REPLY

    def test_another_triggers_first_escalation_carries_no_strength_to_compare(self):
        found = escalation(hit(), VOLUME, 0.99, alerted(0.5))
        assert found is not None and found.first_of_trigger and not found.strength_up
        assert found.previous_strength is None
