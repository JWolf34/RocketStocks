"""render(PendingAlert, track_record, facts=...) -> Post: an Alert or a reply in the component
layout, all inside Discord's limits. Anything that
cannot render typed falls back to the generic embed. Tests assert what a reader sees."""

import re
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import discord
import pytest

import rs_bot.render
from rs_analysis.past_hits import PastHit
from rs_analysis.popularity import Normal, UsualRange
from rs_analysis.price import Gap, Missing, Move, PriceReading
from rs_bot.alert_facts import AlertFacts, MentionFacts, MoveFacts, VolumeFacts
from rs_bot.layout import VOLUME_COLOUR, PostImage
from rs_bot.render import (
    Post,
    PriceSection,
    ReplyFacts,
    marked_row_id,
    past_hits_field,
    price_field,
    render_reply,
)
from rs_bot.render import render as render_post
from rs_bot.render import render_generic as render_generic_post
from rs_bot.testing import HIT, post_text, volume_alert, volume_figures
from rs_domain import (
    POPULARITY_SURGE,
    VOLUME_SURGE,
    Alert,
    EscalationPayload,
    FactUnavailable,
    NextEarningsFact,
    PopularityFigures,
    PopularitySurgePayload,
    PriceMoveFact,
    SurgeFacts,
    TrackRecord,
)
from rs_persistence import PendingAlert

T0 = datetime(2026, 7, 6, 14, 30, tzinfo=UTC)
QUOTE_AT = T0 + timedelta(minutes=2)
REPLY_AT = T0 + timedelta(minutes=90)
GONE = FactUnavailable(reason="quote vendor down")
# Discord's timestamp markup: <t:unix:style>.
STAMP = re.compile(r"<t:(\d+):[a-zA-Z]>")
CLOCK_TIME = re.compile(r"\d{1,2}:\d{2}|UTC")


def _facts(**overrides) -> SurgeFacts:
    facts = {
        "price_move": PriceMoveFact(last_price=12.5, previous_close=10.0, change_pct=25.0, quote_time=QUOTE_AT),
        "next_earnings": NextEarningsFact(date=date(2026, 8, 4), estimated=True),
    }
    return SurgeFacts(**{**facts, **overrides})


def _pending(facts: SurgeFacts | None = None, fired=("mention_surge",), **payload_overrides) -> PendingAlert:
    payload = PopularitySurgePayload(
        **{
            "rule_version": "1",
            "polled_at": T0,
            "fired": fired,
            "rank": 12,
            "mentions": 150,
            "rank_24h_ago": 70,
            "mentions_24h_ago": 40,
            "rank_gain": 58,
            "mention_ratio": 3.75,
            "mention_multiplier": 3.0,
            "mention_min_prior": 15,
            "facts": facts or _facts(),
        }
        | payload_overrides
    )
    return PendingAlert(
        id=42,
        alert=Alert(
            symbol="GME",
            trigger="popularity_surge",
            triggered_at=T0,
            payload=payload.model_dump(mode="json"),
            rule_version="1",
            alert_price=12.5,
            quote_time=QUOTE_AT,
        ),
    )


def _reply(**payload) -> PendingAlert:
    escalation = EscalationPayload(polled_at=REPLY_AT, **payload)
    return PendingAlert(
        id=43,
        alert=Alert(
            symbol="GME",
            trigger="popularity_surge",
            triggered_at=REPLY_AT,
            payload=escalation.model_dump(mode="json"),
            rule_version="1",
            reply_to=42,
        ),
    )


def _track_record(outcomes=45) -> list[TrackRecord]:
    """The three horizons of one Trigger version's Track record."""
    return [
        TrackRecord(
            trigger="popularity_surge",
            rule_version="1",
            horizon=horizon,
            computed_at=T0,
            cases=120,
            live_cases=8,
            outcomes=outcomes,
            unpriced=3,
            no_move_size=2,
            share_at_2x=0.25,
            ordinary_share=0.07,
            median_multiple=0.9,
            median_excess=-0.012,
        )
        for horizon in (1, 5, 20)
    ]


def render(pending, track_record=(), **kwargs) -> discord.Embed:
    """The embed of the finished post, which is what most of these tests read."""
    return render_post(pending, track_record, **kwargs).embed


def render_generic(pending) -> discord.Embed:
    return render_generic_post(pending).embed


def _row_id(embed) -> int | None:
    return marked_row_id(Post(embed))


def _fields(embed) -> dict[str, str]:
    return {f.name: f.value for f in embed.fields}


def _assert_within_discord_limits(embed) -> None:
    assert len(embed.fields) <= 25
    assert all(len(f.name) <= 256 and len(f.value) <= 1024 for f in embed.fields)
    assert len(embed) <= 6000  # discord.py's total of title, description, fields and footer


def _unix(moment: datetime) -> int:
    return int(moment.timestamp())


# -- a Popularity Alert ----------------------------------------------------------------------

FACTS = AlertFacts(
    name="GameStop Corp",
    mentions=MentionFacts(
        normal=Normal(mentions=40, rank=55),
        at_high=False,
        highest=(date(2026, 6, 3), 300),
        covers_three_months=True,
    ),
    move=MoveFacts(
        day=date(2026, 7, 6), typical=0.03, day_before=date(2026, 7, 2), change_before=0.01, typical_before=0.03
    ),
)
ROWS = ["Activity", "Price response", "Track record", "Trigger criteria"]
# A Volume surge Alert's Track record row names its kind of hit.
VOLUME_ROWS = ["Activity", "Price response", "Track record: volume only", "Trigger criteria"]


def _text(post: Post) -> str:
    """Everything the post shows a reader, rows opened."""
    return post_text(post)


def _rows(post: Post) -> dict[str, str]:
    """Each row as open: its finding, then what it holds."""
    assert post.layout is not None
    return {row.label: f"{row.finding}\n{row.text}" for row in post.layout.rows}


def _note(post: Post) -> list[str]:
    assert post.layout is not None
    return post.layout.note.split("\n")


def _record_row(post: Post) -> str:
    (value,) = [value for label, value in _rows(post).items() if label.startswith("Track record")]
    return value


def _sent(post: Post) -> list[dict]:
    return post.message()["view"].to_components()


def test_an_alert_reads_header_panel_note_rows_and_source_line():
    post = render_post(_pending(), _track_record(), facts=FACTS)

    header, panel, note, rows, source = _sent(post)
    assert header["content"] == "**GME** mentions at 3.8x yesterday's level"
    (inside,) = panel["components"]
    assert panel["accent_color"] == discord.Colour.blue().value
    assert inside["content"].split("\n") == [
        "**GME** · GameStop Corp",
        "$12.50, +25.00% from the previous close",
        "Next earnings: Aug 4, 2026, estimated",
    ]
    assert note["content"].split("\n") == [
        "**Mentions are 3.8x normal; the price has made a notable move, up 25.0%.**",
        "**Activity:** 150 mentions, 3.8x its normal 40, rank #12",
        "**Price response:** +25.00% from the previous close, 8.3x its typical daily move of 3.0%",
        "**Track record:** 25% of 43 cases moved 2x typical or more in 5 days, against an ordinary 7%; "
        "median -1.2% against SPY.",
    ]
    assert rows["type"] == 24
    assert [(item["label"], item["expanded"]) for item in rows["items"]] == [(label, False) for label in ROWS]
    assert source["content"] == (
        f"-# Popularity as of <t:{_unix(T0)}:f> · price as of <t:{_unix(QUOTE_AT)}:f> · alert #42"
    )
    assert "embed" not in post.message() and "content" not in post.message()


def test_each_row_has_a_short_finding_and_ends_with_how_to_read_it():
    post = render_post(_pending(fired=("mention_surge", "rank_jump")), _track_record(), facts=FACTS)

    assert post.layout is not None
    assert [row.finding for row in post.layout.rows] == [
        "150 mentions, 3.8x its normal 40",
        "+25.0% from the previous close, 8.3x typical",
        "25% moved 2x typical in 5 days, ordinary 7%",
        "Mention surge and Rank jump fired",
    ]
    for row in post.layout.rows:
        assert len(row.label) <= 100 and len(row.finding) <= 100 and "<t:" not in row.finding
        lines = row.text.split("\n")
        assert lines[-1].startswith("-# ")
        assert sum(line.startswith("-# ") for line in lines) == 1


def test_the_header_pings_the_roles_it_is_sent_with():
    post = render_post(_pending(), _track_record(), facts=FACTS)

    header, *others = post.message(role_ids=[111])["view"].to_components()

    assert header["content"] == "<@&111> **GME** mentions at 3.8x yesterday's level"
    assert "<@&" not in str(others)


@pytest.mark.parametrize(
    ("overrides", "header"),
    [
        ({"fired": ("rank_jump",)}, "**GME** up to rank #12 from #70 a day ago"),
        (
            {"fired": ("rank_jump",), "rank_24h_ago": None},
            "**GME** at rank #12 with 150 mentions",
        ),
    ],
)
def test_the_header_names_what_was_found(overrides, header):
    assert render_post(_pending(**overrides), facts=FACTS).layout.header == header


def _conclusion(change_pct: float | None = 25.0, *, facts: AlertFacts = FACTS) -> str:
    price = GONE if change_pct is None else PriceMoveFact(
        last_price=12.5, previous_close=10.0, change_pct=change_pct, quote_time=QUOTE_AT
    )
    return _note(render_post(_pending(_facts(price_move=price)), facts=facts))[0]


@pytest.mark.parametrize(
    ("change_pct", "said"),
    [
        (-3.0, "the price has barely moved"),  # exactly 1x typical
        (4.5, "the price is up 4.5%"),
        (-4.5, "the price is down 4.5%"),
        (6.0, "the price has made a notable move, up 6.0%"),  # exactly 2x typical
        (None, "the price is unavailable"),
    ],
)
def test_the_conclusion_says_how_far_the_price_moved_for_the_stock(change_pct, said):
    assert _conclusion(change_pct) == f"**Mentions are 3.8x normal; {said}.**"


@pytest.mark.parametrize("change_pct", [0.5, None])
def test_a_notable_move_in_the_session_before_is_said_to_have_come_first(change_pct):
    moved = replace(FACTS, move=replace(FACTS.move, change_before=-0.09))

    assert _conclusion(change_pct, facts=moved).endswith("; the price moved first, down 9.0% in the session before.**")


@pytest.mark.parametrize(
    ("mentions", "said"),
    [
        (replace(FACTS.mentions, at_high=True), "Mentions are at a three-month high"),
        (replace(FACTS.mentions, normal=None), "150 mentions, with too little history to say what's normal"),
        (replace(FACTS.mentions, normal=Normal(0, 400)), "150 mentions for a stock not normally discussed"),
        (None, "150 mentions, and their history could not be read"),
    ],
)
def test_the_conclusion_says_how_far_from_normal_the_mentions_are(mentions, said):
    assert _conclusion(facts=replace(FACTS, mentions=mentions)).startswith(f"**{said};")


def test_the_rows_keep_every_figure_of_the_mentions_and_the_rules():
    rows = _rows(render_post(_pending(fired=("mention_surge", "rank_jump")), facts=FACTS))

    for said in (
        "Mentions: 150, 3.8x the 40 a day earlier",
        "Rank: #12, from #70 a day earlier",
        "Normal: 40 mentions, rank #55",
        "Highest day in three months: 300 mentions on Wed Jun 3",
    ):
        assert said in rows["Activity"]
    criteria = rows["Trigger criteria"]
    assert "Popularity surge v1" in criteria
    assert "Mention surge: 150 mentions vs 40 a day ago (3.8x; the rule needs 3x from at least 15)" in criteria
    assert "Rank jump: #70 to #12 (gained 58)" in criteria


def test_the_price_row_gives_the_quote_its_time_and_the_session_before():
    row = _rows(render_post(_pending(), facts=FACTS))["Price response"]

    assert "Price: $12.50, +25.00% vs previous close $10.00" in row
    assert f"<t:{_unix(QUOTE_AT)}:f>" in row
    assert "Session before (Thu Jul 2): +1.0%, 0.3x its typical daily move then" in row


def test_a_typical_move_or_a_session_that_cannot_be_measured_says_why():
    move = replace(
        FACTS.move,
        typical=Gap(Missing.SHORT_MOVE_HISTORY),
        change_before=Gap(Missing.NO_BAR, date(2026, 7, 2)),
    )

    post = render_post(_pending(), facts=replace(FACTS, move=move))

    why = "typical daily move n/a: under 120 earlier sessions to say what is typical"
    assert why in _note(post)[2] and why in _rows(post)["Price response"]
    assert "Session before (Thu Jul 2): n/a: no bar stored for Thu Jul 2" in _rows(post)["Price response"]
    assert _note(post)[0].endswith("the price is up 25.0%.**")


def test_facts_that_could_not_be_read_say_so():
    post = render_post(_pending())

    assert "could not be read" in _rows(post)["Activity"]
    assert "could not be read" in _rows(post)["Price response"]
    assert _note(post)[0] == (
        "**150 mentions, and their history could not be read; the price is up 25.0%.**"
    )


def test_a_confirmed_earnings_date_is_not_marked_estimated_and_names_the_session():
    facts = _facts(next_earnings=NextEarningsFact(date=date(2026, 8, 4), estimated=False, time_of_day="after_hours"))

    text = _text(render_post(_pending(facts)))

    assert "Next earnings: Aug 4, 2026 (after the close)\n" in text and "**Earnings:**" not in text


def test_every_optional_fact_unavailable_says_why():
    post = render_post(_pending(_facts(price_move=GONE, next_earnings=GONE)), facts=FACTS)

    assert post.layout is not None
    assert "Price unavailable: quote vendor down" in post.layout.panel
    assert "Next earnings unavailable: quote vendor down" in post.layout.panel
    assert "**Price response:** unavailable: quote vendor down" in _note(post)
    assert _note(post)[-1] == "**Earnings:** unavailable: quote vendor down"
    assert "Price: unavailable: quote vendor down" in _rows(post)["Price response"]
    assert not any("price as of" in part for part in post.layout.as_of)


def test_every_time_shown_is_discord_timestamp_markup_and_a_date_is_not():
    shown = _text(render_post(_pending(), _track_record(), facts=FACTS))

    assert {int(unix) for unix in STAMP.findall(shown)} == {_unix(T0), _unix(QUOTE_AT)}
    assert not CLOCK_TIME.search(STAMP.sub("", shown))  # no clock time outside the markup


@pytest.mark.parametrize("facts", [FACTS, AlertFacts()])
def test_an_alert_has_no_advice_no_emoji_and_calls_nothing_unusual(facts):
    text = _text(render_post(_pending(fired=("mention_surge", "rank_jump")), _track_record(), facts=facts))

    for word in ("buy", "sell", "target", "should", "position", "unusual", "because", "benchmark", "volume"):
        assert word not in text.lower()
    assert all(ord(character) < 0x2000 for character in text)


# -- the Track record ------------------------------------------------------------------------


def test_the_track_record_shows_both_measures_at_every_horizon_and_how_many_cases_are_live():
    value = _record_row(render_post(_pending(), _track_record()))

    assert value.splitlines()[1].startswith("120 cases, 8 live")
    header = next(line for line in value.splitlines() if "1d" in line)
    assert all(horizon in header for horizon in ("1d", "5d", "20d"))
    assert "-1.2%" in value and "SPY" in value  # direction: the median excess return over SPY
    assert "25%" in value and "7%" in value  # move size: the share at 2x, and the ordinary share
    assert "0.9x" in value  # and the median multiple
    assert re.search(r"Outcomes\s+45\s+45\s+45", value)


def test_the_track_record_is_a_compact_block_a_phone_can_show():
    block = _record_row(render_post(_pending(), _track_record())).split("```")[1]

    assert max(len(line) for line in block.splitlines()) <= 30


def test_a_track_record_with_large_moves_fits_a_phone():
    records = [record.model_copy(update={"median_excess": -0.123}) for record in _track_record()]

    block = _record_row(render_post(_pending(), records)).split("```")[1]

    assert re.search(r"vs SPY\s+-12.3%\s+-12.3%\s+-12.3%", block)
    assert max(len(line) for line in block.splitlines()) <= 30


def test_a_horizon_below_thirty_outcomes_says_too_few_cases_and_shows_no_numbers_for_it():
    thin = _track_record()
    thin[2] = thin[2].model_copy(update={"outcomes": 29, "share_at_2x": 0.9, "median_excess": 0.5})

    value = _record_row(render_post(_pending(), thin))

    assert "20d: too few cases (29 Outcomes" in value
    assert "90%" not in value and "+50" not in value
    block = value.split("```")[1]
    assert "20d" not in block and "5d" in block  # the horizons with enough cases keep their numbers


def test_a_horizon_with_few_move_sizes_shows_few_for_the_shares_but_keeps_the_excess_and_count():
    # 40 Outcomes but 15 without a move size: 25 are sized, under 30.
    thin = _track_record(outcomes=40)
    thin[1] = thin[1].model_copy(update={"no_move_size": 15})

    post = render_post(_pending(), thin)

    value = _record_row(post)
    block = value.split("```")[1]
    assert re.search(r"2x\+\s+25%\s+few\s+25%", block)
    assert re.search(r"ordinary\s+7%\s+few\s+7%", block)
    assert re.search(r"x typical\s+0.9x\s+few\s+0.9x", block)
    assert re.search(r"vs SPY\s+-1.2%\s+-1.2%\s+-1.2%", block)  # direction rests on every Outcome
    assert re.search(r"Outcomes\s+40\s+40\s+40", block)
    assert "few: too few cases (30 needed) with a known typical move." in value
    assert max(len(line) for line in block.splitlines()) <= 30
    assert "**Track record:** too few cases with a known typical move (30 needed); median -1.2%" in _text(post)


def test_exactly_thirty_sized_outcomes_are_enough_for_the_shares():
    record = _track_record(outcomes=32)[0].model_copy(update={"no_move_size": 2})

    value = _record_row(render_post(_pending(), [record]))

    assert "few" not in value and "25%" in value


def test_cases_without_a_move_size_are_counted_in_the_table():
    value = _record_row(render_post(_pending(), _track_record()))

    assert re.search(r"no size\s+2\s+2\s+2", value)
    assert "no size: cases with too little price history" in value


def test_no_size_row_is_left_out_when_every_case_has_one():
    records = [r.model_copy(update={"no_move_size": 0}) for r in _track_record()]

    assert "no size" not in _record_row(render_post(_pending(), records))


def test_every_horizon_too_thin_shows_only_too_few_cases():
    post = render_post(_pending(), _track_record(outcomes=10))

    value = _record_row(post)
    assert value.count("too few cases") == 3
    assert "```" not in value
    assert "**Track record:** too few cases (10 Outcomes in 5 days, 30 needed)" in _note(post)


def test_no_track_record_says_so_and_is_not_shown_as_zero():
    value = _record_row(render_post(_pending()))

    assert "Not measured yet" in value
    assert "0%" not in value and "0 cases" not in value


def test_failed_track_record_read_does_not_claim_none_measured():
    post = render_post(_pending(), track_record_failed=True)

    assert "could not be read" in _record_row(post) and "Not measured" not in _text(post)


def test_a_missing_measure_is_labelled_not_shown_as_zero():
    bare = [
        r.model_copy(update={"share_at_2x": None, "ordinary_share": None, "median_multiple": None, "median_excess": None})
        for r in _track_record()
    ]

    value = _record_row(render_post(_pending(), bare))

    assert "n/a" in value and "not measurable" in value
    assert "0.0%" not in value and "+0.0" not in value


def test_cases_that_could_not_be_priced_are_counted():
    value = _record_row(render_post(_pending(), _track_record()))

    assert re.search(r"unpriced\s+3\s+3\s+3", value)
    assert "unpriced: cases with a price bar missing." in value


def test_the_track_record_row_of_an_alert_says_how_to_read_each_measure():
    post = render_post(_pending(), _track_record())

    (row,) = [row for row in post.layout.rows if row.label == "Track record"]
    assert row.text.endswith(
        "\n-# vs SPY: median excess return. 2x+: share of cases that moved 2x typical or more; ordinary: the "
        "same stocks' usual share. x typical: median multiple."
    )


def test_a_short_track_record_still_explains_every_mark_and_count():
    records = _track_record()
    records[0] = records[0].model_copy(update={"median_excess": None})
    records[1] = records[1].model_copy(update={"no_move_size": 20})

    lines = rs_bot.render._track_record_text(records, False, brief=True).split("\n")

    assert lines[0] == "120 cases, 8 live"
    assert lines[-1] == (
        "n/a: not measurable; few: under 30 with a known typical move; "
        "1d/5d/20d: no size 2/20/2 (move unknown); unpriced 3/3/3 (no bar)"
    )
    assert "no size" not in lines[-2] and "unpriced" not in "".join(lines[:-1])


def test_a_payload_without_the_prior_day_still_says_only_what_was_measured():
    pending = _pending(rank_24h_ago=None, mentions_24h_ago=None, rank_gain=None, mention_ratio=None)

    post = render_post(pending, facts=FACTS)

    assert post.layout is not None
    assert post.layout.header == "**GME** at rank #12 with 150 mentions"
    assert "Mentions: 150, no reading a day earlier" in _rows(post)["Activity"]
    assert "Rank: #12, no rank a day earlier" in _rows(post)["Activity"]


# -- older payload versions ------------------------------------------------------------------


@pytest.mark.parametrize("version", [1, 2])
def test_a_stored_older_payload_still_renders_typed_without_volume_or_benchmark(version):
    pending = _pending()
    stored_facts = pending.alert.payload["facts"] | {
        "volume": {
            "status": "ok", "volume": 3_000_000, "average_volume": 1_000_000.0,
            "sessions": 20, "ratio": 3.0, "intraday": True,
        },
        "benchmark": {"status": "ok", "symbol": "SPY", "price": 500.0, "quote_time": "2026-07-06T14:30:00Z"},
        "recent_filings": {"status": "ok", "window_days": 14, "filings": []},
    }
    old = PendingAlert(
        id=42,
        alert=pending.alert.model_copy(
            update={"payload": pending.alert.payload | {"version": version, "facts": stored_facts}}
        ),
    )

    post = render_post(old, _track_record())

    assert list(_rows(post)) == ROWS
    assert "$12.50" in _text(post)
    assert "3,000,000" not in _text(post) and "500.00" not in _text(post)


def test_new_payloads_are_written_as_version_3():
    assert _pending().alert.payload["version"] == 3


# -- a reply in the Alert's thread -----------------------------------------------------------

POPULARITY_FIGURES = PopularityFigures(rank=12, mentions=150, rank_24h_ago=70, mentions_24h_ago=40)
REPLY_FACTS = ReplyFacts(
    name="GameStop Corp",
    price=PriceSection(None),
    earnings=NextEarningsFact(date=date(2026, 8, 4), estimated=True),
)
STRONGER = {"strength_before": 0.8, "strength_after": 0.97}


def _replied(trigger: str = POPULARITY_SURGE, **payload) -> Post:
    reply = _reply(**payload)
    reply = reply.model_copy(update={"alert": reply.alert.model_copy(update={"trigger": trigger})})
    return render_reply(reply, REPLY_FACTS)


def _header_and_panel(post: Post) -> tuple[str, list[str]]:
    header, panel, *_ = _sent(post)
    (inside,) = panel["components"]
    return header["content"], inside["content"].split("\n")


def test_a_reply_reads_header_panel_one_row_and_source_line():
    post = _replied(new_rules=("rank_jump",), figures=POPULARITY_FIGURES)

    header, panel, rows, source = _sent(post)
    assert header["content"] == "**GME** Popularity surge rank jump rule now fired"
    assert panel["accent_color"] == discord.Colour.blue().value
    assert panel["components"][0]["content"].split("\n") == [
        "**GME** · GameStop Corp",
        "Price unavailable: no daily bars are stored",
        "Next earnings: Aug 4, 2026, estimated",
        "Mentions: 150, 40 a day earlier",
        "Rank: #12, #70 a day earlier",
    ]
    (row,) = rows["items"]
    assert (row["label"], row["description"], row["expanded"]) == (
        "Activity since the Alert", "150 mentions, rank #12", False,
    )
    assert row["components"][0]["content"].split("\n") == [
        "The rank jump rule also fired now; the Alert did not carry it.",
        "- Rank jump: #70 to #12",
        "-# Mentions are counted on Reddit, and rank #1 is the most mentioned stock.",
    ]
    assert source["content"] == f"-# Popularity as of <t:{_unix(REPLY_AT)}:f> · alert #43"
    assert "embed" not in post.message() and "content" not in post.message()


@pytest.mark.parametrize(
    ("payload", "header", "explains_strength"),
    [
        ({"first_of_trigger": True}, "Popularity surge also fired", False),
        ({"new_rules": ("rank_jump",)}, "Popularity surge rank jump rule now fired", False),
        (
            {"new_rules": ("mention_surge", "rank_jump")},
            "Popularity surge mention surge and rank jump rules now fired",
            False,
        ),
        (STRONGER, "Popularity surge strength up to percentile 97", True),
        (
            {"new_rules": ("rank_jump",), **STRONGER},
            "Popularity surge rank jump rule now fired and strength up to percentile 97",
            True,
        ),
        ({"first_of_trigger": True, **STRONGER}, "Popularity surge also fired and strength up to percentile 97", True),
    ],
)
def test_each_kind_of_escalation_reads_correctly_alone_and_together(payload, header, explains_strength):
    said, panel = _header_and_panel(_replied(figures=POPULARITY_FIGURES, **payload))

    assert said == f"**GME** {header}"
    assert [line for line in panel if line.startswith("Strength:")] == (
        [
            "Strength: percentile 97, up from 80, ranking how far from normal this is among Popularity surge "
            "hits of the 30 days before."
        ]
        if explains_strength
        else []
    )
    assert not any("details were not stored" in line for line in panel)


def test_a_strength_with_nothing_earlier_names_no_earlier_figure():
    _, panel = _header_and_panel(_replied(strength_after=0.97))

    assert panel[-1].startswith("Strength: percentile 97, ranking how far")


def test_a_popularity_reply_on_another_triggers_alert_says_what_its_rules_saw():
    post = _replied(first_of_trigger=True, new_rules=("mention_surge", "rank_jump"), figures=POPULARITY_FIGURES)

    row = _rows(post)["Activity since the Alert"]
    assert "- Mention surge: 150 mentions vs 40 a day ago\n- Rank jump: #70 to #12\n" in row
    assert "the Alert did not carry it" not in row


def test_a_volume_reply_on_another_triggers_alert_keeps_every_figure():
    post = _replied(VOLUME_SURGE, first_of_trigger=True, new_rules=("unusual_volume",), figures=volume_figures())

    header, panel = _header_and_panel(post)
    assert header == "**GME** Volume surge also fired"
    assert _sent(post)[1]["accent_color"] == VOLUME_COLOUR
    assert panel[1] == "$20.14, +0.4% today (SPY +0.2%)"
    assert panel[3] == f"Shares: 2.1M by <t:{_unix(HIT)}:t>, 6.2x the 340.0K normal by then"
    finding, *lines = _rows(post)["Activity since the Alert"].split("\n")
    assert finding == "2.1M shares, 6.2x normal by this time of day"
    assert lines[0] == "GME has traded 6.2x its normal volume for this time of day,"
    assert lines[1] == "while its price is little changed."
    assert lines[2] == f"- Unusual volume: 2.1M shares by <t:{_unix(HIT)}:t> vs a normal 340.0K"
    assert lines[-1].startswith("-# Volume is compared with the same time of day")
    assert f"-# Price and volume as of <t:{_unix(REPLY_AT)}:f>" in _text(post)


def test_a_price_move_reply_within_volume_surge_gives_its_numbers():
    post = _replied(VOLUME_SURGE, new_rules=("price_move",), figures=volume_figures(price_move=True))

    assert _header_and_panel(post)[0] == "**GME** Volume surge price move rule now fired"
    row = _rows(post)["Activity since the Alert"]
    assert "The price move rule also fired now; the Alert did not carry it.\n" in row
    assert "- Price move: +6.9% against SPY, 2.3x its typical daily move" in row


@pytest.mark.parametrize("trigger", [POPULARITY_SURGE, VOLUME_SURGE])
def test_a_reply_without_stored_details_says_so(trigger):
    post = _replied(trigger)

    header, panel = _header_and_panel(post)
    assert header.endswith(" escalated")
    assert panel[-1] == "It escalated; the details were not stored."
    assert marked_row_id(post) == 43


def test_a_reply_never_calls_a_stock_unusual_or_advises():
    post = _replied(VOLUME_SURGE, first_of_trigger=True, figures=volume_figures(price_move=True), **STRONGER)

    text = _text(post).lower().replace("unusual volume", "")
    for word in ("unusual", "buy", "sell", "should", "target"):
        assert word not in text


def test_a_reply_that_is_not_an_escalation_payload_falls_back():
    pending = PendingAlert(
        id=44,
        alert=Alert(symbol="GME", trigger="popularity_surge", triggered_at=T0, payload={"junk": 1}, reply_to=42),
    )

    embed = render_reply(pending).embed

    assert _row_id(embed) == 44
    assert not embed.fields


# -- limits and fallbacks --------------------------------------------------------------------


GENERIC_PENDING = PendingAlert(
    id=7,
    alert=Alert(
        symbol="SPY",
        trigger="volume_threshold",
        triggered_at=T0,
        payload={"volume": 750_000, "threshold": 500_000},
    ),
)


def _assert_generic(embed, pending: PendingAlert) -> None:
    assert pending.alert.symbol in embed.title and pending.alert.trigger in embed.title
    assert embed.timestamp == pending.alert.triggered_at
    assert str(pending.alert.payload) == embed.description
    assert f"alert #{pending.id}" in embed.footer.text
    assert not embed.fields


def test_other_triggers_get_the_generic_embed():
    _assert_generic(render(GENERIC_PENDING), GENERIC_PENDING)


def test_unparseable_popularity_surge_payload_falls_back():
    pending = PendingAlert(
        id=9,
        alert=Alert(symbol="GME", trigger="popularity_surge", triggered_at=T0, payload={"rank": 1}),
    )
    _assert_generic(render(pending), pending)


def test_render_failure_falls_back_to_generic_embed(monkeypatch):
    def poisoned(*args):
        raise RuntimeError("planted render fault")

    monkeypatch.setattr(rs_bot.render, "_price_lines", poisoned)
    pending = _pending()
    _assert_generic(render(pending, _track_record()), pending)


def test_a_post_over_discords_limits_falls_back_to_the_generic_embed():
    pending = _pending(_facts(price_move=FactUnavailable(reason="x" * 1500)))

    _assert_generic(render(pending, _track_record()), pending)


@pytest.mark.parametrize("size", [5000, 10])
def test_generic_embed_clips_a_huge_payload(size):
    pending = PendingAlert(
        id=1,
        alert=Alert(symbol="X", trigger="t", triggered_at=T0, payload={"k": "v" * size}),
    )
    assert len(render(pending).description) <= 4096


def test_every_post_names_its_row_so_history_can_identify_it():
    typed = _pending()  # id 42
    posts = {
        "layout": render_post(typed, _track_record()),
        "volume layout": render_post(_volume()),
        "generic trigger": render_post(GENERIC_PENDING),
        "last-attempt plain": render_generic_post(typed),
        "unparseable": render_post(
            PendingAlert(
                id=9, alert=Alert(symbol="G", trigger="popularity_surge", triggered_at=T0, payload={})
            )
        ),
    }

    assert {name: marked_row_id(post) for name, post in posts.items()} == {
        "layout": 42,
        "volume layout": 44,
        "generic trigger": 7,
        "last-attempt plain": 42,
        "unparseable": 9,
    }


def test_a_marker_is_matched_as_a_whole_id_and_only_at_the_start_of_the_footer():
    def embed(footer: str | None) -> discord.Embed:
        made = discord.Embed(title="x")
        return made if footer is None else made.set_footer(text=footer)

    assert _row_id(embed("alert #12")) == 12
    assert _row_id(embed("alert #12 | rule v1 | quote 2026-07-06 14:30 UTC")) == 12
    assert _row_id(embed("alert #12x")) is None
    assert _row_id(embed("see alert #12")) is None
    assert _row_id(embed(None)) is None




# --- Volume surge ---------------------------------------------------------------------------


def _volume(figures=None) -> PendingAlert:
    return PendingAlert(id=44, alert=volume_alert(figures))


VOLUME_FACTS = AlertFacts(
    name="Example Industries",
    move=MoveFacts(
        day=date(2026, 7, 6), typical=0.03, day_before=date(2026, 7, 2), change_before=0.01, typical_before=0.03
    ),
    volume=VolumeFacts(usual=UsualRange(900_000, 1_800_000), at_high=False),
)


def _volume_post(figures=None, track_record=(), *, facts=VOLUME_FACTS, **kwargs) -> Post:
    return render_post(_volume(figures), track_record, facts=facts, **kwargs)


def test_a_volume_alert_reads_header_panel_note_rows_and_source_line():
    post = _volume_post()

    header, panel, note, rows, source = post.layout.view().to_components()
    at = _unix(HIT)
    assert header["content"] == "**ABCD** volume at 6.2x normal for this time of day"
    assert panel["accent_color"] == 0xD28E05
    assert panel["components"][0]["content"] == (
        "**ABCD** · Example Industries\n$20.14, +0.4% from the previous close\n"
        "Next earnings: Feb 4, 2027, estimated"
    )
    assert note["content"].split("\n") == [
        "**Volume is 6.2x normal for this time of day; the price has barely moved.**",
        f"**Activity:** 2.1M shares by <t:{at}:t>, 6.2x its normal 340.0K by then",
        "**Price response:** +0.4% from the previous close, 0.1x its typical daily move of 3.0%",
        "**Track record:** Volume only: Not measured yet for this Trigger version.",
    ]
    assert [row["label"] for row in rows["items"]] == VOLUME_ROWS
    assert source["content"] == f"-# Price and volume as of <t:{at}:f> · alert #44"
    assert marked_row_id(post) == 44


def test_the_volume_rows_keep_every_figure_and_say_how_to_read_them():
    rows = _rows(_volume_post(volume_figures(price_move=True)))

    at = _unix(HIT)
    assert rows["Activity"].startswith("2.1M shares, already above its usual full-day range\n")
    assert "The usual full day is 900.0K to 1.8M shares." in rows["Activity"]
    for said in (
        "Price: $21.56, +7.1% today (SPY +0.2%)",
        "Against SPY: +6.9%, 2.3x its typical daily move",
        f"As of <t:{at}:f>",
        "Session before (Thu Jul 2): +1.0%",
    ):
        assert said in rows["Price response"]
    for said in (
        "Volume surge v1",
        f"- Unusual volume: 2.1M shares by <t:{at}:t> vs a normal 340.0K",
        "- Price move: +6.9% against SPY, 2.3x its typical daily move",
    ):
        assert said in rows["Trigger criteria"]
    assert rows["Trigger criteria"].startswith("Unusual volume and Price move fired\n")
    for text in rows.values():
        assert text.split("\n")[-1].startswith("-# ")


@pytest.mark.parametrize(
    ("figures", "said"),
    [
        (volume_figures(), "the price has barely moved"),
        (volume_figures(change=0.045), "the price is up 4.5%"),
        (volume_figures(price_move=True), "the price has made a notable move, up 7.1%"),
        # A price move against a market that moved the other way.
        (
            volume_figures(price_move=True, change=-0.01, benchmark_change=0.06),
            "the price has made a notable move against SPY, down 7.0%",
        ),
        (
            volume_figures(change=None, move_multiple=None, price_missing="no_previous_close"),
            "the price change could not be measured",
        ),
        (volume_figures(typical_move=None, move_multiple=None, price_missing="no_typical_move"), "the price is up 0.4%"),
        (
            volume_figures(benchmark_change=None, move_multiple=None, price_missing="no_benchmark_reading"),
            "the price has barely moved",
        ),
    ],
)
def test_the_volume_conclusion_says_what_the_price_did(figures, said):
    assert _note(_volume_post(figures))[0] == f"**Volume is 6.2x normal for this time of day; {said}.**"


def test_the_volume_conclusion_says_a_three_month_high_and_a_move_that_came_first():
    move = replace(VOLUME_FACTS.move, change_before=-0.09)
    facts = replace(VOLUME_FACTS, move=move, volume=VolumeFacts(usual=Gap(Missing.SHORT_VOLUME_HISTORY), at_high=True))

    post = _volume_post(facts=facts)

    assert _note(post)[0] == (
        "**Volume is at a three-month high; the price moved first, down 9.0% in the session before.**"
    )
    assert "Usual full day: unavailable, too little history" in _rows(post)["Activity"]


def test_a_notable_move_the_session_before_is_still_said_on_a_price_move_against_spy():
    facts = replace(VOLUME_FACTS, move=replace(VOLUME_FACTS.move, change_before=-0.09))
    figures = volume_figures(price_move=True, change=-0.01, benchmark_change=0.06)

    assert "the price moved first, down 9.0% in the session before" in _note(_volume_post(figures, facts=facts))[0]


def test_a_price_that_could_not_be_compared_says_why():
    post = _volume_post(volume_figures(benchmark_change=None, move_multiple=None, price_missing="no_benchmark_reading"))

    assert "not compared with SPY: no SPY reading at that time" in _note(post)[2]
    assert "Against SPY" not in _rows(post)["Price response"]


def test_volume_facts_that_could_not_be_read_say_so():
    post = _volume_post(facts=AlertFacts())

    assert "Usual full day: unavailable, it could not be read" in _rows(post)["Activity"]
    assert "Session before: unavailable, it could not be read" in _rows(post)["Price response"]


def test_an_unavailable_earnings_date_is_a_fact_of_the_note():
    alert = volume_alert()
    payload = {**alert.payload, "next_earnings": GONE.model_dump(mode="json")}
    post = render_post(PendingAlert(id=44, alert=alert.model_copy(update={"payload": payload})))

    assert _note(post)[-1] == "**Earnings:** unavailable: quote vendor down"
    assert "Next earnings unavailable: quote vendor down" in _text(post)


def test_the_activity_row_holds_its_graph_and_the_post_sends_both():
    main, today = PostImage("sessions.png", b"a", "five days"), PostImage("today.png", b"b", "today")

    post = _volume_post(graph=main, activity_graph=today)

    assert post.images == (main, today)
    assert [row.graph for row in post.layout.rows] == [today, None, None, None]


def _volume_record(kind: str = "volume_only", *, outcomes: int = 45, rest: int = 120) -> list[TrackRecord]:
    update = {
        "trigger": "volume_surge", "rule_version": "1", "kind": kind, "rest_of_day_cases": rest,
        "rest_of_day_median_excess": 0.004 if rest else None, "rest_of_day_share_beating": 0.55 if rest else None,
    }
    return [record.model_copy(update=update) for record in _track_record(outcomes)]


@pytest.mark.parametrize(("price_move", "label"), [(False, "Volume only"), (True, "Volume with a price move")])
def test_a_volume_alert_shows_the_track_record_of_its_kind_with_the_rest_of_the_day(price_move, label):
    records = _volume_record("price_move" if price_move else "volume_only")

    post = _volume_post(volume_figures(price_move=price_move), records)

    assert f"Track record: {label.lower()}" in _rows(post)
    finding, kind, *lines = _record_row(post).split("\n")
    assert finding == "25% moved 2x typical in 5 days, ordinary 7%" and kind == f"{label} cases"
    assert re.fullmatch(r"\d+ cases, \d+ live \(the rest replayed from history\)", lines[0])
    assert lines[1] == "Rest of that day: median +0.4% vs SPY, 55% beat it (120 cases)"
    table = lines[lines.index("```") + 1 : lines.index("```", lines.index("```") + 1)]
    assert table[0].split() == ["1d", "5d", "20d"] and max(len(row) for row in table) <= 30
    assert _note(post)[3].startswith(f"**Track record:** {label}: ")


@pytest.mark.parametrize("rest", [0, 29])
def test_a_volume_track_record_says_too_few_cases_below_thirty(rest):
    text = _record_row(_volume_post(track_record=_volume_record(outcomes=29, rest=rest)))

    assert text.startswith("Too few cases (29 Outcomes")
    assert f"Rest of that day: too few cases ({rest} cases, 30 needed)" in text
    assert "1d: too few cases (29 Outcomes, 30 needed)" in text and "```" not in text


def _record_finding(post: Post) -> str:
    return _record_row(post).split("\n")[0]


@pytest.mark.parametrize(("price_move", "kind"), [(False, "volume_only"), (True, "price_move")])
def test_a_volume_track_record_finding_is_no_longer_than_the_popularity_ones(price_move, kind):
    every_case = {"share_at_2x": 1.0, "ordinary_share": 1.0}

    def findings(shares: list[TrackRecord], thin: list[TrackRecord], shown) -> tuple[str, str]:
        return tuple(
            _record_finding(shown([r.model_copy(update=every_case) for r in records])) for records in (shares, thin)
        )

    popularity = findings(_track_record(), _track_record(outcomes=29), lambda r: render_post(_pending(), r))
    volume = findings(
        _volume_record(kind),
        _volume_record(kind, outcomes=29),
        lambda r: _volume_post(volume_figures(price_move=price_move), r),
    )

    longest = max(len(finding) for finding in popularity)
    assert volume[0] == "100% moved 2x typical in 5 days, ordinary 100%"
    assert volume[1].startswith("Too few cases (29 Outcomes")
    assert all(len(finding) <= longest for finding in volume)


def test_a_popularity_track_record_has_no_rest_of_day_line():
    assert "Rest of that day" not in _record_row(render_post(_pending(), _track_record()))


def test_a_volume_alert_never_advises():
    for price_move in (False, True):
        text = _text(_volume_post(volume_figures(price_move=price_move))).lower()
        for word in ("buy", "sell", "target", "should", "position", "unusual:", "because of"):
            assert word not in text


def _widest_row(value: str) -> int:
    return max(len(row) for row in value.split("```")[1].split("\n"))


def test_past_hits_with_large_moves_fit_a_phone():
    hits = [
        PastHit(trigger, day, T0, "", posted, replied, moves)
        for trigger, day, posted, replied, moves in [
            (VOLUME_SURGE, date(2026, 12, 17), True, False, (-0.123, 0.456, -0.789)),
            (VOLUME_SURGE, date(2026, 12, 16), False, True, (1.5, -0.999, 12.34)),
            (POPULARITY_SURGE, date(2026, 11, 3), False, False, (1.5, -0.999, 12.34)),
        ]
    ]

    _, value = past_hits_field(hits, {POPULARITY_SURGE: None, VOLUME_SURGE: None}, T0)

    assert _widest_row(value) <= 30
    assert [row.split() for row in value.split("```")[1].split("\n")[1:-1]] == [
        ["1d", "5d", "20d"],
        ["V", "Dec", "17*", "-12.3%", "+45.6%", "-78.9%"],
        ["V", "Dec", "16+", "+150%", "-99.9%", "+1234%"],
        ["P", "Nov", "3", "+150%", "-99.9%", "+1234%"],
    ]


def test_a_price_table_with_large_moves_fits_a_phone():
    moves = tuple(Move(horizon, 1.234, -0.123, 12.3) for horizon in (1, 5, 20))

    _, value = price_field(PriceReading(date(2026, 12, 21), 42.1, 0, False, moves))

    assert _widest_row(value) <= 30
    assert value.split("\n")[2].split() == ["1d", "+123%", "-12.3%", "12.3x"]
