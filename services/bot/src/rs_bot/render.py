"""Alert -> finished post, from the alert row plus the Track record and the facts read as of
its poll, and Report -> finished post (text and chart), from the readings of stored data. The
bot never calls a vendor: what a Trigger judged was written into the Alert's payload.

An Alert is in Discord's component layout (`layout`): a header line, a panel with the price,
its main graph (read and drawn by `graphs`), a note with a conclusion and labelled facts,
rows that open for the figures, and a source line. A reply in an Alert's thread (`reply_to`
set) is a short embed saying which Trigger escalated and why. Every time is Discord timestamp
markup, so each reader sees their own zone; a date without a time is shown as a date. Any
other Trigger, a payload that does not parse, any render exception or a post over Discord's
limits falls back to the generic embed: an alert can be render-ugly, never render-poisoned.

Discord caps an embed at 25 fields, 256-char names, 1024-char values and 6000
characters in all. Fields are clipped and, if the total is still over, dropped
from the end, so the same alert always renders the same embed.

`paper_render`, beside this module, is the rest of the rendering layer: what paper trading says.
"""

import io
import logging
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from enum import StrEnum
from typing import Any, Protocol

import discord

from rs_analysis.alert_note import (
    PriceResponse,
    move_size,
    price_response,
)
from rs_analysis.intraday import STALE_AFTER, PriceToday, VolumeToday
from rs_analysis.options import (
    NoOpenInterest,
    NoPricedIn,
    OptionsActivity,
    PricedIn,
)
from rs_analysis.outcomes import HORIZONS, MIN_TYPICAL_SESSIONS
from rs_analysis.past_hits import NoMove, PastHit
from rs_analysis.popularity import ChartData, Normal, UsualRange
from rs_analysis.price import Gap, Missing, PriceReading, VolumeReading
from rs_analysis.volume_surge import volume_kind
from rs_bot.alert_facts import AlertFacts, MentionFacts, MoveFacts, VolumeFacts
from rs_bot.chart import draw_chart
from rs_bot.layout import (
    MAX_ROW_TEXT,
    VOLUME_COLOUR,
    Layout,
    PostImage,
    Row,
    check_finished,
    dollars,
    short_shares,
    source_marker,
)
from rs_bot.triggers import TRIGGER_LABELS, TRIGGER_LETTERS
from rs_domain import (
    BENCHMARK,
    EASTERN,
    POPULARITY_SURGE,
    TOO_FEW_CASES_BELOW,
    VOLUME_SURGE,
    Alert,
    EscalationPayload,
    FactUnavailable,
    IntradayReading,
    NextEarningsFact,
    OptionContract,
    PopularityFigures,
    PopularitySurgePayload,
    PriceMoveFact,
    TrackRecord,
    VolumeKind,
    VolumeSurgeFigures,
    VolumeSurgePayload,
    eastern_day,
)
from rs_persistence import PendingAlert
from rs_query import LatestPopularity

logger = logging.getLogger(__name__)

TRIGGER_TITLE = TRIGGER_LABELS[POPULARITY_SURGE]

_RULE_NAME = {
    "mention_surge": "Mention surge",
    "rank_jump": "Rank jump",
    "unusual_volume": "Unusual volume",
    "price_move": "Price move",
}
_KIND_LABELS = {VolumeKind.VOLUME_ONLY: "volume only", VolumeKind.PRICE_MOVE: "volume with a price move"}
_TIME_OF_DAY = {"pre_market": "before the open", "after_hours": "after the close"}

MAX_FIELDS = 25
MAX_NAME = 256
MAX_VALUE = 1024
MAX_DESCRIPTION = 4096
MAX_FOOTER = 2048
MAX_TOTAL = 6000
MAX_CHOICE = 100  # an autocomplete suggestion
MAX_COMPANY_NAME = 100
NOTE_HORIZON = 5  # the Track record horizon the note states
ELLIPSIS = "..."

PAPER_TRADE_PREFIX = "paper-trade:"


def paper_trade_button(symbol: str) -> discord.ui.Button:
    """A Report's Paper trade button, naming its stock (`trade_button` answers a press)."""
    return discord.ui.Button(
        label="Paper trade", style=discord.ButtonStyle.secondary, custom_id=f"{PAPER_TRADE_PREFIX}{symbol}"
    )


def paper_trade_view(symbol: str) -> discord.ui.View:
    """The button on its own, to send or edit a message with."""
    view = discord.ui.View(timeout=None)
    view.add_item(paper_trade_button(symbol))
    view.stop()  # only drawn: a view still listening would be kept for every message sent
    return view


@dataclass(frozen=True)
class Post:
    """A finished post: what delivery sends, looks for and records without knowing its shape.
    It is an `embed` or a `layout`."""

    embed: discord.Embed | None = None
    images: tuple[PostImage, ...] = ()
    paper_trade: str | None = None  # the stock its Paper trade button names, when it has one
    layout: Layout | None = None

    @property
    def embeds(self) -> tuple[discord.Embed, ...]:
        """As a sent message has them, so a post is asked for its marker as a message is."""
        return () if self.embed is None else (self.embed,)

    @property
    def components(self) -> Sequence[object]:
        """The top level of its layout, as a sent message has them."""
        return () if self.layout is None else self.layout.view().children

    def message(self, view: discord.ui.View | None = None, *, role_ids: Sequence[int] = ()) -> dict[str, Any]:
        """The arguments that send it, pinging `role_ids`, under `view` or else its Paper trade
        button alone. A file is read once when sent, so each call makes new ones."""
        message: dict[str, Any] = {}
        if self.layout is not None:
            message["view"] = self.layout.view(role_ids)  # which carries the ping itself
        else:
            message["embed"] = self.embed
            if role_ids:
                message["content"] = " ".join(f"<@&{role_id}>" for role_id in role_ids)
            if view is None and self.paper_trade is not None:
                view = paper_trade_view(self.paper_trade)
            if view is not None:
                message["view"] = view
        if self.images:
            message["files"] = [
                discord.File(io.BytesIO(image.data), filename=image.filename, description=image.description)
                for image in self.images
            ]
        return message

    def without_images(self) -> "Post":
        """The same text saying the image is unavailable, with none."""
        if self.layout is not None:
            return replace(self, layout=self.layout.without_images(), images=())
        assert self.embed is not None
        # A new embed: `Embed.copy` shares its list of fields with the original.
        embed = discord.Embed(title=self.embed.title, description=CHART_UNAVAILABLE)
        if self.embed.footer.text is not None:
            embed.set_footer(text=self.embed.footer.text)
        _add_fields(embed, [(field.name or "", field.value or "") for field in self.embed.fields])
        return replace(self, embed=embed, images=())


class Posted(Protocol):
    """What a marker is read from: a finished post, or a message Discord holds."""

    @property
    def embeds(self) -> Sequence[discord.Embed]: ...

    @property
    def components(self) -> Sequence[object]: ...


# Every post carries its row id as a marker: at the start of an embed's footer, or at the end of
# a layout's source line. Delivery finds the bot's own message for a row in channel history by
# it, because history reads do not reliably carry a send's nonce.
_FOOTER_ID = re.compile(r"alert #(\d+)(?: \||\Z)")


def footer_marker(row_id: int) -> str:
    return f"alert #{row_id}"


def _marker_texts(posted: Posted) -> Iterator[str]:
    """Every place in a post where a marker can be."""
    for embed in posted.embeds:
        yield embed.footer.text or ""
    if (marker := source_marker(posted.components)) is not None:
        yield marker


def marked_row_id(posted: Posted) -> int | None:
    """The row id a post's marker names, or None when it carries none."""
    for text in _marker_texts(posted):
        if match := _FOOTER_ID.match(text):
            return int(match.group(1))
    return None


# A thread Report's footer. It does not open with an Alert's marker, so neither is taken for the other.
_REPORT_FOOTER_ID = re.compile(r"report for alert #(\d+)")


def report_marker(alert_id: int) -> str:
    return f"report for alert #{alert_id}"


def marked_report_id(posted: Posted) -> int | None:
    """The Alert whose thread Report this post is, or None when it is not one."""
    for text in _marker_texts(posted):
        if match := _REPORT_FOOTER_ID.fullmatch(text):
            return int(match.group(1))
    return None


def render(
    pending: PendingAlert,
    track_record: Sequence[TrackRecord] = (),
    *,
    track_record_failed: bool = False,
    facts: AlertFacts | None = None,
    graph: PostImage | str | None = None,
    activity_graph: PostImage | str | None = None,
) -> Post:
    """`track_record` is the Trigger version's rows of the Alert's kind, one per horizon.
    `track_record_failed` says the read errored, so "none measured yet" is not claimed.
    `facts` is what an Alert shows beyond its payload, and `graph` its main graph or the line
    saying why it is missing. `activity_graph` is the same for a Volume surge Alert's
    Activity row."""
    try:
        return _render_full(
            pending, track_record, track_record_failed, facts or AlertFacts(), graph, activity_graph
        )
    except Exception:
        logger.exception(
            "render failed for alert id=%d - posting the generic fallback embed", pending.id
        )
        return render_generic(pending)


def _render_full(
    pending: PendingAlert,
    track_record: Sequence[TrackRecord],
    track_record_failed: bool,
    facts: AlertFacts,
    graph: PostImage | str | None,
    activity_graph: PostImage | str | None,
) -> Post:
    alert = pending.alert
    if alert.trigger not in (POPULARITY_SURGE, VOLUME_SURGE):
        return render_generic(pending)
    if alert.reply_to is not None:
        return Post(_render_reply(pending, EscalationPayload.model_validate(alert.payload)))
    if alert.trigger == VOLUME_SURGE:
        volume = VolumeSurgePayload.model_validate(alert.payload)
        layout = _volume_layout(
            pending, volume, track_record, track_record_failed, facts, activity_graph
        )
    else:
        popularity = PopularitySurgePayload.model_validate(alert.payload)
        layout = _popularity_layout(pending, popularity, track_record, track_record_failed, facts)
    return _layout_post(replace(layout, graph=graph), pending.id)


def _layout_post(layout: Layout, row_id: int) -> Post:
    """The finished post of a layout, which every one goes through: inside Discord's limits
    and found by its row id, or an error."""
    check_finished(layout)
    post = Post(layout=layout, images=layout.images)
    if marked_row_id(post) != row_id:
        raise ValueError("the post's marker does not read back")
    return post


# --- the Popularity Alert -----------------------------------------------------


def _popularity_layout(
    pending: PendingAlert,
    payload: PopularitySurgePayload,
    track_record: Sequence[TrackRecord],
    track_record_failed: bool,
    facts: AlertFacts,
) -> Layout:
    symbol = pending.alert.symbol
    price = payload.facts.price_move
    change = None if isinstance(price, FactUnavailable) else price.change_pct / 100
    move = facts.move
    size = None if move is None else move_size(change, move.typical)
    size_before = None if move is None else move_size(move.change_before, move.typical_before)
    response = price_response(change, size, size_before)
    record_finding, record_fact, record_text = _record_at(track_record, track_record_failed, payload.polled_at)

    note = [
        f"**{_activity_conclusion(payload.mentions, facts.mentions)}; "
        f"{_price_conclusion(response, change, move)}.**",
        f"**Activity:** {_activity_finding(payload, facts.mentions)}, rank #{payload.rank:,}",
        f"**Price response:** {_price_fact(price, move, size)}",
        f"**Track record:** {record_fact}",
    ]
    earnings = payload.facts.next_earnings
    if isinstance(earnings, FactUnavailable):
        note.append(f"**Earnings:** {_unavailable(earnings)}")

    source = [f"Popularity as of <t:{int(payload.polled_at.timestamp())}:f>"]
    if isinstance(price, PriceMoveFact):
        source.append(f"price as of <t:{int(price.quote_time.timestamp())}:f>")

    return Layout(
        header=_header(symbol, payload),
        panel=_panel(symbol, facts.name, _quoted(price), earnings),
        colour=discord.Colour.blue(),
        note="\n".join(note),
        rows=(
            _row(
                "Activity",
                _activity_finding(payload, facts.mentions),
                _activity_lines(payload, facts.mentions),
                "Normal is the median reading of the 14 days before; the high compares each day's highest.",
            ),
            _row(
                "Price response",
                _price_finding(change, size),
                _price_lines(price, move, size, size_before),
                "A typical daily move is how far the stock usually moves against SPY in a day.",
            ),
            _row(
                "Track record",
                record_finding,
                [record_text],
                _RECORD_HOW_TO_READ,
            ),
            _row(
                "Trigger criteria",
                " and ".join(_RULE_NAME[rule] for rule in payload.fired) + " fired",
                [f"{TRIGGER_TITLE} v{payload.rule_version}", *_rule_lines(payload)],
                "Each line shows what a rule saw and, in brackets, what it needed or how far it went.",
            ),
        ),
        as_of=tuple(source),
        marker=footer_marker(pending.id),
    )


def _row(
    label: str,
    finding: str,
    lines: Sequence[str],
    how_to_read: str,
    graph: PostImage | str | None = None,
) -> Row:
    return Row(label, clip(finding, MAX_ROW_TEXT), "\n".join([*lines, f"-# {how_to_read}"]), graph)


_RECORD_HOW_TO_READ = (
    "vs SPY: median excess return. 2x+: share that moved 2x typical or more. x typical: median multiple."
)


def _record_at(track_record: Sequence[TrackRecord], failed: bool, as_of: datetime) -> tuple[str, str, str]:
    """(the Track record row's finding, the note's sentence, what the open row holds)."""
    if any(record.computed_at > as_of for record in track_record):
        # Measured after the poll, so not the Alert's to show.
        said = "unavailable: the Track record was re-measured after this Alert's poll"
        return "Re-measured since this Alert", said, said
    finding, fact = _record_summary(track_record, failed)
    return finding, fact, _track_record_text(track_record, failed, explain=False)


def _header(symbol: str, payload: PopularitySurgePayload) -> str:
    prior = payload.mentions_24h_ago
    if "mention_surge" in payload.fired and prior:
        ratio = payload.mention_ratio or payload.mentions / prior
        return f"**{symbol}** mentions at {ratio:.1f}x yesterday's level"
    if "rank_jump" in payload.fired and payload.rank_24h_ago:
        return f"**{symbol}** up to rank #{payload.rank:,} from #{payload.rank_24h_ago:,} a day ago"
    return f"**{symbol}** at rank #{payload.rank:,} with {_mentions(payload.mentions)}"


def _quoted(price: PriceMoveFact | FactUnavailable) -> str:
    """The panel's line on the price."""
    if isinstance(price, FactUnavailable):
        return f"Price {_unavailable(price)}"
    return f"{dollars(price.last_price)}, {price.change_pct:+.2f}% from the previous close"


def _panel(symbol: str, name: str | None, quoted: str, earnings: NextEarningsFact | FactUnavailable) -> str:
    title = f"**{symbol}**" if name is None else f"**{symbol}** · {clip(name, MAX_COMPANY_NAME)}"
    if isinstance(earnings, FactUnavailable):
        following = f"Next earnings {_unavailable(earnings)}"
    else:
        following = f"Next earnings: {_earnings_date(earnings)}"
    return "\n".join([title, quoted, following])


def _activity_conclusion(mentions: int, found: MentionFacts | None) -> str:
    if found is None:
        return f"{_mentions(mentions)}, and their history could not be read"
    if found.at_high:
        return "Mentions are at a three-month high"
    if found.normal is None:
        return f"{_mentions(mentions)}, with {_NO_NORMAL}"
    if found.normal.mentions == 0:
        return f"{_mentions(mentions)} for a stock not normally discussed"
    return f"Mentions are {mentions / found.normal.mentions:.1f}x normal"


def _activity_finding(payload: PopularitySurgePayload, found: MentionFacts | None) -> str:
    said = _mentions(payload.mentions)
    if found is None:
        return f"{said}, normal could not be read"
    if found.normal is None:
        return f"{said}, {_NO_NORMAL}"
    if found.normal.mentions == 0:
        return f"{said}, not normally discussed"
    return f"{said}, {payload.mentions / found.normal.mentions:.1f}x its normal {found.normal.mentions:,}"


def _activity_lines(payload: PopularitySurgePayload, found: MentionFacts | None) -> list[str]:
    day_ago, rank_ago = payload.mentions_24h_ago, payload.rank_24h_ago
    if day_ago is None:
        compared = "no reading a day earlier"
    elif day_ago == 0:
        compared = "none a day earlier"
    else:
        ratio = payload.mention_ratio or payload.mentions / day_ago
        compared = f"{ratio:.1f}x the {day_ago:,} a day earlier"
    ranked = "no rank a day earlier" if rank_ago is None else f"from #{rank_ago:,} a day earlier"
    lines = [f"Mentions: {payload.mentions:,}, {compared}", f"Rank: #{payload.rank:,}, {ranked}"]
    if found is None:
        return [*lines, "Normal and the three-month high: unavailable, they could not be read"]
    if found.normal is None:
        lines.append(f"Normal: unavailable, {_NO_NORMAL}")
    else:
        lines.append(f"Normal: {_mentions(found.normal.mentions)}, rank #{found.normal.rank:,}")
    if found.highest is None:
        lines.append("Three-month high: unavailable, no polls are stored")
    else:
        day, most = found.highest
        most_of = "Highest day in three months" if found.covers_three_months else (
            "Under three months of polls are stored; highest day so far"
        )
        lines.append(f"{most_of}: {_mentions(most)} on {day_text(day)}")
    return lines


def _price_conclusion(response: PriceResponse, change: float | None, move: MoveFacts | None) -> str:
    match response:
        case PriceResponse.BARELY_MOVED:
            return "the price has barely moved"
        case PriceResponse.MOVED | PriceResponse.UNJUDGED:
            return f"the price is {_direction(change)}"
        case PriceResponse.NOTABLE:
            return f"the price has made a notable move, {_direction(change)}"
        case PriceResponse.MOVED_FIRST:
            assert move is not None and isinstance(move.change_before, float)  # what was judged
            return f"the price moved first, {_direction(move.change_before)} in the session before"
        case PriceResponse.MISSING:
            return "the price is unavailable"


def _direction(change: float | None) -> str:
    assert change is not None
    percent = f"{abs(change) * 100:.1f}%"
    return "unchanged" if percent == "0.0%" else f"{'up' if change > 0 else 'down'} {percent}"


def _size_text(move: MoveFacts | None, size: float | None) -> str:
    """What a change is held against, or why it cannot be."""
    if move is None:
        return "its typical daily move could not be read"
    return _against_typical(move.typical, size)


def _against_typical(typical: float | Gap, size: float | None) -> str:
    """A change of `size` typical daily moves, or why there is no typical one."""
    if isinstance(typical, Gap):
        return f"typical daily move n/a: {_why(typical)}"
    return f"{size:.1f}x its typical daily move of {typical:.1%}"


def _price_fact(price: PriceMoveFact | FactUnavailable, move: MoveFacts | None, size: float | None) -> str:
    if isinstance(price, FactUnavailable):
        return _unavailable(price)
    return f"{price.change_pct:+.2f}% from the previous close, {_size_text(move, size)}"


def _price_finding(change: float | None, size: float | None) -> str:
    if change is None:
        return "Price unavailable"
    said = f"{_signed_percent(change)} from the previous close"
    return said if size is None else f"{said}, {size:.1f}x typical"


def _price_lines(
    price: PriceMoveFact | FactUnavailable,
    move: MoveFacts | None,
    size: float | None,
    size_before: float | None,
) -> list[str]:
    if isinstance(price, FactUnavailable):
        lines = [f"Price: {_unavailable(price)}"]
    else:
        lines = [
            f"Price: {dollars(price.last_price)}, {price.change_pct:+.2f}% vs previous close "
            f"{dollars(price.previous_close)}",
            f"As of {when(price.quote_time)}",
        ]
    if move is None:
        return [*lines, "Typical daily move and the session before: unavailable, they could not be read"]
    if isinstance(price, FactUnavailable):
        typical = (
            f"n/a: {_why(move.typical)}" if isinstance(move.typical, Gap) else f"{move.typical:.1%}"
        )
        lines.append(f"Typical daily move: {typical}")
    else:
        lines.append(f"This move: {_size_text(move, size)}")
    return [*lines, _session_before_line(move, size_before)]


def _session_before_line(move: MoveFacts, size_before: float | None) -> str:
    before = move.change_before
    if isinstance(before, Gap):
        said = f"n/a: {_why(before)}"
    else:
        said = _signed_percent(before)
        if size_before is not None:
            said += f", {size_before:.1f}x its typical daily move then"
        elif isinstance(move.typical_before, Gap):
            said += f" (typical daily move n/a: {_why(move.typical_before)})"
    return f"Session before ({day_text(move.day_before)}): {said}"


def _record_summary(track_record: Sequence[TrackRecord], failed: bool) -> tuple[str, str]:
    """(the Track record row's finding, the note's sentence)."""
    if failed:
        return "Could not be read", "unavailable: the Track record could not be read"
    record = next((r for r in track_record if r.horizon == NOTE_HORIZON), None)
    if record is None:
        return "Not measured yet", "Not measured yet for this Trigger version."
    if record.too_few_cases:
        said = f"too few cases ({record.outcomes} Outcomes in {record.horizon} days, {TOO_FEW_CASES_BELOW} needed)"
        return said[0].upper() + said[1:], said
    median = "n/a" if record.median_excess is None else _signed_percent(record.median_excess)
    against = f"median {median} against {BENCHMARK}"
    if record.too_few_move_sizes:
        why = f"too few cases with a known typical move ({TOO_FEW_CASES_BELOW} needed)"
    elif record.share_at_2x is None or record.ordinary_share is None:
        why = "share moving 2x typical n/a: not measurable"
    else:
        share, ordinary = f"{record.share_at_2x:.0%}", f"{record.ordinary_share:.0%}"
        return (
            f"{share} moved 2x typical in {record.horizon} days, ordinary {ordinary}",
            f"{share} of {record.outcomes - record.no_move_size} cases moved 2x typical or more in {record.horizon} days, "
            f"against an ordinary {ordinary}; {against}.",
        )
    return f"Median {median} vs {BENCHMARK} in {record.horizon} days", f"{why}; {against} in {record.horizon} days."


# --- the Volume surge Alert ----------------------------------------------------


def _volume_layout(
    pending: PendingAlert,
    payload: VolumeSurgePayload,
    track_record: Sequence[TrackRecord],
    track_record_failed: bool,
    facts: AlertFacts,
    activity_graph: PostImage | str | None,
) -> Layout:
    symbol = pending.alert.symbol
    figures = payload.figures
    move, found = facts.move, facts.volume
    change = figures.change
    typical = _typical_of(figures, move)
    size = move_size(change, typical)
    size_before = None if move is None else move_size(move.change_before, move.typical_before)
    response = price_response(change, size, size_before)
    kind = _KIND_LABELS[volume_kind(figures.fired)].capitalize()
    record_finding, record_fact, record_text = _record_at(track_record, track_record_failed, figures.polled_at)

    note = [
        f"**{_volume_conclusion(figures, found)}; {_volume_price_conclusion(response, figures, move)}.**",
        f"**Activity:** {short_shares(figures.volume)} shares by {_clock_time(figures.polled_at)}, "
        f"{figures.volume_multiple:.1f}x its normal {short_shares(figures.normal_by_time)} by then",
        f"**Price response:** {_volume_price_fact(figures, typical, size)}",
        f"**Track record:** {kind}: {record_fact}",
    ]
    earnings = payload.next_earnings
    if isinstance(earnings, FactUnavailable):
        note.append(f"**Earnings:** {_unavailable(earnings)}")

    moved = "change unavailable" if change is None else f"{_signed_percent(change)} from the previous close"
    return Layout(
        header=f"**{symbol}** volume at {figures.volume_multiple:.1f}x normal for this time of day",
        panel=_panel(symbol, facts.name, f"{dollars(figures.price)}, {moved}", earnings),
        colour=discord.Colour(VOLUME_COLOUR),
        note="\n".join(note),
        rows=(
            _row(
                "Activity",
                _shares_finding(figures, found),
                _shares_lines(figures, found),
                "Volume is compared with the same time of day, because trading is heaviest near the open "
                "and the close.",
                activity_graph,
            ),
            _row(
                "Price response",
                _price_finding(change, size),
                _volume_price_lines(figures, typical, size, size_before, move),
                "A typical daily move is how far the stock usually moves against SPY in a day.",
            ),
            _row(
                "Track record",
                f"{kind}: {record_finding[0].lower()}{record_finding[1:]}",
                [f"{kind} cases", record_text],
                _RECORD_HOW_TO_READ,
            ),
            _row(
                "Trigger criteria",
                " and ".join(_RULE_NAME[rule] for rule in figures.fired) + " fired",
                [f"{TRIGGER_LABELS[VOLUME_SURGE]} v{payload.rule_version}", *_volume_rule_lines(figures)],
                "Each line shows what a rule saw when it fired.",
            ),
        ),
        as_of=(f"Price and volume as of <t:{int(figures.polled_at.timestamp())}:f>",),
        marker=footer_marker(pending.id),
    )


def _typical_of(figures: VolumeSurgeFigures, move: MoveFacts | None) -> float | Gap:
    """The typical daily move the Trigger judged with, or why it had none."""
    if figures.typical_move is not None:
        return figures.typical_move
    if move is not None and isinstance(move.typical, Gap):
        return move.typical
    return Gap(Missing.SHORT_MOVE_HISTORY)


def _volume_conclusion(figures: VolumeSurgeFigures, found: VolumeFacts | None) -> str:
    if found is not None and found.at_high:
        return "Volume is at a three-month high"
    return f"Volume is {figures.volume_multiple:.1f}x normal for this time of day"


def _volume_price_conclusion(
    response: PriceResponse, figures: VolumeSurgeFigures, move: MoveFacts | None
) -> str:
    change, against = figures.change, figures.benchmark_change
    # A price move fires on the move against the benchmark, which can be notable when the
    # price's own change is not. A notable move of its own in the session before is still said.
    own_notable = response in (PriceResponse.NOTABLE, PriceResponse.MOVED_FIRST)
    if "price_move" in figures.fired and not own_notable:
        assert change is not None and against is not None  # what a price move is judged on
        return f"the price has made a notable move against {BENCHMARK}, {_direction(change - against)}"
    if response is PriceResponse.MISSING:
        return "the price change could not be measured"
    return _price_conclusion(response, change, move)


def _volume_price_fact(figures: VolumeSurgeFigures, typical: float | Gap, size: float | None) -> str:
    why = None if figures.price_missing is None else _why_not_compared(figures.price_missing)
    if figures.change is None:
        return f"change unavailable: {why or 'it was not measured'}"
    said = f"{_signed_percent(figures.change)} from the previous close"
    said += f", {_against_typical(typical, size)}"
    if why is not None and figures.price_missing != "no_typical_move":
        said += f"; not compared with {BENCHMARK}: {why}"
    return said


def _volume_price_lines(
    figures: VolumeSurgeFigures,
    typical: float | Gap,
    size: float | None,
    size_before: float | None,
    move: MoveFacts | None,
) -> list[str]:
    lines = [
        f"Price: {_volume_price_line(figures)}",
        f"This move: {_volume_price_fact(figures, typical, size)}",
    ]
    change, against = figures.change, figures.benchmark_change
    if change is not None and against is not None and figures.move_multiple is not None:
        lines.append(
            f"Against {BENCHMARK}: {_signed_percent(change - against)}, "
            f"{figures.move_multiple:.1f}x its typical daily move"
        )
    lines.append(f"As of {when(figures.polled_at)}")
    if move is None:
        return [*lines, "Session before: unavailable, it could not be read"]
    return [*lines, _session_before_line(move, size_before)]


def _shares_finding(figures: VolumeSurgeFigures, found: VolumeFacts | None) -> str:
    said = f"{short_shares(figures.volume)} shares"
    if found is not None and isinstance(found.usual, UsualRange) and figures.volume > found.usual.high:
        return f"{said}, already above its usual full-day range"
    return f"{said}, {figures.volume_multiple:.1f}x normal by this time of day"


def _shares_lines(figures: VolumeSurgeFigures, found: VolumeFacts | None) -> list[str]:
    by_then = short_shares(figures.normal_by_time)
    lines = [
        f"Shares so far: {short_shares(figures.volume)} by {_clock_time(figures.polled_at)}, "
        f"{figures.volume_multiple:.1f}x the {by_then} typical by this time of day"
    ]
    if found is None:
        return [*lines, "Usual full day: unavailable, it could not be read"]
    usual = found.usual
    if isinstance(usual, Gap):
        return [*lines, f"Usual full day: unavailable, {_why(usual)}"]
    return [*lines, f"The usual full day is {short_shares(usual.low)} to {short_shares(usual.high)} shares."]


def _render_reply(pending: PendingAlert, payload: EscalationPayload) -> discord.Embed:
    """A short reply in the Alert's thread: which Trigger escalated, why and when."""
    alert = pending.alert
    label = TRIGGER_LABELS[alert.trigger]
    figures = payload.figures
    lines = []
    if payload.first_of_trigger:
        lines.append(f"{label} also fired on {alert.symbol} today.")
        if isinstance(figures, PopularityFigures):
            lines.extend(_popularity_figure_lines(payload.new_rules, figures))
    elif payload.new_rules:
        names = " and ".join(_RULE_NAME[rule].lower() for rule in payload.new_rules)
        lines.append(f"The {names} rule also fired now; the Alert did not carry it.")
    if isinstance(figures, VolumeSurgeFigures):
        lines.append(_volume_talking_point(alert.symbol, figures))
        lines.extend(_volume_rule_lines(figures))
        lines.append(_volume_price_line(figures))
    if payload.strength_after is not None:
        lines.append(
            f"{alert.symbol} is more Unusual than before: percentile "
            f"{payload.strength_after * 100:.0f} of this Trigger's hits over the last 30 days"
            + (
                "."
                if payload.strength_before is None
                else f", up from {payload.strength_before * 100:.0f}."
            )
        )
    if not lines:
        lines.append("It escalated; the details were not stored.")
    lines.append(f"As of {when(payload.polled_at)}")
    embed = discord.Embed(
        title=f"{alert.symbol} · {label} escalated",
        description=clip("\n".join(lines), MAX_DESCRIPTION),
        timestamp=alert.triggered_at,
    )
    embed.set_footer(text=f"{footer_marker(pending.id)} | reply to #{alert.reply_to}")
    return embed


def _popularity_figure_lines(rules: Sequence[str], figures: PopularityFigures) -> list[str]:
    lines = []
    for rule in rules:
        if rule == "mention_surge":
            lines.append(_mention_surge_line(figures.mentions, figures.mentions_24h_ago))
        else:
            lines.append(_rank_jump_line(figures.rank_24h_ago, figures.rank))
    return lines


def _mention_surge_line(mentions: int, day_ago: int | None) -> str:
    return f"- {_RULE_NAME['mention_surge']}: {mentions} mentions vs {day_ago} a day ago"


def _rank_jump_line(day_ago: int | None, rank: int) -> str:
    return f"- {_RULE_NAME['rank_jump']}: #{day_ago} to #{rank}"


def _volume_talking_point(symbol: str, figures: VolumeSurgeFigures) -> str:
    """One templated line on the volume and whether the price has moved. It describes; it
    never advises."""
    return (
        f"{symbol} has traded {figures.volume_multiple:.1f}x its normal volume for this time of day,\n"
        f"while its price {_moved(figures)}."
    )


def _moved(figures: VolumeSurgeFigures) -> str:
    change = figures.change
    if change is None:
        return "change is unknown"
    direction = f"is {_direction(change)}"
    # "Little" is said of the price itself, so it is the price's own change that is held against
    # a usual day, not its move against the benchmark, which is what fires a price move.
    usual = figures.typical_move is not None and abs(change) <= figures.typical_move
    return "is little changed" if usual and "price_move" not in figures.fired else direction


def _volume_rule_lines(figures: VolumeSurgeFigures) -> list[str]:
    lines = [
        f"- {_RULE_NAME['unusual_volume']}: {short_shares(figures.volume)} shares by "
        f"{_clock_time(figures.polled_at)} vs a normal {short_shares(figures.normal_by_time)}"
    ]
    change, against = figures.change, figures.benchmark_change
    if "price_move" in figures.fired and change is not None and against is not None:
        assert figures.move_multiple is not None  # a price move fires on its multiple
        lines.append(
            f"- {_RULE_NAME['price_move']}: {_percent(change - against)} against {BENCHMARK}, "
            f"{figures.move_multiple:.1f}x its typical daily move"
        )
    elif figures.price_missing is not None:
        lines.append(f"- {_RULE_NAME['price_move']}: not checked, {_why_not_compared(figures.price_missing)}")
    return lines


def _why_not_compared(reason: str) -> str:
    """In the words of the Report's line on today, for the gaps it has too."""
    match reason:
        case "no_benchmark_previous_close":
            return f"no {BENCHMARK} previous close"
        case "no_typical_move":
            return "too little history to know its typical daily move"
        case _:
            return _why(Gap(Missing(reason)))


def _volume_price_line(figures: VolumeSurgeFigures) -> str:
    moved = "change n/a" if figures.change is None else f"{_percent(figures.change)} today"
    return f"{dollars(figures.price)}, {moved} ({BENCHMARK} {_percent(figures.benchmark_change)})"


def render_generic(pending: PendingAlert) -> Post:
    """The plain embed, for an Alert that cannot be rendered typed and for its last attempt."""
    # Deliberately dumb: no per-field iteration, payload as one text blob -
    # nothing here depends on the payload's shape.
    alert = pending.alert
    embed = discord.Embed(
        title=clip(f"{alert.symbol} · {alert.trigger}", MAX_NAME),
        description=clip(str(alert.payload), MAX_DESCRIPTION),
        timestamp=alert.triggered_at,
    )
    embed.set_footer(text=footer_marker(pending.id))
    return Post(embed)


def clip(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: limit - len(ELLIPSIS)] + ELLIPSIS


def _fit(embed: discord.Embed, fields: list[tuple[str, str]]) -> list[tuple[str, str]]:
    fitted = [(clip(n, MAX_NAME), clip(v, MAX_VALUE)) for n, v in fields[:MAX_FIELDS]]
    used = len(embed.title or "") + len(embed.description or "") + len(embed.footer.text or "")
    while fitted and used + sum(len(n) + len(v) for n, v in fitted) > MAX_TOTAL:
        fitted.pop()
    return fitted


def _unavailable(fact: FactUnavailable) -> str:
    return f"unavailable: {fact.reason}"


def when(moment: datetime) -> str:
    """A moment as Discord timestamp markup, so each reader sees their own zone."""
    unix = int(moment.timestamp())
    return f"<t:{unix}:f> (<t:{unix}:R>)"


def _rule_lines(payload: PopularitySurgePayload) -> list[str]:
    lines = []
    for rule in payload.fired:
        if rule == "mention_surge":
            lines.append(
                f"{_mention_surge_line(payload.mentions, payload.mentions_24h_ago)} "
                f"({payload.mention_ratio or 0:.1f}x; the rule needs {payload.mention_multiplier:g}x "
                f"from at least {payload.mention_min_prior})"
            )
        else:
            lines.append(f"{_rank_jump_line(payload.rank_24h_ago, payload.rank)} (gained {payload.rank_gain})")
    return lines


def _earnings_date(fact: NextEarningsFact) -> str:
    # A date has no time zone: shown as a date, never as timestamp markup.
    text = f"{fact.date:%b} {fact.date.day}, {fact.date.year}"
    if fact.time_of_day in _TIME_OF_DAY:
        text += f" ({_TIME_OF_DAY[fact.time_of_day]})"
    return text + (", estimated" if fact.estimated else "")


def _measures(
    record: TrackRecord, *, with_unpriced: bool = False, with_no_size: bool = False
) -> list[tuple[str, str]]:
    """One horizon's cells by row; "n/a" where nothing backs the number, "few" where too few
    Outcomes have a move size to back it."""

    def cell(value: float | None, scale: float, fmt: str, unit: str, *, sized: bool = False) -> str:
        if sized and record.too_few_move_sizes:
            return "few"
        return "n/a" if value is None else f"{format(value * scale, fmt)}{unit}"

    return [
        ("vs SPY", cell(record.median_excess, 100, "+.1f", "%")),
        ("2x+", cell(record.share_at_2x, 100, ".0f", "%", sized=True)),
        ("ordinary", cell(record.ordinary_share, 100, ".0f", "%", sized=True)),
        ("x typical", cell(record.median_multiple, 1, ".1f", "x", sized=True)),
        ("Outcomes", str(record.outcomes)),
        *([("no size", str(record.no_move_size))] if with_no_size else []),
        *([("unpriced", str(record.unpriced))] if with_unpriced else []),
    ]


def _table(records: Sequence[TrackRecord]) -> str:
    """Horizons as columns, the measures as rows, in a code block so it lines up on a phone."""
    # The unpriced and no-size rows appear for every horizon once any has one.
    with_unpriced = any(record.unpriced for record in records)
    with_no_size = any(record.no_move_size for record in records)
    columns = [_measures(record, with_unpriced=with_unpriced, with_no_size=with_no_size) for record in records]
    rows = [(name, [column[i][1] for column in columns]) for i, (name, _) in enumerate(columns[0])]
    label_width = max(len(name) for name, _ in rows)
    # One space between columns: with two, a row of double-digit moves wraps on a phone.
    cell_width = max(len(cell) for _, cells in rows for cell in cells) + 1
    header = " " * label_width + "".join(f"{record.horizon}d".rjust(cell_width) for record in records)
    body = [name.ljust(label_width) + "".join(cell.rjust(cell_width) for cell in cells) for name, cells in rows]
    return "```\n" + "\n".join([header, *body]) + "\n```"


def _track_record_text(track_record: Sequence[TrackRecord], failed: bool, *, explain: bool = True) -> str:
    """`explain` includes the line on what the table's measures are."""
    if failed:
        return "unavailable: the Track record could not be read"
    if not track_record:
        return "Not measured yet for this Trigger version."
    first = track_record[0]
    enough = [r for r in track_record if not r.too_few_cases]
    lines = [f"{first.cases} cases, {first.live_cases} live (the rest replayed from history)"]
    if first.trigger == VOLUME_SURGE:
        lines.append(_rest_of_day_line(first))
    if enough:
        lines.append(_table(enough))
        if explain:
            lines.append(
                "vs SPY: median excess return. 2x+: share of cases that moved 2x the stock's typical "
                "move or more, against the same stocks' ordinary share. x typical: median multiple."
            )
        cells = [cell for r in enough for _, cell in _measures(r)]
        if "n/a" in cells:
            lines.append("n/a: not measurable (too little price history or missing bars).")
        if "few" in cells:
            lines.append(f"few: too few cases ({TOO_FEW_CASES_BELOW} needed) with a known typical move.")
        if any(r.no_move_size for r in enough):
            lines.append("no size: cases with too little price history to know the stock's typical move.")
    lines.extend(
        f"{r.horizon}d: too few cases ({r.outcomes} Outcomes, {TOO_FEW_CASES_BELOW} needed)"
        for r in track_record
        if r.too_few_cases
    )
    return "\n".join(lines)


def _rest_of_day_line(record: TrackRecord) -> str:
    """How the cases did from the first reading after the hit to that day's last. The same on
    every horizon's row, and no move size is judged, so there is no multiple of the typical move."""
    cases, median, beat = record.rest_of_day_cases, record.rest_of_day_median_excess, record.rest_of_day_share_beating
    if cases < TOO_FEW_CASES_BELOW or median is None or beat is None:
        return f"Rest of that day: too few cases ({cases} cases, {TOO_FEW_CASES_BELOW} needed)"
    return f"Rest of that day: median {_percent(median)} vs {BENCHMARK}, {beat * 100:.0f}% beat it ({cases} cases)"


# --- the Report ---------------------------------------------------------------

_NO_BARS = "No daily bars are stored for this stock."
_NO_NORMAL = "too little history to say what's normal"


CHART_UNAVAILABLE = "The chart is unavailable."
MAX_PAST_HITS = 5  # past hits a Report lists


def render_report(
    symbol: str,
    name: str | None,
    fields: list[tuple[str, str]],
    *,
    chart: ChartData | None,
    footer: str | None = None,
) -> Post:
    """The stock, one field per section and the chart drawn from `chart`; with none, the
    text says the chart is unavailable. Drawing blocks, so a caller with a chart runs this
    off the event loop."""
    embed = discord.Embed(title=clip(symbol if name is None else f"{symbol} · {name}", MAX_NAME))
    if footer is not None:
        embed.set_footer(text=clip(footer, MAX_FOOTER))
    images: tuple[PostImage, ...] = ()
    if chart is None:
        embed.description = CHART_UNAVAILABLE
    else:
        images = (PostImage("report.png", draw_chart(symbol, chart), description=None),)
    _add_fields(embed, fields)
    return Post(embed, images, paper_trade=symbol)


def _add_fields(embed: discord.Embed, fields: list[tuple[str, str]]) -> None:
    """Add what fits. Set the title, description and footer first: they count too."""
    for name, value in _fit(embed, fields):
        embed.add_field(name=name, value=value, inline=False)


def alert_price_field(alert: Alert) -> tuple[str, str]:
    """The price saved with the Alert and its quote time, or why the Alert has none."""
    name = "Price at the Alert"
    if alert.alert_price is not None and alert.quote_time is not None:
        return name, f"{dollars(alert.alert_price)}\nAs of {when(alert.quote_time)}"
    try:
        fact = PopularitySurgePayload.model_validate(alert.payload).facts.price_move
    except ValueError:  # another Trigger's payload, or one that no longer parses
        fact = None
    if not isinstance(fact, FactUnavailable):
        fact = FactUnavailable(reason="no price was saved with the Alert")
    return name, clip(_unavailable(fact), MAX_VALUE)


def suggestion_label(symbol: str, name: str) -> str:
    return clip(f"{symbol} · {name}", MAX_CHOICE)


def unreadable_field(section: str) -> tuple[str, str]:
    return section, "This section could not be read."


def popularity_field(latest: LatestPopularity | None, normal: Normal | None) -> tuple[str, str]:
    """The stock at the latest poll against its normal; `normal` is None when too few
    polls say what that is."""
    if latest is None:
        return "Popularity", "No Popularity is stored for this stock."
    lines = [f"As of {when(latest.polled_at)}"]
    if latest.listed:
        now = f"#{latest.last.rank:,} with {_mentions(latest.last.mentions)}"
        if normal is None:
            lines.append(f"{now}; {_NO_NORMAL}")
        elif normal.mentions == 0:
            lines.append(f"{now}; it is not normally discussed")
        else:
            lines.append(f"{now}, {latest.last.mentions / normal.mentions:.1f}x its normal {normal.mentions:,}")
    else:
        lines.append("Not listed at the latest poll.")
        lines.append(f"Last listed {when(latest.last.polled_at)}")
        if normal is None:
            lines.append(f"{_NO_NORMAL.capitalize()}.")
        elif normal.mentions == 0:
            lines.append("It is not normally discussed.")
        else:
            lines.append(f"Normal: {_mentions(normal.mentions)}")
    if normal is not None:
        lines.append(f"Normal rank: #{normal.rank:,}")
    return "Popularity", "\n".join(lines)


def _mentions(count: int) -> str:
    return f"{count:,} mention{'' if count == 1 else 's'}"


def _today_head(day: date) -> str:
    # The date, not only "today": a thread Report is read on later days.
    return f"Today ({day_text(day)}): "


def _clock_time(moment: datetime) -> str:
    """A time of day as Discord timestamp markup."""
    return f"<t:{int(moment.timestamp())}:t>"


def _old(stale: bool) -> str:
    return f", over {STALE_AFTER // timedelta(minutes=1)} minutes old" if stale else ""


def price_today_line(day: date, reading: IntradayReading, today: PriceToday, *, stale: bool) -> str:
    change = today.change
    moved = f"change n/a: {_why(change)}" if isinstance(change, Gap) else _percent(change)
    against = today.benchmark_change
    if isinstance(against, Gap):
        moved += f" ({BENCHMARK} n/a: {_why(against)})"
    elif against is not None:
        moved += f" ({BENCHMARK} {_percent(against)})"
    # A stock that has not traded today still carries an earlier quote, which needs its date.
    quoted = reading.quote_time
    quoted_at = _clock_time(quoted) if eastern_day(quoted) == day else when(quoted)
    return f"{_today_head(day)}{dollars(reading.price)}, {moved}, as of {quoted_at}{_old(stale)}"


def volume_today_line(day: date, reading: IntradayReading, today: VolumeToday, *, stale: bool) -> str:
    text = f"{_today_head(day)}{short_shares(today.volume)} shares by {_clock_time(reading.polled_at)}{_old(stale)}"
    normal = today.normal
    if isinstance(normal, Gap):
        if normal.why in (Missing.SUSPECTED_SPLIT, Missing.NO_PREVIOUS_CLOSE, Missing.NO_SCALE_FACTOR):
            return f"{text}; its normal is n/a: {_why(normal)}"
        return f"{text}; {_why(normal)}"
    if normal == 0:
        return f"{text}; its normal by then is no shares at all, so there is no multiple"
    return f"{text}, {today.volume / normal:.1f}x its normal {short_shares(normal)} by then"


def no_reading_line(day: date, *, polled: bool) -> str:
    """Why a session that should have a reading of the stock shows none."""
    why = "this stock was not read" if polled else "no poll has run"
    return f"{_today_head(day)}no reading, {why}"


def price_field(reading: PriceReading | None, today: str | None = None) -> tuple[str, str]:
    """`today` is the line on the session under way, when there is one to show."""
    if reading is None:
        return "Price", _lines(_NO_BARS, today)
    head = ["", "move"] if reading.is_benchmark else ["", "move", f"vs {BENCHMARK}", "x typical"]
    rows = [head]
    # reason -> the horizons it applies to, in the order first seen
    reasons: dict[str, list[str]] = {}
    for move in reading.moves:
        label = f"{move.horizon}d"
        cells = [label, _percent(move.change)]
        if not reading.is_benchmark:
            multiple = move.multiple
            cells.append(_percent(move.excess))
            cells.append(f"{multiple:.1f}x" if isinstance(multiple, float) else "n/a")
        rows.append(cells)
        # A gap takes the columns after it too, so only the first is explained.
        for column, value in (("move", move.change), (f"vs {BENCHMARK}", move.excess), ("x typical", move.multiple)):
            if isinstance(value, Gap):
                reasons.setdefault(f"{column} n/a: {_why(value)}", []).append(label)
                break

    widths = [max(len(row[i]) for row in rows) for i in range(len(head))]
    table = "\n".join(
        "".join(cell.rjust(width if i == 0 else width + 2) for i, (cell, width) in enumerate(zip(row, widths, strict=True)))
        for row in rows
    )
    lines = [f"```\n{table}\n```"]
    lines.extend(f"{', '.join(labels)} {reason}" for reason, labels in reasons.items())
    if reading.is_benchmark:
        lines.append(f"{BENCHMARK} is the benchmark, so there is nothing to compare it with.")
    if reading.sessions_behind:
        plural = "" if reading.sessions_behind == 1 else "s"
        lines.append(f"Its last bar is {reading.sessions_behind} session{plural} behind {BENCHMARK}'s.")
    name = f"Price (closed {day_text(reading.session)} at {dollars(reading.close)})"
    return name, clip(_lines(*lines, today), MAX_VALUE)


def _lines(*lines: str | None) -> str:
    return "\n".join(line for line in lines if line is not None)


def volume_field(reading: VolumeReading | None, today: str | None = None) -> tuple[str, str]:
    if reading is None:
        return "Volume", _lines(_NO_BARS, today)
    text = f"{short_shares(reading.volume)} shares"
    normal = reading.normal
    if isinstance(normal, Gap):
        if normal.why is Missing.SHORT_VOLUME_HISTORY:
            text += f"; {_why(normal)}"
        else:
            text += f"; its normal is n/a: {_why(normal)}"
    elif normal == 0:
        text += "; its normal is no shares at all, so there is no multiple"
    else:
        text += f", {reading.volume / normal:.1f}x its normal {short_shares(normal)}"
    return f"Volume ({day_text(reading.session)})", _lines(text, today)


class NoOptions(StrEnum):
    """Why a Report has no options activity to show."""

    NOT_LISTED = "No listed options."
    NOT_STORED = "No options chain is stored for this stock."
    NOT_FETCHED = "The options chain could not be fetched."
    EMPTY = "The options chain had no contracts."


def no_options_field(why: NoOptions, session: date | None = None) -> tuple[str, str]:
    return _options_name(session), why.value


def options_field(session: date, activity: OptionsActivity) -> tuple[str, str]:
    """One evening chain's activity, a line each, short enough for a phone."""
    calls, puts = activity.traded.calls, activity.traded.puts
    total = calls + puts
    share = f" ({calls / total:.0%} calls)" if total else ""
    lines = [f"Calls {calls:,} · Puts {puts:,}{share}"]
    traded = f"{total:,} contract{'' if total == 1 else 's'}"
    if activity.normal is None:
        lines.append(f"{traded}; {_NO_NORMAL}")
    elif activity.normal == 0:
        lines.append(f"{traded}; its normal is no contracts at all, so there is no multiple")
    else:
        # A median of counts is whole or a half, and a half is shown.
        normal = f"{activity.normal:,.1f}".removesuffix(".0")
        lines.append(f"{traded}, {total / activity.normal:.1f}x its normal {normal}")
    lines.append(_open_interest_text(activity))
    lines.append(_priced_in_text(activity.priced_in))
    if activity.most_traded:
        lines.append(_most_traded_heading(activity))
        for contract in activity.most_traded:
            lines.append(_contract_text(contract, session) + _held_text(activity.before, contract))
    return _options_name(session), clip("\n".join(lines), MAX_VALUE)


def _options_name(session: date | None) -> str:
    return "Options" if session is None else f"Options (session of {day_text(session)})"


def _open_interest_text(activity: OptionsActivity) -> str:
    interest, session = activity.open_interest, activity.open_interest_session
    if isinstance(interest, NoOpenInterest):
        return f"Open interest: unavailable, {_no_open_interest_text(interest, session)}"
    assert session is not None  # a session's rows name it
    return f"Open interest ({day_text(session)}): {interest.calls:,} calls, {interest.puts:,} puts"


def _no_open_interest_text(why: NoOpenInterest, session: date | None) -> str:
    day = "" if session is None else day_text(session)  # None only with no session before
    match why:
        case NoOpenInterest.NO_SESSION:
            return "the session before is not known"
        case NoOpenInterest.NO_RECORD:
            return f"no morning pass record for {day}"
        case NoOpenInterest.NOT_FETCHED:
            return f"the morning pass for {day} could not fetch it"
        case NoOpenInterest.NO_CONTRACTS:
            return f"the morning pass for {day} found no contracts"


def _most_traded_heading(activity: OptionsActivity) -> str:
    before, session = activity.before, activity.before_session
    if isinstance(before, NoOpenInterest):
        return f"Most traded (open interest unavailable: {_no_open_interest_text(before, session)})"
    assert session is not None  # a session's rows name it
    return f"Most traded (open interest of {day_text(session)})"


def _held_text(before: Mapping[str, int] | NoOpenInterest, contract: OptionContract) -> str:
    """What the contract's line adds about the session before; nothing when the heading
    says the whole of it is unavailable."""
    if isinstance(before, NoOpenInterest):
        return ""
    held = before.get(contract.option_symbol)
    return f" (open interest {'unavailable, not listed that morning' if held is None else f'{held:,}'})"


def _priced_in_text(priced: PricedIn) -> str:
    by = "" if priced.expiry is None else f" by {day_text(priced.expiry)}"
    match priced.move:
        case NoPricedIn.NO_EXPIRY:
            why = "no expiry at least 7 days out"
        case NoPricedIn.NO_STOCK_PRICE:
            why = "the chain has no stock price"
        case NoPricedIn.NO_QUOTE:
            why = "an at-the-money quote is missing"
        case NoPricedIn.WIDE_QUOTE:
            why = "the at-the-money quotes are too wide"
        case move:
            return f"Priced-in move: ±{move:.1%}{by}"
    return f"Priced-in move{by}: n/a, {why}"


def _contract_text(contract: OptionContract, session: date) -> str:
    expiry = f"{contract.expiry:%b} {contract.expiry.day}"
    if (contract.expiry - session).days >= 365:  # or it would read as this coming year's
        expiry += f" {contract.expiry.year}"
    strike = f"{contract.strike:,.2f}".removesuffix(".00")
    side = "call" if contract.put_call == "C" else "put"
    if contract.non_standard:  # or it would read as the standard contract at that strike
        side += " (adjusted)"
    return f"{expiry} ${strike} {side}   {contract.volume:,}"


def past_hits_field(
    hits: Sequence[PastHit], since: Mapping[str, datetime | None], as_of: datetime, *, is_benchmark: bool = False
) -> tuple[str, str]:
    """The latest past hits of every Trigger as one table. `hits` is newest first and
    `since` says when each Trigger's stored data begins, in the order the Triggers are
    listed. The benchmark's hits have no moves to show."""
    if is_benchmark:
        return "Past hits", f"{BENCHMARK}'s hits are not measured, because moves are measured against {BENCHMARK}."
    lines = [
        _past_hits_total(trigger, sum(hit.trigger == trigger for hit in hits), begins, as_of)
        for trigger, begins in since.items()
    ]
    shown = hits[:MAX_PAST_HITS]
    if shown:
        lines.append(_past_hits_table(shown))
    if any(hit.posted for hit in shown):
        lines.append("* posted as an Alert")
    if any(hit.replied for hit in shown):
        lines.append("+ posted as a reply to another Alert")
    return f"Past hits (moves vs {BENCHMARK} after each)" if shown else "Past hits", "\n".join(lines)


def _past_hits_total(trigger: str, total: int, since: datetime | None, as_of: datetime) -> str:
    """One Trigger's letter, how many past hits it has and since when."""
    head = f"{TRIGGER_LETTERS[trigger]} {TRIGGER_LABELS[trigger]}"
    if since is None:
        return f"{head}: {total or 'none stored'}"
    begins = eastern_day(since)
    year = "" if begins.year == eastern_day(as_of).year else f" {begins.year}"
    return f"{head}: {total or 'none'} since {begins:%B}{year}"


def _past_hits_table(hits: Sequence[PastHit]) -> str:
    rows = [("", [f"{horizon}d" for horizon in HORIZONS])]
    for hit in hits:
        # No space before the mark: with one, a row of three six-character moves wraps on a phone.
        mark = "*" if hit.posted else "+" if hit.replied else ""
        label = f"{TRIGGER_LETTERS[hit.trigger]} {hit.day:%b} {hit.day.day:>2}{mark}"
        rows.append((label, [move.value if isinstance(move, NoMove) else _signed_percent(move) for move in hit.moves]))
    label_width = max(len(label) for label, _ in rows[1:])
    # One space between columns, as in the Track record.
    cell_width = max(len(cell) for _, cells in rows for cell in cells) + 1
    table = "\n".join(
        label.ljust(label_width) + "".join(cell.rjust(cell_width) for cell in cells) for label, cells in rows
    )
    return f"```\n{table}\n```"


def _signed_percent(move: float) -> str:
    # Whole per cents from 100 up, so a row still fits a phone.
    return f"{move * 100:+.0f}%" if abs(move) >= 0.9995 else f"{move * 100:+.1f}%"


def track_record_field(trigger: str, records: Sequence[TrackRecord], kind: str = "") -> tuple[str, str]:
    """The Track record of one Trigger, or of one kind of its hits, as its Alert shows it."""
    name = f"Track record: {TRIGGER_LABELS[trigger]}"
    if kind:
        name += f" ({_KIND_LABELS[VolumeKind(kind)]})"
    return name, clip(_track_record_text(records, False), MAX_VALUE)


def _percent(value: float | Gap | None) -> str:
    return _signed_percent(value) if isinstance(value, float) else "n/a"


def eastern_time(moment: datetime) -> str:
    """A time of day in New York, where a reader's own zone cannot be shown."""
    return f"{moment.astimezone(EASTERN):%I:%M %p} ET".lstrip("0")


def cents(amount: Decimal, rounding: str = ROUND_HALF_UP) -> str:
    """A sum of money to the cent."""
    return f"${amount.quantize(Decimal('0.01'), rounding=rounding):,.2f}"


def share_count(count: int) -> str:
    return f"{count:,} share" if count == 1 else f"{count:,} shares"


def _why(gap: Gap) -> str:
    match gap.why:
        case Missing.TOO_FEW_SESSIONS:
            return "too few sessions stored"
        case Missing.NO_BAR:
            return f"no bar stored for {day_text(gap.day)}"
        case Missing.NO_BENCHMARK_BAR:
            return f"no {BENCHMARK} bar stored for {day_text(gap.day)}"
        case Missing.SUSPECTED_SPLIT:
            return "suspected unadjusted split"
        case Missing.SHORT_MOVE_HISTORY:
            return f"under {MIN_TYPICAL_SESSIONS} earlier sessions to say what is typical"
        case Missing.SHORT_VOLUME_HISTORY:
            return _NO_NORMAL
        case Missing.NO_DEVIATION:
            return f"it had no typical move against {BENCHMARK}"
        case Missing.NO_PREVIOUS_CLOSE:
            return "the reading has no previous close"
        case Missing.NO_BENCHMARK_READING:
            return f"no {BENCHMARK} reading at that time"
        case Missing.NO_VOLUME_CURVE:
            return "there is no normal for this time of day yet"
        case Missing.NO_SCALE_FACTOR:
            return "its five-minute volume has no scale factor"


def day_text(day: date | None) -> str:
    """A session date as a date, never as timestamp markup."""
    assert day is not None
    return f"{day:%a %b} {day.day}"
