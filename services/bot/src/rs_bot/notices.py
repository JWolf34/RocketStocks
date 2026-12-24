"""The words for what happened to an account without the player asking: the direct message
and the line in `/trade positions` read the same."""

from decimal import ROUND_CEILING, ROUND_FLOOR

from rs_bot.render import cents, day_text, dollars, share_count, when
from rs_domain import NoticeFacts, NoticeKind, PaperNotice, TradeSide


def trade_name(side: TradeSide, shares: int, symbol: str) -> str:
    return f"{side.value} of {shares:,} {symbol}"


def _waiting_trade(facts: NoticeFacts, symbol: str) -> str:
    assert facts.side is not None and facts.shares is not None  # every waiting trade's notice
    return f"Your waiting {trade_name(facts.side, facts.shares, symbol)}"


def _closed_position(facts: NoticeFacts, symbol: str) -> str:
    assert facts.shares is not None and facts.price is not None and facts.price_day is not None
    as_of = f"close of {day_text(facts.price_day)}" if facts.price_at is None else f"as of {when(facts.price_at)}"
    text = (
        f"{symbol} is no longer listed, so your {share_count(facts.shares)} "
        f"{'was' if facts.shares == 1 else 'were'} closed at {dollars(facts.price)}, its last stored price ({as_of}). "
        f"You received {cents(facts.price * facts.shares, ROUND_FLOOR)} in cash."
    )
    if facts.waiting_cancelled:
        text += f" Any trade you had waiting in {symbol} was cancelled."
    return text


def _split(facts: NoticeFacts, symbol: str) -> str:
    assert facts.new_shares is not None and facts.old_shares is not None  # every split's notice
    return f"{symbol} split {facts.new_shares}-for-{facts.old_shares}"


def _corrected_holding(facts: NoticeFacts, symbol: str) -> str:
    assert facts.shares is not None and facts.shares_after is not None
    text = f"{_split(facts, symbol)}: your {share_count(facts.shares)} became {share_count(facts.shares_after)}."
    if facts.cash is not None:
        text += f" You received {cents(facts.cash, ROUND_FLOOR)} in cash for the part share."
    return text


def notice_text(notice: PaperNotice) -> str:
    facts, symbol = notice.facts, notice.symbol
    match notice.kind:
        case NoticeKind.WAITING_FILLED:
            assert facts.shares is not None and facts.price is not None and facts.traded_at is not None
            return (
                f"{_waiting_trade(facts, symbol)} filled at {dollars(facts.price)}, {dollars(facts.price * facts.shares)} total "
                f"(last trade {when(facts.traded_at)})."
            )
        case NoticeKind.WAITING_NOT_ENOUGH_CASH:
            assert facts.shares is not None and facts.price is not None and facts.short_by is not None
            return (
                f"{_waiting_trade(facts, symbol)} was cancelled: at {dollars(facts.price)} it costs "
                f"{cents(facts.price * facts.shares, ROUND_CEILING)}, "
                f"{cents(facts.short_by, ROUND_CEILING)} more than you had for it."
            )
        case NoticeKind.WAITING_NOT_ENOUGH_SHARES:
            return f"{_waiting_trade(facts, symbol)} was cancelled: you no longer hold enough {symbol}."
        case NoticeKind.WAITING_NOT_LISTED:
            return f"{_waiting_trade(facts, symbol)} was cancelled: {symbol} is no longer listed."
        case NoticeKind.POSITION_CLOSED:
            return _closed_position(facts, symbol)
        case NoticeKind.SPLIT:
            return _corrected_holding(facts, symbol)
        case NoticeKind.WAITING_SPLIT:
            assert facts.shares_after is not None
            return (
                f"{_waiting_trade(facts, symbol)} is now for {share_count(facts.shares_after)}: "
                f"{_split(facts, symbol)}."
            )
        case NoticeKind.WAITING_SPLIT_CANCELLED:
            return f"{_waiting_trade(facts, symbol)} was cancelled: {_split(facts, symbol)}, which leaves it no whole share."
        case NoticeKind.WAITING_NO_PRICE:
            return f"{_waiting_trade(facts, symbol)} was cancelled: there was no price for {symbol} before the market closed."
