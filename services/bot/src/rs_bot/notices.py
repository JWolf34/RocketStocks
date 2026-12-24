"""The words for what happened to an account without the player asking: the direct message
and the line in `/trade positions` read the same."""

from decimal import ROUND_CEILING

from rs_bot.render import cents, dollars, when
from rs_domain import NoticeFacts, NoticeKind, PaperNotice, TradeSide


def trade_name(side: TradeSide, shares: int, symbol: str) -> str:
    return f"{side.value} of {shares:,} {symbol}"


def _waiting_trade(facts: NoticeFacts, symbol: str) -> str:
    assert facts.side is not None and facts.shares is not None  # every waiting trade's notice
    return f"Your waiting {trade_name(facts.side, facts.shares, symbol)}"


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
        case NoticeKind.WAITING_NO_PRICE:
            return f"{_waiting_trade(facts, symbol)} was cancelled: there was no price for {symbol} before the market closed."
