"""paper_trade_request, paper_fill and paper_close: the bot's requests to trade, what ingest
made of them, and the positions it closed. Fills and closes, with the splits of their stocks,
are each account's record.

A request is settled once: every transition names the states it may leave, so a stale or
repeated call is a no-op returning False. Ingest and the bot can both move a request, and the
row's lock decides which of them settles it.
"""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from heapq import merge
from typing import Any

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from rs_domain import (
    BENCHMARK,
    AccountEvent,
    ClosedPosition,
    PaperFill,
    PaperTradeRequest,
    RefusalFacts,
    TradeRefusal,
    TradeSide,
    TradeState,
    happened_at,
)
from rs_persistence.models import PaperCloseRow, PaperFillRow, PaperTradeRequestRow
from rs_persistence.paper_splits import PaperSplitRepository

# Wakes ingest when a trade is asked for; the payload is the request id, and ingest also polls,
# so a lost NOTIFY only delays it.
TRADE_NOTIFY_CHANNEL = "paper_trade"
# Wakes the bot when a trade fills, to post it; the bot also sweeps.
FILL_NOTIFY_CHANNEL = "paper_fill"
# A request not settled this long after it was made is cancelled and never fills.
TRADE_REQUEST_WINDOW = timedelta(seconds=60)
# Names the lock that lets one trade at a time change an account.
_SETTLE_LOCK = "paper_trade_settle"


def _utc(moment: datetime | None) -> datetime | None:
    return None if moment is None else moment.astimezone(UTC)


def _to_request(row: PaperTradeRequestRow) -> PaperTradeRequest:
    return PaperTradeRequest(
        id=row.id,
        player_id=row.player_id,
        requested_at=row.requested_at.astimezone(UTC),
        symbol=row.symbol,
        side=TradeSide(row.side),
        shares=row.shares,
        state=TradeState(row.state),
        refusal=None if row.refusal is None else TradeRefusal(row.refusal),
        facts=RefusalFacts.model_validate(row.facts or {}),
        settled_at=_utc(row.settled_at),
        opens_at=_utc(row.opens_at),
        set_aside=row.set_aside,
        price_day=row.price_day,
        price_at=_utc(row.price_at),
    )


def fill_from_row(row: PaperFillRow) -> PaperFill:
    return PaperFill(
        request_id=row.request_id,
        player_id=row.player_id,
        symbol=row.symbol,
        side=TradeSide(row.side),
        shares=row.shares,
        price=row.price,
        traded_at=row.traded_at.astimezone(UTC),
        filled_at=row.filled_at.astimezone(UTC),
        spy_price=row.spy_price,
    )


def _close_from_row(row: PaperCloseRow) -> ClosedPosition:
    return ClosedPosition(
        player_id=row.player_id,
        symbol=row.symbol,
        shares=row.shares,
        price=row.price,
        price_day=row.price_day,
        price_at=_utc(row.price_at),
        closed_at=row.closed_at.astimezone(UTC),
    )


class PaperTradeRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def request(
        self, player_id: int, symbol: str, side: TradeSide, shares: int | None, requested_at: datetime
    ) -> int:
        """Ask for a trade and wake ingest; `shares` None sells everything held."""
        row = PaperTradeRequestRow(
            player_id=player_id,
            symbol=symbol,
            side=side.value,
            shares=shares,
            requested_at=requested_at,
        )
        self._session.add(row)
        await self._session.flush()
        await self._session.execute(select(func.pg_notify(TRADE_NOTIFY_CHANNEL, str(row.id))))
        return row.id

    async def get(self, request_id: int) -> PaperTradeRequest | None:
        row = await self._session.get(PaperTradeRequestRow, request_id)
        return None if row is None else _to_request(row)

    async def open_requests(self) -> list[PaperTradeRequest]:
        """The requests not yet settled, oldest first."""
        rows = await self._session.scalars(
            select(PaperTradeRequestRow)
            .where(PaperTradeRequestRow.state == TradeState.REQUESTED.value)
            .order_by(PaperTradeRequestRow.id)
        )
        return [_to_request(row) for row in rows]

    async def waiting_trades(self, player_id: int | None = None) -> list[PaperTradeRequest]:
        """The waiting trades, a player's or everyone's, in the order they were placed."""
        query = select(PaperTradeRequestRow).where(PaperTradeRequestRow.state == TradeState.WAITING.value)
        if player_id is not None:
            query = query.where(PaperTradeRequestRow.player_id == player_id)
        rows = await self._session.scalars(query.order_by(PaperTradeRequestRow.id))
        return [_to_request(row) for row in rows]

    async def lock_accounts(self) -> None:
        """Take the lock that lets one change at a time be made to the accounts, until the
        transaction ends. Read an account after this."""
        await self._session.execute(select(func.pg_advisory_xact_lock(func.hashtext(_SETTLE_LOCK))))

    async def lock_open(self, request_id: int, state: TradeState = TradeState.REQUESTED) -> bool:
        """Take the one-trade-at-a-time lock, then the request's row, both until the transaction
        ends; False when the request is no longer in `state`. Read the account after this."""
        await self.lock_accounts()
        found = await self._session.scalar(
            select(PaperTradeRequestRow.id)
            .where(
                PaperTradeRequestRow.id == request_id,
                PaperTradeRequestRow.state == state.value,
            )
            .with_for_update()
        )
        return found is not None

    async def fill(self, fill: PaperFill) -> bool:
        """Store the fill and mark its request filled; False, storing nothing, when the
        request is neither open nor waiting."""
        open_or_waiting = (TradeState.REQUESTED, TradeState.WAITING)
        if not await self._settle(fill.request_id, TradeState.FILLED, fill.filled_at, leaving=open_or_waiting):
            return False
        self._session.add(PaperFillRow(**fill.model_dump()))
        await self._session.flush()
        await self._session.execute(select(func.pg_notify(FILL_NOTIFY_CHANNEL, str(fill.request_id))))
        return True

    async def refuse(
        self, request_id: int, refusal: TradeRefusal, facts: RefusalFacts, settled_at: datetime
    ) -> bool:
        return await self._settle(
            request_id,
            TradeState.REFUSED,
            settled_at,
            refusal=refusal.value,
            facts=facts.model_dump(mode="json", exclude_none=True),
        )

    async def accept_waiting(
        self,
        request_id: int,
        opens_at: datetime,
        shares: int,
        set_aside: Decimal | None,
        *,
        price_day: date | None = None,
        price_at: datetime | None = None,
    ) -> bool:
        """Let an open request wait for the open at `opens_at`, holding `shares` for a sell or
        `set_aside` for a buy, at a price of `price_day` true at `price_at`; False when it is no
        longer open."""
        return await self._move(
            request_id,
            (TradeState.REQUESTED,),
            state=TradeState.WAITING.value,
            opens_at=opens_at,
            shares=shares,
            set_aside=set_aside,
            price_day=price_day,
            price_at=price_at,
        )

    async def cancel(self, request_id: int, settled_at: datetime) -> bool:
        """Cancel an open request; a waiting one is left to `cancel_waiting`."""
        return await self._settle(request_id, TradeState.CANCELLED, settled_at)

    async def cancel_waiting(self, request_id: int, settled_at: datetime) -> bool:
        return await self._settle(request_id, TradeState.CANCELLED, settled_at, leaving=(TradeState.WAITING,))

    async def close_position(self, closed: ClosedPosition) -> None:
        self._session.add(PaperCloseRow(**closed.model_dump()))
        await self._session.flush()

    async def resize_waiting(self, request_id: int, shares: int, set_aside: Decimal | None) -> bool:
        """Change a waiting trade's shares and the cash set aside for it; False when it no
        longer waits."""
        return await self._move(request_id, (TradeState.WAITING,), shares=shares, set_aside=set_aside)

    async def defer_waiting(self, symbol: str, before: datetime, opens_at: datetime) -> None:
        """Let the trades waiting on `symbol` for an open up to `before` wait for `opens_at`."""
        await self._session.execute(
            update(PaperTradeRequestRow)
            .where(
                PaperTradeRequestRow.symbol == symbol,
                PaperTradeRequestRow.state == TradeState.WAITING.value,
                PaperTradeRequestRow.opens_at <= before,
            )
            .values(opens_at=opens_at)
        )

    async def record(self, player_id: int) -> list[AccountEvent]:
        """A player's fills and closed positions, with the splits of their stocks and of SPY, in
        the order they happened."""
        return (await self._records(player_id)).get(player_id, [])

    async def records_by_player(self) -> dict[int, list[AccountEvent]]:
        """Every player's record, as `record` gives one."""
        return await self._records(None)

    async def _records(self, player_id: int | None) -> dict[int, list[AccountEvent]]:
        closes = select(PaperCloseRow).order_by(PaperCloseRow.id)
        fills = select(PaperFillRow).order_by(PaperFillRow.id)
        if player_id is not None:
            closes = closes.where(PaperCloseRow.player_id == player_id)
            fills = fills.where(PaperFillRow.player_id == player_id)
        # The closes first: a close follows the fills it closes, so one committed between the
        # two reads is left out whole and never pays for shares not read.
        closed: list[PaperFill | ClosedPosition] = [
            _close_from_row(row) for row in await self._session.scalars(closes)
        ]
        filled: list[PaperFill | ClosedPosition] = [
            fill_from_row(row) for row in await self._session.scalars(fills)
        ]
        records: dict[int, list[PaperFill | ClosedPosition]] = {}
        for event in merge(filled, closed, key=happened_at):
            records.setdefault(event.player_id, []).append(event)
        symbols = {event.symbol for record in records.values() for event in record}
        splits = await PaperSplitRepository(self._session).splits(symbols | {BENCHMARK}) if symbols else []
        return {player: list(merge(splits, record, key=happened_at)) for player, record in records.items()}

    async def fill_of(self, request_id: int) -> PaperFill | None:
        row = await self._session.scalar(select(PaperFillRow).where(PaperFillRow.request_id == request_id))
        return None if row is None else fill_from_row(row)

    async def _settle(
        self,
        request_id: int,
        state: TradeState,
        settled_at: datetime,
        *,
        leaving: tuple[TradeState, ...] = (TradeState.REQUESTED,),
        **values: Any,
    ) -> bool:
        return await self._move(request_id, leaving, state=state.value, settled_at=settled_at, **values)

    async def _move(self, request_id: int, leaving: tuple[TradeState, ...], **values: Any) -> bool:
        moved = await self._session.scalar(
            update(PaperTradeRequestRow)
            .where(
                PaperTradeRequestRow.id == request_id,
                PaperTradeRequestRow.state.in_([state.value for state in leaving]),
            )
            .values(**values)
            .returning(PaperTradeRequestRow.id)
        )
        return moved is not None
