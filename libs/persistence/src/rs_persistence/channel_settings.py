"""channel_setting: the Discord channel an admin chose for one kind of post."""

from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from rs_persistence.models import ChannelSettingRow

# The purpose of the channel Alerts post in.
ALERT_CHANNEL = "alerts"
# The purpose of the channel paper trades' fills post in.
PAPER_TRADING_CHANNEL = "paper_trading"


class ChannelSetting(BaseModel):
    """`set_at` is when the purpose last went from no channel to a channel."""

    model_config = ConfigDict(frozen=True)

    channel_id: int
    set_at: datetime


class ChannelSettingRepository:
    """Caller owns the commit."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, purpose: str) -> ChannelSetting | None:
        row = (
            await self._session.execute(
                select(ChannelSettingRow.channel_id, ChannelSettingRow.set_at).where(
                    ChannelSettingRow.purpose == purpose
                )
            )
        ).one_or_none()
        if row is None:
            return None
        return ChannelSetting(channel_id=row.channel_id, set_at=row.set_at.astimezone(UTC))

    async def set(self, purpose: str, channel_id: int, now: datetime) -> None:
        """Choose the channel; replacing one keeps the time the first was chosen."""
        statement = insert(ChannelSettingRow).values(purpose=purpose, channel_id=channel_id, set_at=now)
        await self._session.execute(
            statement.on_conflict_do_update(
                index_elements=[ChannelSettingRow.purpose], set_={"channel_id": statement.excluded.channel_id}
            )
        )

    async def remove(self, purpose: str) -> bool:
        """Drop the choice; False when there was none."""
        result = await self._session.execute(
            delete(ChannelSettingRow).where(ChannelSettingRow.purpose == purpose)
        )
        return result.rowcount > 0  # type: ignore[attr-defined]
