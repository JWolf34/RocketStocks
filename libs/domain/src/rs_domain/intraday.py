"""The 15-minute marks of a session: when an intraday reading is due."""

from datetime import date, datetime, timedelta

from rs_domain.ports import TradingCalendar

INTRADAY_POLL_MINUTES = 15
# Popularity is polled on these boundaries, around the clock.
POPULARITY_POLL_MINUTES = 30


def session_marks(calendar: TradingCalendar, day: date) -> tuple[datetime, ...]:
    """The marks of `day`'s session, from 15 minutes after the open to the close, half days
    included; none when `day` is not a session."""
    if not calendar.is_session(day):
        return ()
    step = timedelta(minutes=INTRADAY_POLL_MINUTES)
    opened = calendar.session_open(day)
    return tuple(opened + n * step for n in range(1, (calendar.session_close(day) - opened) // step + 1))
