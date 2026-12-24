"""What the summary says of a run's payloads: the answers, and nothing that identifies a stock."""

import json
import re
from dataclasses import replace
from datetime import date

import pytest

from rs_ingest.tools.volume_probe.summary import build_summary
from rs_sources import ExchangeCalendar

CALENDAR = ExchangeCalendar()
SESSION = date(2026, 10, 28)


async def summarise(harness) -> str:
    await harness.run()
    return build_summary(harness.directory, ExchangeCalendar())


async def test_it_says_which_sum_agrees_with_the_quote_and_the_daily_bar(harness):
    text = await summarise(harness)

    live = text.split("In market hours")[1].split("At the close")[0]
    assert "regular hours: median 1.0" in live and "with extended hours: median 1.000" in live
    assert "Agrees: with extended hours" in live
    after = text.split("After the close")[1].split("Share of")[0]
    # Everything to the close is 9,100 of the shape; regular bars are 7,800 of it.
    assert "five-minute, regular hours: median 0.857" in after
    assert "five-minute, regular and the bar at the close: median 0.967" in after
    assert "five-minute, pre-market and regular: median 0.890" in after
    assert "quote just after the close: median 1.000" in after
    at_close = text.split("At the close")[1].split("After the close")[0]
    assert "with extended hours, with the bar at the close: median 1.000" in at_close
    assert "Agrees: all extended hours" in after


async def test_it_prints_the_curve_in_code_form_by_share_of_the_session(harness):
    text = await summarise(harness)

    code = text.split("Curves in code form")[1]
    every, floored = code.split("# Volume probe, ")[1:]
    assert every.startswith("all sizes (every sampled stock, those under $1M included):")
    assert "of 4 stocks" in every
    assert floored.startswith("$1M and over (the Trigger's floor; stocks under $1M left out):")
    assert "of 3 stocks" in floored
    assert code.count("VOLUME_CURVE: tuple[tuple[float, float], ...] = (") == 2
    # Half way: 300 before the open and 3,900 of a day's 9,100; the close's print comes after.
    assert "(0.5000, 0.4615)," in code
    assert "(1.0000, 0.8901)," in code
    assert every.count("    (") == floored.count("    (") == 26
    assert code.count("with extended hours.") == 2
    table = text.split("Share of the daily bar's volume")[1].split("Half days")[0]
    header = "| all sizes | under $1M | $1M to $10M | $10M to $100M | $100M and over"
    assert header in table
    half_way = next(line for line in table.splitlines() if line.strip().startswith("0.500"))
    assert half_way.count("46.2% (46.2%-46.2%)") == 6 and "42.9% (42.9%-42.9%)" in half_way


async def summarise_pool(harness, *pool: str) -> str:
    harness.out.save_plan(replace(harness.plan(), pool=pool))
    return await summarise(harness)


async def test_the_two_curves_differ_when_the_small_stocks_trade_another_shape(harness, pre_market):
    pre_market[1] = 0  # the stock under $1M trades nothing before the open

    text = await summarise_pool(harness, "TINY", "SMALL")

    every, floored = text.split("Curves in code form")[1].split("# Volume probe, ")[1:]
    # Half way: 3,900 of the small stock's 8,800 and 4,200 of the other's 9,100.
    assert "(0.5000, 0.4524)," in every
    assert "(0.5000, 0.4615)," in floored


async def test_it_says_when_only_the_all_sizes_curve_can_be_built(harness):
    text = await summarise_pool(harness, "TINY")

    code = text.split("Curves in code form")[1]
    assert "Only one can be built: no stock-days captured for the $1M and over curve." in code
    assert code.count("VOLUME_CURVE") == 1
    assert "# Volume probe, all sizes" in code


async def test_it_says_when_the_two_curves_are_the_same_for_want_of_small_stocks(harness):
    text = await summarise_pool(harness, "SMALL")

    code = text.split("Curves in code form")[1]
    assert "No stock-days under $1M were captured, so the two curves are the same." in code
    assert code.count("VOLUME_CURVE") == 2


async def test_half_days_are_reported_apart_from_the_full_day_curve(harness):
    text = await summarise(harness)

    every, half = text.split("Curves in code form")[0].split("Half days, ")[1:]
    assert every.startswith("all sizes") and "1 sessions, 4 stock-days" in every
    assert half.startswith("$1M and over") and "1 sessions, 3 stock-days" in half
    # Half a half day: 2,400 of its 5,500; the full-day curve there is 46.2%.
    assert "0.500 | 43.6% (43.6%-43.6%), 46.2%" in half


async def test_it_reports_the_quote_call_and_the_history(harness):
    text = await summarise(harness)

    assert "200: accepted" in text
    assert "250: refused (400)" in text
    assert "Largest accepted: 200" in text
    assert "Stocks: 5" in text
    assert "One call returns the whole history: yes (0 of 5 older windows held earlier bars)" in text
    assert re.search(r"Size: median \d+\.\d\d MB", text)


async def test_it_holds_no_symbols_or_prices(harness):
    text = await summarise(harness)

    for leak in ("TINY", "SMALL", "MID", "BIG", "SPY", "10.0 ", "$10.00"):
        assert leak not in text


async def test_a_run_that_only_started_says_what_is_missing(harness):
    harness.schwab.die_on_call = 3
    try:
        await harness.run()
    except harness.ProcessDied:
        pass
    text = build_summary(harness.directory, ExchangeCalendar())

    assert "Sample: not drawn yet" in text
    assert "none captured" in text
    assert "Rounds compared: 0" in text
    assert "no stock-days captured" in text


def test_a_directory_with_no_plan_says_so(tmp_path):
    assert "nothing to summarise" in build_summary(tmp_path, ExchangeCalendar())


def spoil(harness, key: str, day: date, **values) -> None:
    """Rewrite one regular-hours candle of `day` in the saved raw answer of the call `key`."""
    record = harness.out.latest(key)
    payload = harness.out.payload(record)
    moment = CALENDAR.session_open(day).timestamp() * 1000
    next(candle for candle in payload["candles"] if candle["datetime"] == moment).update(values)
    harness.out.write_raw(key, json.dumps(payload).encode())


@pytest.mark.parametrize("bad", [{"close": 0}, {"volume": -1}, {"volume": None}])
async def test_a_day_with_a_bad_bar_is_left_out_of_the_curve(harness, bad):
    await harness.run()
    whole = build_summary(harness.directory, CALENDAR)
    spoil(harness, "history/BIG", date(2026, 10, 27), **bad)

    text = build_summary(harness.directory, CALENDAR)

    def stock_days(summary: str) -> int:
        return int(re.search(r"Full days, all sizes: .*?; (\d+) stock-days", summary)[1])

    assert stock_days(text) == stock_days(whole) - 1
    # Schwab did return the session, so the history is not said to be missing it.
    history = "Five-minute history"
    assert text.split(history)[1].split("In market hours")[0] == whole.split(history)[1].split("In market hours")[0]


async def test_a_session_with_a_bad_bar_is_not_compared(harness):
    await harness.run()
    whole = build_summary(harness.directory, CALENDAR)
    spoil(harness, f"{SESSION}/after/bars/BIG", SESSION, close=-1)

    text = build_summary(harness.directory, CALENDAR)

    def compared(summary: str) -> int:
        return int(re.search(r"five-minute, regular hours: .*?n=(\d+)", summary)[1])

    assert compared(text) == compared(whole) - 1
