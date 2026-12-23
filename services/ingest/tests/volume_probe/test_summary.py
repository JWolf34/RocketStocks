"""What the summary says of a run's payloads: the answers, and nothing that identifies a stock."""

import re

from rs_ingest.tools.volume_probe.summary import build_summary
from rs_sources import ExchangeCalendar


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

    code = text.split("Curve in code form:")[1]
    assert "VOLUME_CURVE: tuple[tuple[float, float], ...] = (" in code
    # Half way: 300 before the open and 3,900 of a day's 9,100; the close's print comes after.
    assert "(0.5000, 0.4615)," in code
    assert "(1.0000, 0.8901)," in code
    assert code.count("    (") == 26
    assert "with extended hours." in code
    assert "3 stocks of $1M and over" in code
    table = text.split("Share of the daily bar's volume")[1].split("Half days")[0]
    header = "| all sizes | under $1M | $1M to $10M | $10M to $100M | $100M and over"
    assert header in table
    half_way = next(line for line in table.splitlines() if line.strip().startswith("0.500"))
    assert half_way.count("46.2% (46.2%-46.2%)") == 6 and "42.9% (42.9%-42.9%)" in half_way


async def test_half_days_are_reported_apart_from_the_full_day_curve(harness):
    text = await summarise(harness)

    half = text.split("Half days")[1].split("Curve in code form")[0]
    assert "1 sessions, 3 stock-days" in half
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
    assert "no stock-days of $1M and over captured" in text


def test_a_directory_with_no_plan_says_so(tmp_path):
    assert "nothing to summarise" in build_summary(tmp_path, ExchangeCalendar())
