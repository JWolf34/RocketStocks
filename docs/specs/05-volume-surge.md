# Spec: Milestone 5: Volume surge

Kind: Spec
Map: none
Ref: none

`docs/vision.md` is the authority; this spec is rewritten in place when reality differs.

## Problem statement
RocketStocks only notices a stock when Reddit does.
A stock can trade many times its normal volume for hours and nobody in the server hears of it, because prices and volume are stored once a day, after the close.
The Report has the same blind spot during the day, and it shows nothing from the options chains collected every night.

## Solution
A second Trigger, Volume surge, posts an Alert when a stock trades far more than its normal volume for the time of day, often before its price has moved.
It shares one small daily budget with Popularity surge, so the channel stays quiet.
The Report gains today's price and volume while the market is open, and an options section.

## User stories
1. As a friend, I want to hear about a stock trading unusually heavily while the day is still going, so that I can look at it before everyone knows.
2. As a friend, I want an Alert to say whether the price has moved yet, and to show how similar cases played out, so that I know which situation I am looking at.
3. As a friend, I want at most a handful of Alerts a day whatever fires, so that I keep reading them.
4. As a friend, I want to choose pings for Popularity, Volume surge or both.
5. As a reader of a Report, I want today's price and volume and last night's options activity, so that it agrees with the Alert above it.
6. As John, I want the 15-minute readings through the API, so that my research can see when in a day a move happened.
7. As the operator, I want to turn Volume surge off from Discord, so that a bad day is quickly ended.

## Implementation decisions

### Intraday readings
- Every 15 minutes of the regular session, from 15 minutes after the open to the close, ingest reads batch quotes for the latest Universe and SPY, and stores price, volume so far, quote time and origin (live or backfilled) per stock.
- Each poll leaves a record of how many stocks were asked, read and failed. A stock without a reading at a poll is unobserved, never zero. A poll failing above about 5% pings Ops; a missed poll is not caught up.
- Readings are kept indefinitely in a compressed hypertable. Growth is measured in the first days; the estimate is 2 to 4 GB a year.
- A backfill tool fills the past from Schwab's five-minute bars (about 260 days, a median of 191 sessions per stock), marked as backfilled. It can be rerun to fill gaps, resumes where it stopped, and yields to the nightly passes on the shared call budget. A backfilled reading never posts an Alert.
- Five-minute bars hold less volume than the daily bar, while live quotes agree with it (see the Schwab facts). So a backfilled reading keeps Schwab's raw volume and stores a scale factor beside it: that stock's daily bar volume for the day over its five-minute total (pre-market, regular hours and the bar that starts at the close). Judging, ranking, the replay behind the Track records and the launch test use volume times factor. Live readings, daily bars and prices are never changed.
- The reading at the close counts the bar that starts at the close, because a live quote there already holds the closing auction. So a scaled reading at the close equals the daily bar. Half days close earlier and follow the same rule.
- A day with no daily bar, no five-minute volume or a suspected split gets no factor, and its backfilled readings are not judged. A missing factor never means 1.

### Normal volume for the time of day
- A stock's normal for a full day is the Report's: the median of the 60 sessions before today, at least 20.
- Its normal by a given time is that, times the share of a day's volume the market has usually traded by then. The curve is indexed by the share of the session elapsed so that half days work. One curve judges every stock; a second is only shown in Reports on small stocks.
- The probe measured the curves on 180 sessions, 2026-04-07 to 2026-12-22, from scaled five-minute volume. They apply to live quotes and to scaled readings alike. Their last point is the whole day, so the step from the second-last mark to the close is big: the closing auction. Between two marks a curve is a straight line.
- Judging, ranking, the replay and the launch test use the curve of stocks trading $1M a day or more (53,039 stock-days of 300 stocks), whatever the stock's size and whatever the dollar volume floor is.
- A Report's volume line on a stock under $1M a day (normal full-day volume times the last close before the session) uses that size's own curve (15,772 stock-days of 100 stocks), since on the shared one its volume would read about 45% high.
- One curve by size is not exact: stocks of $1M to $10M a day trade earlier than it says and larger ones later, so the 3x rule acts like about 2.5x for the first and about 3.3x above. This is looked at again when the curve is measured from live readings (#244).
- Limits of the scaling: the live comparison covers 60 stocks on one afternoon (12:21 to 15:21 ET, 2026-12-23) and no morning. A single stock's scaled volume is an estimate: in 91% of the cases compared it was within 25% of the live quote.
- Live readings replace the scaled ones in the 30-day ranking as they build up, and the curve is measured again from live readings (#244).

### The Trigger
- Eligible: a company's shares (class shares and depositary shares included; ETFs, warrants, rights, units, preferreds and notes excluded, by the Universe's flag and listed name), a last price of at least $1, and a normal of at least $1M traded a day. The two amounts are constants of the rule, so changing one bumps its version, and each hit stores the values it was judged on.
- **Unusual volume** fires at 3x the stock's normal for the time of day or more.
- **Price move** fires when Unusual volume does and the move since the previous close, less SPY's, is at least 2x the stock's typical daily move as Outcomes define it. Price alone never fires.
- It judges readings from 30 minutes after the open to the close. The start is a constant of the rule, so changing it bumps its version.
- 3x and 2x are starting values. They are settled after launch, on the replay, by how many stocks hit and before the launch test's result is looked at, never by Outcomes, so the test below stays honest.
- Missing or old quotes, too little history, a suspected split and a backfilled reading with no scale factor never fire. With no typical move or no SPY reading, Unusual volume can still fire, and the price comparison is labelled missing.
- A split is suspected, at any ratio, when a reading's previous close is more than 2% from the stored close of the same session, since the two are then on different bases. With that session's bar not stored, the latest stored close stands in and the two must be more than 20% apart. A reading without a previous close is not judged. The Report's line on today's volume follows the same rule.

### Selection
- The raw score is how rare the volume is for that stock: its distance from its own normal, measured against how much its daily volume usually varies. Price plays no part.
- Strength and the bar work as for Popularity, replaying the current rule over stored readings of the 30 days before.
- While two or more Triggers post, the budget is 6 Alerts per Eastern day, at most 4 from one Trigger, and each Trigger's bar is set for about 3 on a typical day. A Trigger posting alone has a budget of 5 and a bar set for about 5, whichever Trigger it is.
- On a stock already alerted that day, a hit from another Trigger replies only if it clears its own bar. Within one Trigger the existing rules stand, and strengths are compared only within a Trigger. The limit of 3 replies per stock per day covers all Triggers. Replies never ping.
- An administrator chooses what a Trigger posts with `/setup posting`: Off, On, or for Volume surge alone Price moves only. With nothing chosen, Popularity surge is on and every other Trigger is off. The choice is read on each run of the Trigger's job, so a change needs no restart.
- A hit that may not post is stored with a verdict saying it was withheld. If the choices cannot be read, the run fails and is retried; no choice is assumed.

### Outcomes and Track records
- Volume surge has two Track records: volume only, and volume with a price move. An Alert shows the one it matches. Popularity keeps one.
- A case's kind is that of the hit it is timed by: the hit that posted, or the first hit of the day when none did.
- A case is timed by its own Trigger's Alert or hit, never by another Trigger's Alert on the same stock.
- Outcomes keep the next session's open as entry, at 1, 5 and 20 sessions.
- Volume surge adds a rest-of-day line: from the first reading after the hit to that day's last, less SPY's, shown as the typical move and the share that beat SPY. It has no "x typical", and a hit on the last reading has none.
- History comes from replaying the rule over the backfilled readings.
- **Launch test, per kind,** run after launch: Volume surge posts once the curve is measured and the history backfilled, without waiting for it. After the hit, the share of cases moving 2x typical or more must exceed the same stocks' ordinary share at one or more of the three horizons, by more than chance (a 95% interval resampled by day).
- If volume only fails, it is withheld: posting is set to Price moves only. If both fail, posting is turned off and John decides on the numbers.

### Alert
- The Alert is in Discord's component layout, in descriptive words only and in the Volume colour (amber):
  1. A header line: the role ping, the ticker and its multiple of normal volume for the time of day.
  2. A panel with the ticker, company name, price with its change from the previous close, and next earnings or why it is unavailable.
  3. The main graph: the last five sessions in 15-minute steps, price above shares traded, with a typical day dashed.
  4. A note: a bold conclusion, then labelled facts for Activity, Price response and Track record, plus Earnings when the date is unavailable.
  5. Rows that start closed: Activity, Price response, Track record and Trigger criteria.
  6. A source line with the As-of time of the reading that fired, ending in the post's marker.
- The conclusion's first part is "Volume is at a three-month high" when the shares so far are at least every full day of the three months before, otherwise the multiple of normal by this time of day. A history shorter than that, or holding a suspected split, claims no high.
- Its second part is "barely moved" up to 1x the stock's typical daily move, the percentage between 1x and 2x, and a notable move from 2x, or that the price moved first when the 2x move came in the session before. A Price move whose own change is under 2x is a notable move against SPY, unless the price moved first. With no previous close it says the change could not be measured, and with no typical move it gives the percentage alone.
- The Activity row opens on a graph of the shares so far today against the usual range and the latest two Past hits of Volume surge with stored readings and no split since, above the stock's and SPY's change today. Its **Usual range** is the middle 80% of the 60 sessions before (at least 20).
- The Price response row opens on a graph of the change over three months beside SPY's, as a Popularity Alert's does.
- The Track record row names the kind of hit it covers and keeps the rest-of-day line.
  It graphs the sizes of that kind's 5-day moves, as the Popularity Alert's row does (see the Report's spec).
- Shares per 15 minutes are the differences of the stored readings, a backfilled one with its scale factor. A missed reading or one without a factor is a gap, never zero. A half day is drawn as long as it was.
- With fewer than five sessions stored the main graph shows those there are, and with none it is left out with the reason. A window holding a suspected split has no price line, and says why.
- Nothing newer than the reading that fired is shown: the figures are the Alert's payload, the rest is read as of that reading.
- A graph that cannot be read or drawn, or is not ready within 10 seconds, is replaced by a line saying why. If Discord refuses the images the post goes once more without them.
- Volume surge has its own role in `/pings`, mapped with `/setup roles`.

### Report
- **Today:** while the market is open, and until that session's daily bar is stored, Price and Volume each gain a line from the latest reading at or before the Report's as-of time. A thread Report therefore shows its Alert's own reading. A reading over 30 minutes old in market hours is labelled so.
- The tables and the chart keep using daily closes.
- **Options**, after Volume, from the latest stored evening chain:

```
Options (session of Mon Dec 21)
  Calls 12,400 · Puts 3,100 (80% calls)
  15,500 contracts, 2.8x its normal 5,500
  Open interest (Fri Dec 18): 84,000 calls, 41,000 puts
  Priced-in move: ±6.3% by Fri Jan 16
  Most traded (open interest of Fri Dec 18)
    Jan 16 $25 call   4,200 (open interest 610)
```

- Normal contracts use the Volume definition: 60 sessions, at least 20.
- Open interest comes from the morning pass only, because the evening chains carry 0 for most contracts. Total open interest is what it settled for that session, or for the session before until then. Each of the three most traded contracts is compared with what it settled for the session before, from before that session's trades. The session is named. When that morning pass has no record or failed for the stock, open interest is shown as unavailable with the reason, and a contract a successful pass did not list is shown as unavailable, never as 0.
- The priced-in move is the at-the-money call plus put over the stock's price, on the first expiry at least 7 days out. Missing or too-wide quotes give a reason instead.
  7 days count from the chain's session, the stock's price is the one the chain carried, and each contract is priced at the middle of its bid and ask. A leg with no bid, or an ask under its bid, is missing. The quotes are too wide when the two spreads together are more than half of the two middles together. Adjusted (non-standard) contracts are left out.
- "No listed options" and a chain that could not be fetched are said as such.
- Past surges becomes **Past hits**, covering both Triggers: the latest five together, newest first, each marked P or V, with each Trigger's total and since when (Popularity's from its first stored poll, Volume surge's from SPY's first stored reading). The chart marks the past hits of both.
- A row is marked `*` when its Trigger posted an Alert on the stock that day, and `+` when it posted no Alert but replied in the other Trigger's thread. A posted Alert or reply is listed before the nightly job measures it; any other hit is listed once its first Outcome is measured.
- A thread Report leaves out the day of its own Alert.
- `/report` shows the Track record of each Trigger and kind that has fired on the stock, Volume surge's two kinds each on their own.

### API
- One new read serves a stock's intraday readings for a date range, following the existing reads: As-of times, origin, raw volume with its scale factor, and gaps labelled. No hits, Alerts, Outcomes or Track records.

### Database, permissions and docs
- Migrations add the readings and poll records, the withheld verdict and what the Track record needs for kinds and the rest of the day. ingest writes them; the bot gains read access to readings and chains, and `serve` to readings only.
- `docs/operations.md` gains the probe, the backfill, the settings, the off switch and the new disk figures. The probe's results go in the Schwab facts.

## Testing decisions
- Tests check what is stored and what a reader sees, over a real migrated TimescaleDB with a fixed clock and synthetic rows. Schwab and Discord are faked at their edges.
- Main seam, new: one poll of the intraday job, from faked quotes to the stored readings, candidates and Alerts. It mirrors the Popularity poll's tests, and covers eligibility, both sub-rules, hours, half days, missing inputs, the shared budget, cross-Trigger replies and the off switch.
- Existing seams: the `/report` handler (today lines, options, Past hits, each missing-data reason); the delivery sweep (the new Alert, its role and its Report); the nightly Outcomes job (kinds, rest of day, case timing); the API's routes; and the Schwab adapter for batch quotes and five-minute bars.
- The new maths (the curve, the raw score, the priced-in move) also gets direct tests in the analysis library.
- One test proves that a replay over stored readings makes the same hits as the live poll did.
- The role tests prove the bot still cannot read Schwab tokens and that `serve` reads readings but no judgments.
- Gates: ruff, mypy, import-linter, the clock and plan-citation gates, and the migration drift check.

## Out of scope
Options activity and open-interest Triggers (milestone 6); intraday chains; pre-market and after-hours; price-only hits; per-stock volume curves; Greeks, max pain and IV rank; open-interest changes; combined Track records for two Triggers; Volume surge data through the API; earnings.

## Done
- The probe and the backfill are recorded, and Volume surge is posting in the friends' channel. It launches before its launch test and is tuned afterwards; there is no silent period.
- After launch, the 3x and 2x values are confirmed or changed on hit counts alone, and then the launch test is run and recorded, with a pass or fail for each kind.
- Over 10 trading days of posting, no day has more than 6 Alerts, or more than 4 from one Trigger.
- The options section and the "today" lines read properly on a phone.
- Stored readings answer whether judging can start 15 minutes after the open.
- The ingest-restart and token-expiry rehearsals pass during market hours, and CI is green.
- The kill test runs over what shipped.

## Further notes
- The probe, normal volume and the launch test need portainer redeployed and its daily bars filled in for the Universe (#170).
- An earlier study of 136,321 full-day cases like volume only (2005 to 2026) found no edge in direction. It did not measure the size of the moves, which is what the launch test does.
