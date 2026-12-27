# Spec: Milestone 4: The Report

Kind: Spec
Map: none
Ref: none

`docs/vision.md` is the authority; this spec is rewritten in place when reality differs.

## Problem statement
An Alert says one stock is worth attention now, but a friend who wants to know more has to leave Discord.
RocketStocks already stores the stock's Popularity history, daily bars and what it did after earlier Trigger hits, and none of it is visible there.
There is also no way to ask about a stock that has no Alert.

## Solution
A Report: one per-stock view of RocketStocks' own data, readable on a phone.
It posts by itself into every Alert's thread and stays as posted.
`/report TICKER` gives the current one privately, with a Share button that posts that same Report for everyone.

## User stories
1. As a friend reading an Alert, I want its Report in the thread, so that I can see the background and discuss the same numbers as everyone else.
2. As a friend curious about a stock, I want to look it up privately, so that I don't fill the channel.
3. As a friend who found something, I want to share the Report I'm looking at, so that others can talk about it.
4. As any reader, I want every gap named with its reason, so that I never mistake missing data for zero.
5. As John, I want to know who uses `/report` and how often, but not which tickers, so that the kill test has facts and lookups stay private.
6. As the operator, I want a failed Report never to delay an Alert, and to be told when one is given up.

## Implementation decisions

### Layout
The Report is posted in the component layout the Alerts use, sized for a phone (invented stock and numbers):

```
ABCD Report
+ panel ----------------------------------------------------------+
| ABCD · Example Corp                                             |
| $42.10 at the close of Mon Dec 21, +6.20% from the previous     |
| close                                                           |
| Next earnings: Feb 4, 2027 (after the close)                    |
+-----------------------------------------------------------------+
[Share] [Paper trade]
[graph: daily candles with a 20-day average, volume, mentions]
Volume and mentions are 2x normal or more; the price is up 6.2%
on Mon Dec 21.
Price:  Options:  Popularity:  Past hits:
> Popularity          #12 with 340 mentions, 5.7x normal
> Price and volume    +6.2% on Mon Dec 21, volume 3.1x normal
> Options             150 contracts, 1.5x normal
> Past hits           6 Popularity surge, no Volume surge
As-of times
```

- A thread Report's panel is its Trigger's colour (Popularity blue, Volume amber); `/report`'s is grey.
- The panel names the stock and its price with the change from the previous close: the latest reading of the session under way, or else the last close.
  A thread Report shows the price saved with its Alert, with its quote time, or the reason it is missing.
- Next earnings: a thread Report repeats what its Alert saved; `/report` reads the latest nightly earnings snapshot, and says why there is none or that the calendar is out of date (more than two sessions old).
- The note's conclusion names the measures at 2x their normal or more, with the direction of the price, or says none is.
  The measures are volume, mentions, options volume, and the price move against the stock's typical move (not for SPY, which has no benchmark).
  A measure that cannot be compared is not counted as normal: the conclusion says "that could be compared".
- Each row is closed on a one-line finding; open, it holds the figures and a line on how to read them.
  `/report` adds a Track record row for each Trigger, or kind of hit, that has fired on the stock.
- A Track record row graphs the sizes of the 5-day moves after past cases, in typical moves, against the same stocks' ordinary days.
  With too few cases, or before the nightly job has stored the spread, a line says why there is no graph.
- A `/report` too long for one post says its Track record rows in fewer characters; each still explains its own table. No figure is dropped.
- One exception to a line on how to read each row: a Report, in a thread or from `/report`, still over Discord's limit drops these lines one at a time, the last row's first, until it fits. No figure is dropped, and a Report that fits keeps every line.
- Share and Paper trade sit inside the post, below the panel.
- A section that cannot be read keeps its row and says so.
- The Popularity row opens on a graph of mentions every 30 minutes over five days, above the price every 15 minutes, with market hours shaded. A missed poll or reading is a gap, and with no 15-minute readings the price pane says why it is missing.
- The Price and volume row opens on a graph of the change over three months beside SPY's. SPY's own Report draws SPY alone and says there is nothing to compare it with.
- A row's graph holding a suspected split has no price line and says why. One that cannot be read or drawn is left out on its own.
- Moments use Discord timestamp markup; session dates are shown as dates.
- The wording describes and never advises, and nothing is labelled "Unusual": a multiple is shown, and deciding what is Unusual belongs to a Trigger.
- The Report goes through the bot's one rendering layer and its size limits.

### One Report, two uses
- One build takes a stock and an as-of time and reads nothing newer than that time.
- A thread Report's as-of time is its Alert's poll, so the two show the same Popularity reading. `/report` uses now.
- The thread Report also repeats the price saved with the Alert, with its quote time, or the reason it is missing.
- The thread Report leaves out the Track record, which the Alert above it shows, and leaves its own Alert out of Past surges.
- `/report` shows the Track record of each Trigger that has fired on the stock, and none when no Trigger has.
- `rs_query` reads, `rs_analysis` holds the maths, and the bot combines and renders them. The bot still never calls a vendor.

### Popularity
- The current reading is the stock's reading at the latest poll. If it was absent from that poll, the section says so and gives when it was last listed.
- Normal is the existing Popularity Baseline: the median over the 14 days before the current Eastern day, where absence at a completed poll counts as zero mentions. It uses the code that ranks Alerts.
- When normal is zero mentions there is no multiple: the text says the stock is not normally discussed.
- With too few polls for a Baseline, the reading is shown with "too little history to say what's normal".

### Price
- Prices are stored daily closes, dated by session. During the day that is the previous session; the new close arrives with the evening sweep.
- A move over 1, 5 or 20 sessions is close to close. "vs SPY" subtracts SPY's move over the same sessions.
- "x typical" is the size of the move against SPY over the stock's typical move for that many sessions, using the Outcomes definition (at least 120 of 250 sessions), measured on the sessions before the move began.
- SPY's stored sessions are the session calendar. A stock whose last bar is older than SPY's says how many sessions behind it is.
- A window holding what looks like an unadjusted split shows "n/a" with that reason.
- SPY's own Report shows its moves and says there is no benchmark to compare it with.

### Volume
- Normal volume is the median of the 60 sessions before the one shown. Milestone 5's Trigger uses the same definition.
- Under 20 earlier sessions, volume is shown with "too little history to say what's normal".

### Graph
- Three panels on one date axis covering 3 months: daily candles with a 20-day average, above daily volume, above daily mentions. The range is not selectable.
- A candle is hollow when the session closed at or above its open and solid when it closed below. A session without a bar is a gap.
- The average is of the 20 sessions ending that day, and is missing unless each of them has a bar.
- A day's mentions are its highest reading. A completed poll day without the stock is zero; a day with no polls at all is hatched "no data".
- A graph holding a suspected split has no price candles or average and says why.
- Past hits are not marked; the Past hits row lists them.
- The Options row's graph shows the contracts its evening chain traded by strike, over every expiry, calls above the line and puts below, with the chain's stock price marked. Far strikes holding at most 1% of the volume at either end are left off and counted.
- The Past hits row's graph covers the Popularity surges among the hits listed: each day's mentions from 7 days before to 7 days after, as a multiple of that surge's Baseline, above its return against SPY. A return that is due or n/a is not drawn.
- It is drawn with matplotlib, off the event loop, as an image that suits Discord's dark theme, with a text description of what it shows.
- If drawing or attaching fails, the post goes out with a line saying the graph is unavailable.

### Past surges
- A row is one case of a Trigger on one Eastern day, as Outcomes define it, posted or not, live or replayed. Only the rule version most recently measured is used.
- The latest five are listed, newest first, with the total and the month stored Popularity begins. No average is shown.
- Posted Alerts appear at once. An unposted hit appears after the nightly job first measures it.
- A cell is "due" until the nightly run that can measure it has finished, and "n/a" when that run could not.
- The title stays "Past surges" while Popularity surge is the only Trigger.

### Missing data
- A section that cannot be computed stays in place with its reason. It is never dropped and never shown as zero.
- A section that fails unexpectedly is logged and says it could not be read; the others still show.

### Thread delivery
- Recording an Alert as posted also queues its Report, in the same transaction, so Alerts posted before this ships get none.
- Reports have their own delivery table keyed by Alert, with the same states, sending mark and attempt count as Alerts.
- The sweep delivers every waiting Alert and reply before any Report, so a Report never holds one up.
- After a crash, the bot looks in the thread for its own Report for that Alert before sending, so a Report never posts twice. Its marker and nonce cannot be confused with an Alert's.
- A Report still unposted an hour after the Trigger hit, or out of attempts, is given up with one Ops ping, unless Discord is already reported failing.
- A Report pings nobody. An escalation reply brings no second Report.

### `/report` and Share
- `/report` is for every member, in the server only. The answer is visible only to the person who ran it.
- The ticker field suggests up to 25 stocks from the latest Universe, symbol matches before company names.
- Input is normalised: any case, a leading `$`, and `BRK/B` or `BRK-B` for `BRK.B`.
- A stock outside the latest Universe gets a private "I don't track that". With no Universe stored, it says that instead.
- Share posts the same Report, without rebuilding it, where the command was run, with "shared by" the member and no notification to anyone.
- A Report can be shared once. The Share button goes away after that, or shortly before Discord's 15-minute limit. A bot restart also ends it. The Report and Paper trade stay.

### Usage record
- A new table holds one row per Report shown by `/report`: the member's Discord ID, the time and whether it was shared.
- The ticker is never stored, and is logged only when a Report fails. Failing to record a use never blocks the Report.
- `docs/operations.md` gives the query for uses per member per week.

### Database, permissions and docs
- The two new tables come with Alembic migrations and bot-only grants. The bot gains read access to Outcomes and the Universe tables; `serve` gains nothing.
- The bot needs Discord's Attach Files permission, added to `docs/operations.md`. Without it, Reports post without graphs and the operator is pinged once.
- `/report`'s past days are cached if the imported history makes it slow; the ticket records the time measured.
- Rewritten in place: the vision and `CONTEXT.md` (the name Report is final, the Track record rule), ADR 0004 (private `/report` with Share, the Report in the thread), and the 40-line spec cap in the vision and `CLAUDE.md`.

## Testing decisions
- Tests check what a reader sees and what is stored, over a real migrated TimescaleDB with a fixed clock and synthetic rows. Discord is faked at its edge.
- Main seam, new: the `/report` handler, from a ticker to the message sent. It covers every section, each missing-data reason, normalisation, suggestions, privacy, Share and the usage row.
- Second seam, existing: the delivery sweep with the fake Discord. It covers Alert before Report, retry, a crash between send and record, giving up, the as-of rule and no Report for older Alerts.
- The new maths (moves, normal volume, chart days) also gets direct tests in `rs_analysis`, as the Outcomes maths does.
- The graph is tested through the data it draws, plus one check that a valid image comes out. There are no pixel comparisons.
- The role tests prove the bot can read Outcomes and the Universe, and still cannot read Schwab tokens.
- Gates: ruff, mypy, import-linter, the clock and plan-citation gates, the migration drift check and CI's image build, with the graph drawn as the image's non-root user.

## Out of scope
Options and earnings sections; prices during the day; new Triggers; choosing a chart range; Reports for already posted Alerts; editing a posted Report; a Report button on Alerts; Reports through `serve`; AI-written text; comparing stocks; watchlists.

## Done
- On portainer, a real Alert gets its Report in the thread, and the graph and tables read properly on a phone.
- The usage record shows at least one friend besides John running `/report`, and at least one says they read Reports in Alert threads.
- The bot-restart rehearsal passes with a Report in flight, and CI is green.
- The kill test runs over what shipped.
