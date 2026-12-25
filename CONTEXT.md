# RocketStocks

RocketStocks scans the whole market for stocks worth your time that you would not otherwise hear about, and posts a small number of them per day in a private Discord server.
This glossary is the shared vocabulary; `docs/vision.md` says what is built.

## Language

**Popularity**:
How much a stock is discussed on Reddit (rank, mentions, upvotes from ApeWisdom), as a history over time.
_Avoid_: attention, buzz

**Popularity snapshot**:
One poll's reading of Popularity for one stock at one time.

**Intraday reading**:
One stock's price and volume so far that day, taken every 15 minutes while the market is open.
_Avoid_: tick, intraday quote, bar

**Universe**:
Every listed stock RocketStocks tracks on a given date, each marked **optionable** or not.
_Avoid_: symbol master, market

**Baseline**:
A stock's own recent normal for a measure (its typical call volume, its typical Popularity rank).
_Avoid_: threshold, average

**Usual range**:
The middle 80% of a stock's daily values over a stretch before the day shown (90 days for mentions, 60 sessions for volume), shaded on a graph; the **Baseline**, not this, decides what is Unusual.
_Avoid_: normal range, band

**Unusual**:
Far from the stock's own Baseline; never a fixed cutoff shared by all stocks.
_Avoid_: high, big

**Trigger**:
A named, versioned rule that decides a stock is worth attention now.
_Avoid_: signal, alert type, detector

**Popularity surge**:
The Trigger for a stock discussed far more than its normal.
_Avoid_: attention surge

**Volume surge**:
The Trigger for a stock trading far more than its normal volume for the time of day, whether or not its price has moved; price alone never fires it.
_Avoid_: volume accumulation, price and volume Trigger, breakout

**Alert**:
A short Discord post that one stock is worth attention now, with its Triggers as the reasons, a talking point, the Track record and the next Catalyst.
_Avoid_: notification, signal

**Candidate**:
A Trigger hit, stored with the selector's verdict on it, posted or not.
_Avoid_: signal, event

**Strength**:
A candidate's percentile among its Trigger's hits of the 30 days before its day, by how Unusual each was.
_Avoid_: score, confidence

**Bar**:
The strength a candidate must reach to post, set for each Trigger so a typical day yields about its share of the budget.
_Avoid_: threshold, cutoff

**Budget**:
The most Alerts posted in one US Eastern day, across all stocks and Triggers, with a most for any one Trigger; replies do not count.
_Avoid_: limit, quota

**Reply**:
A message in an Alert's thread when a later candidate on the same stock that day escalates (a new sub-rule, a clear rise in strength, or another Trigger's candidate that clears its own bar); it never pings.
_Avoid_: update, follow-up

**Report**:
The one per-stock view of RocketStocks' own data, attached to Alerts and available on demand.
_Avoid_: dossier, stock report, data card

**Outcome**:
What a stock did after a Trigger hit, posted or not, at 1, 5 and 20 trading days.
_Avoid_: result, return

**Track record**:
Outcomes summarised for one Trigger, or one kind of its hits (and later common Trigger combinations), saying "too few cases" when that is true.
_Avoid_: base rate, confidence

**Past hit**:
A day on which a Trigger hit a stock, listed in its Report with what the stock did afterwards, marked when that Trigger posted an Alert, or only a Reply.
_Avoid_: past surge

**Catalyst**:
A scheduled event that could move a stock; today only the earnings date.
_Avoid_: event, news

**Earnings preview**:
The weekly post ranking the week's earnings reporters by RocketStocks' data.
_Avoid_: digest, screener

**Paper trade**:
A buy or sell of whole shares with pretend money, filled at the live price.
_Avoid_: portfolio sim, order

**Waiting trade**:
A paper trade placed while the market is closed, which fills at the next open.
_Avoid_: pending order, limit order

**Leaderboard**:
The ranking of players by account value, each also compared with SPY since their first trade.
_Avoid_: standings

**As-of time**:
When a fact was true; every number shown carries one.
_Avoid_: timestamp

**Ops ping**:
A message to the operator that something needs a human.
_Avoid_: alert (reserved for stocks)

**Tombstone**:
A stored record that a fetch was attempted and failed; it means "no observation", never zero.
A stock missing from a Popularity listing that was fetched is an observation (zero mentions), not a Tombstone.

## Relationships

- A **Popularity** history is made of **Popularity snapshots**.
- A stock is **Unusual** when it is far from its own **Baseline**.
- A **Trigger** decides a stock is worth attention now; an **Alert** carries its **Triggers** as the reasons.
- Every **Trigger** hit is a **Candidate**; one whose **Strength** clears the **Bar** posts as an **Alert** while the **Budget** lasts, and a later one on an alerted stock that day may become a **Reply**.
- An **Alert** carries a talking point, the **Track record** and the next **Catalyst**, and comes with a **Report**.
- An **Outcome** is what a stock did after a **Trigger** hit, posted or not; a **Track record** summarises **Outcomes** for one **Trigger**, or one kind of its hits (**Volume surge** keeps one for volume only and one for volume with a price move).
- A **Report** lists a stock's **Past hits** of every **Trigger**, one for each **Trigger** and day.
- An **Alert** is only ever about a stock; a message to the operator is an **Ops ping**.
