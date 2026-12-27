# Spec: Milestone 7: Paper trading

Kind: Spec
Map: none
Ref: none

`docs/vision.md` is the authority; this spec is rewritten in place when reality differs.

## Problem statement
A friend who likes a stock from an Alert has nothing to do with that opinion but post it, and nobody remembers later who was right.
The server has no friendly way to act on what RocketStocks shows, or to compare picks.

## Solution
Every member can trade with $10,000 of pretend money, from `/trade` or a button on a Report, at live prices.
Fills are posted for everyone, and one Leaderboard ranks the players and shows each against SPY.
It is an experiment, kept small, and it is removed if friends stop using it.

## User stories
1. As a friend, I want to buy a stock at the price it has right now, so that my pick counts from the moment I made it.
2. As a friend reading a Report, I want to trade from it with a tap, so that I don't have to type a command on my phone.
3. As a friend with a day job, I want to place a trade in the evening and have it fill at the open.
4. As a friend, I want to see what I hold and how each position is doing.
5. As a friend, I want to see who is ahead, and who is beating the market.
6. As a friend, I want to see what others buy, so that we can talk about it.
7. As a player, I want splits and delistings handled for me, so that my account stays right.
8. As John, I want to know whether friends still play, so that the kill test has facts.

## Implementation decisions

### Account
- Any member can play. The account opens with the player's first filled trade, with $10,000 in cash. The amount is the same for everyone, there are no top-ups or resets, and the game never restarts.
- Players buy with cash they have and sell shares they own: whole shares only, no shorting, no borrowing, no fees, and no limit on one stock.
- Money is kept in exact decimals. Dividends are ignored, for players and for SPY.
- The record of fills, corrections and closed positions is the truth. Cash, positions and returns are worked out from it, so they cannot drift apart.

### Commands and the button
- `/trade buy TICKER SHARES`, `/trade sell TICKER SHARES` (or `all`), `/trade positions` and `/trade leaderboard`. The ticker search is the one `/report` uses.
- Any stock in the latest Universe can be bought, ETFs included.
- Every Report from `/report`, shared Reports and Reports in Alert threads carry a neutral **Paper trade** button. It opens a short form for buy or sell and the number of shares, and then behaves as the command does. It keeps working after a bot restart. Alerts have no button, and Reports posted before launch are left as they are.
- A trade has no confirmation step and cannot be undone once filled.

### Fills in market hours
- The bot stores the request and wakes ingest, which asks Schwab for one live quote, checks the account and fills the trade. This is how `/setup schwab` already passes requests, and the bot still never calls Schwab.
- The fill price is the stock's last trade, and the answer gives the price and its time. Only ingest changes an account, one request at a time.
- A trade is refused, with the reason, when the player lacks the cash or the shares, the stock is unknown, Schwab is failing or signed out, or the stock last traded more than 15 minutes ago (which covers most halts). It never falls back to a stored price.
- The Schwab adapter reads when a stock was last quoted, not when it last traded; it gains the trade time.
- A request that is not settled within a minute is cancelled, so a trade never fills later by surprise.

### Trades placed while the market is closed
- Outside regular hours (half days included) a trade is accepted as **waiting** and fills at the next open. This is the only kind of waiting trade: no limit prices and no expiry dates.
- When a buy is placed, it must be affordable at the last stored price, and that much cash is set aside. A waiting sell sets its shares aside, and its proceeds can be spent only once it fills.
- From the open, ingest asks for quotes once a minute and fills each waiting trade at the first quote whose last trade is from that session's regular hours, in the order they were placed.
- A buy that costs more than its own set-aside cash plus the player's free cash is cancelled whole, and the player is told the price and the shortfall. A trade whose stock has no price by the close is cancelled too.
- Waiting trades are listed in `/trade positions`, where the player can cancel them until they fill.

### Splits
- Each quote for a fill, and each intraday reading of a held stock or of SPY, is checked against the close stored for the session before, for two signs of a split. Either one puts the stock **on hold**:
  - Schwab's previous close differs from that close by about a split ratio (within 5 percent of any whole number either way, or of 3-for-2). A smaller difference is no sign: the evening corrects nothing else, and how closely the two sources agree has not been measured.
  - The price differs from that close by about a whole-number ratio (within 5 percent, either way). This is for the case that Schwab does not correct its previous close on the morning of a split. 3-for-2 is left out: real moves of a half or a third are common and such splits are rare.
- Which of the two Schwab's behaviour calls for has not been measured, so both are checked; the second can be dropped if the check after launch (#262) shows it is not needed. It will sometimes hold a stock that really doubled or halved.
- A split the morning misses, such as a 3-for-2 with an uncorrected previous close, is put right that evening from the split day on, sales included.
- With no close stored for the session before (a new listing, a missing bar), nothing is checked: a different previous close is then no sign of a split.
- A stock on hold cannot be traded, by anyone, keeps its value at that last good close and says why. Shares bought on the day the hold was raised, before it was, are already at that day's price: they keep their value at the fill price, and so does SPY for an account opened on or after that day. Shares sold that day are taken off those bought that day first, whatever the order: if the stock did split, part of the older shares is still there after a sale of the old count. Waiting trades on it are held too: they neither fill nor are cancelled at the close. A player can still cancel one.
- That evening the daily bars job, which already compares Schwab's history with ours, settles it. It does held stocks right after SPY. For a split (any whole number either way, or 3-for-2) it corrects the shares and the purchase price; otherwise it releases the hold unchanged. A price adjustment that is not a split (a spin-off) is ignored, as dividends are. A split it finds in a stock that was never on hold is corrected the same way.
- Only what was held before the split is corrected; a fill made on the split day or later is already at the new price. SPY's starting price is corrected for every account.
- A part-share left by a split is paid out in cash, at what one new share was worth at the close before it. A waiting trade placed before the stock first traded at the new shares (the open of the split day) has its shares corrected and rounded down, and a buy sets aside that much less cash; if none are left it is cancelled. Held waiting trades then wait for the next open.
- A player a split changes anything for gets one direct message about it, and positions lists it.
- The correction, the bars it is worked out from and the end of the hold are committed together.
- A held stock that leaves the listings while on hold is closed at its last good close.
- A position closed before its split was recorded, at a price from before the split, stays as it was paid; one closed at a price from after it is paid for the corrected shares.
- A position still on hold after two evenings sends an Ops ping.

### Halts, delistings and ticker changes
- A halted stock stays in the account at its last price, with its As-of time, and cannot be traded until it trades again.
- A held stock missing from five stored Universe snapshots in a row is closed at its last stored price, and the player gets the cash. Our data cannot tell a buyout, a rename and a failure apart. This is about right for a buyout and generous for a failure, and after a rename the player can buy again under the new ticker.

### Positions and the Leaderboard
- Both are valued from the latest intraday reading, or the latest daily close when that is newer, each with its As-of time. A fill newer than both values the position until the next reading.
- **Positions** shows cash, account value and return, each holding (shares, average price, value, gain), waiting trades, and what changed in the last 7 days without the player asking (a cancelled trade, a split, a closed position).
- **The Leaderboard** ranks players by account value, with their return and **vs SPY**: their return less SPY's since their first fill, in percentage points. SPY's price is fetched with each account's first fill and is corrected for splits as well. Members who left the server are not shown.

```
Leaderboard (as of 2:15 PM ET)
1  Sam    $11,840  +18.4%  vs SPY +6.1
2  Alex   $11,200  +12.0%  vs SPY +9.5
```

### What is public
- Each fill posts one line in the paper trading channel, and pings nobody: `Sam bought 10 NVDA at $182.40 (10:42 AM ET)`. It is delivered as Alerts are: stored first, swept if missed, never twice, and not posted once it is over an hour old.
- An admin picks the channel with `/setup channels` (`add`, `remove`, `show`, like `/setup roles`). It is stored in the database and takes effect without a restart, and `add` refuses a channel the bot cannot post in. Without one, trading works and fills stay private.
- Refusals and waiting trades are answered privately. Positions and the Leaderboard open privately with a Share button that works as `/report`'s does.
- When something happens to an account later (a waiting trade filled or cancelled, a split, a closed position), the player gets a direct message. If they block those, `/trade positions` still shows it.

### Use, database and docs
- A table records who opened positions or the Leaderboard and when, as `/report` does. With the fills, it answers the kill test, and `docs/operations.md` holds the query.
- The bot may add requests, cancel waiting ones, mark deliveries and set the channel; only ingest writes fills, corrections and closes; `serve` reads none of it.
- Paper trading is user state: it joins the irreplaceable list in `docs/operations.md`.
- Wording stays descriptive: nothing suggests a trade, a price target or a size.

## Testing decisions
- Tests check what is stored and what a player sees, over a real migrated TimescaleDB with a fixed clock and synthetic rows. Schwab and Discord are faked at their edges.
- Main seam, new: one pass of ingest's trade handler, from stored requests and faked quotes to the stored result. It covers buys, sells, each refusal, old trades, a dead token, the one-minute limit, the open, half days, set-aside cash, cancelling, and two requests at once that together cost more than the cash.
- The bot's `/trade` handlers and the Report button, from the interaction to the message sent: each answer, privacy, Share, a button pressed after a restart, the Leaderboard's order and vs SPY, and `/setup channels` with a channel the bot cannot post in.
- Existing seams: the bars job (a split both ways, part-shares, a false alarm, a spin-off), the nightly Universe job (five missing snapshots, and four then back), the intraday poll (holds) and the delivery sweep (one post per fill, stale fills, no channel).
- The account maths gets direct tests in the analysis library, including that an account rebuilt from its record gives the same cash and shares.
- The role tests prove the bot cannot write a fill and `serve` reads no paper trading.
- Gates: ruff, mypy, import-linter, the clock and plan-citation gates, and the migration drift check.

## Out of scope
Shorting (a planned follow-up, once friends play); limit and stop orders; fractional shares; dividends; options; pre-market and after-hours fills; seasons and resets; a trade history view; roundups, awards and charts; a button on Alerts; moving the Alert channel into `/setup` (#258); paper trades through the API.

## Done
- At least two friends besides John have each had a trade filled on portainer.
- A trade placed in the evening has filled at the next open, and its fill has posted once.
- The positions, the Leaderboard and the button's form read properly on a phone.
- The ingest-restart and token-expiry rehearsals pass with a trade waiting, and CI is green.
- The kill test runs over what shipped.

**Kill test.** The first review is 8 weeks after launch, then at every milestone close. Paper trading is a candidate for removal when fewer than two friends besides John traded, or opened their positions or the Leaderboard, in the last 30 days. John decides; nothing is removed automatically.

## Further notes
- **First check, before anything is built on it:** whether Schwab's quotes on John's account are real-time, and whether they carry the time of the last trade. If they are delayed, a player with a live quote could trade on a known price, so the fill rule goes back to John.
- **Second check, after launch (#262):** whether Schwab's previous close is already adjusted on the morning of a split. Neither behaviour has been measured and the build does not wait for it: a hold is raised on either sign (see "Splits"). Live readings stored by milestone 5 answer it as soon as they cover a split; `docs/operations.md` says how.
- It needs milestone 5's readings running on portainer. Nothing else blocks it.
- v1's paper trading had 4 trades by one user, with pending orders, snapshots, a weekly roundup and awards.
