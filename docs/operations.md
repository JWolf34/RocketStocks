# Operations

This is the operator's guide to running RocketStocks on the deploy VM.
It covers making a release, deploying it as a Portainer stack and setting it up in Discord, upgrading and rolling back, signing in to Schwab, serving the read API, the two rehearsals, the nightly sweep and the night that records it, day-to-day procedures, disk space, and what to back up and how to restore it.
Each procedure lists the exact commands and what to expect.

## Conventions

- The deploy VM needs no copy of the repo and builds nothing.
  The stack is a Portainer stack made from a release's `docker-compose.yml`, and every step below runs in Portainer or in a `bash` shell on the VM.
- The stack is named `rocketstocks-v2`.
  Its containers are therefore `rocketstocks-v2-<service>-1` (`timescaledb`, `migrate`, `ingest`, `bot`, `serve`), its network `rocketstocks-v2_default` and its database volume `rocketstocks-v2_timescale_data`.
- The stack's variables are its "Environment variables" in Portainer (Stacks, `rocketstocks-v2`, "Editor" tab; click the "Environment variables" heading to open them).
  `env.example` on each release page lists them all (it is the repo's `.env.example`).
- The shell commands need a user that can run `docker`; if yours cannot, start a root shell with `sudo -s` first (`sudo` in front of `rs_run` does not work).
- Four shell functions are used below; define them once per shell:
  ```
  psql() { docker exec -i rocketstocks-v2-timescaledb-1 psql -U postgres -d rocketstocks "$@"; }
  rs_image() { docker inspect -f '{{.Config.Image}}' rocketstocks-v2-migrate-1; }
  rs_run() {  # rs_run <service> [docker run options] <image> <command>
    local like="rocketstocks-v2-$1-1"; shift
    docker run --rm --network rocketstocks-v2_default \
      --env-file <(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' "$like") "$@"
  }
  counts() {  # rows per table, one "table|rows" line each
    psql -X -At <<'SQL'
  SELECT format('SELECT %L AS t, count(*) FROM %I', tablename, tablename)
  FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename \gexec
  SQL
  }
  ```
  Tools run inside the image, so the VM needs no Python of its own.
  `rs_run migrate "$(rs_image)" python -m <tool>` runs one in a throwaway container of the deployed version with the variables of the `migrate` container, among them the superuser DSN; `rs_run ingest` gives it ingest's (the Schwab credentials and ingest's database role).
  A file the tool reads goes in as a read-only mount, for example `-v ~/file:/data/file:ro` before the image.
  SQL snippets run through `psql`, and the `-X`, `-At` and heredoc uses pass extra flags to it.
- On a development machine the same tools also run from the shared venv (`uv sync --all-packages`, then `.venv/bin/python -m ...`), with `.env`'s `RS_DB_URL`, the superuser DSN on `127.0.0.1:5498`, exported first (if you copied `.env` from `.env.example`, uncomment that line and put your `RS_DB_PASSWORD` in it; do not source `.env`: it has unquoted spaces and CRLF line endings):
  ```
  export RS_DB_URL="$(grep '^RS_DB_URL=' .env | cut -d= -f2- | tr -d '\r')"
  ```
- Never paste real dumps, tokens or webhook URLs into a pull request or the repo.
  Row counts, ids and timestamps are fine.

## Variables to set in production

The stack's variables hold secrets, wiring and a few debug settings.
`env.example` comments each one and groups them as below.

Required, the lines that are not commented out:

- `RS_DB_PASSWORD`, `RS_DB_PASSWORD_INGEST`, `RS_DB_PASSWORD_BOT` and `RS_DB_PASSWORD_SERVE`: four different database passwords, each from `openssl rand -hex 24`.
- `SCHWAB_API_KEY` and `SCHWAB_API_SECRET`: from your Schwab developer app.
- `RS_EDGAR_USER_AGENT`: the identity EDGAR requires, for example `RocketStocks you@example.com`.
- `RS_BOT_DISCORD_TOKEN`: from your Discord application.
- `RS_SERVE_API_KEY`: the key callers of the read API send, from `openssl rand -hex 32`.

Optional, commented out until you set them:

- `RS_OPS_WEBHOOK_URL`: a webhook on a private ops channel.
  Set it: ingest, the bot and serve all read it, and unset, Ops pings are only logged at ERROR.
- `RS_BOT_ADMIN_USER_ID`: your own Discord user id.
  Set it: without it, token-age and `/feedback` DMs go to the Discord application's owner, who may not be the guild owner, and only the guild owner may run `/setup schwab`.
  `/setup` is hidden from everyone but server administrators, so the operator also needs the Administrator permission (see "Discord permissions and role pings").
- `SCHWAB_CALLBACK_URL`: only if your Schwab app registers another callback URL than `https://127.0.0.1:8182`.
- `RS_SERVE_BIND`: the address the read API is published on (see "The read API (serve)").

Debugging and incidents, left unset in normal use: `RS_INGEST_SCHWAB_CALLS_PER_MINUTE`, `RS_LOG_LEVEL` and `RS_LOG_FORMAT`.

Development only, never set in the stack: `RS_DB_URL`, `RS_INGEST_METRICS_PORT`, `RS_BOT_METRICS_PORT`, `RS_SERVE_METRICS_PORT`, `RS_SERVE_HOST` and `RS_SERVE_PORT`.

These are not variables: they are chosen in Discord, stored in the database and changed without a restart.

| Setting | Command |
| --- | --- |
| The Alert channel and the paper trading channel | `/setup channels` |
| What each Trigger posts | `/setup posting` |
| Which role each Trigger pings | `/setup roles` |
| The Schwab sign-in | `/setup schwab` |

`/setup show` lists them all, with the Ops webhook and the admin user, and marks what is missing.

## Make a release

A release is made by pushing a version tag from a development checkout.
A merge to `main` publishes nothing by itself.

- A full release, `vMAJOR.MINOR.PATCH`, only from a commit on `main`:
  ```
  git fetch origin
  git tag v2.1.0 origin/main
  git push origin v2.1.0
  ```
- A pre-release, `vMAJOR.MINOR.PATCH-rc.N`, from any branch, to try unmerged work on the VM:
  ```
  git tag v2.1.0-rc.1 <branch or commit>
  git push origin v2.1.0-rc.1
  ```

The Release workflow (the Actions tab, or `gh run watch`) runs every CI gate on the tagged commit, then publishes the image `ghcr.io/jwolf34/rocketstocks:<version>` and the release page with `docker-compose.yml` and `env.example`.
It takes about 10 minutes.
If a gate fails nothing is published.
A published version is never replaced: release the next number.
Only a full release moves `latest`.
The release's notes say whether the database schema changed: since the full release before it for a full release, and since any release before it for a pre-release.

## First deploy

1. On the repo's Releases page, pick a release and download its `docker-compose.yml` and `env.example`.
2. Make a copy of `env.example` named `.env` on your own machine, fill it in and keep it somewhere safe (see "Variables to set in production").
   Fill in every line that is not commented out, then uncomment and set `RS_OPS_WEBHOOK_URL` and `RS_BOT_ADMIN_USER_ID`: `/setup show` marks each as missing until it is set.
   Uncomment `RS_SERVE_BIND` too if other machines are to call the read API.
3. Create the Discord application and bot, invite it to your server with the permissions in "Discord permissions and role pings", and copy the token into `RS_BOT_DISCORD_TOKEN`.
   The bot uses default intents only.
4. In Portainer, open the VM's environment, then Stacks, "Add stack".
   - Name: `rocketstocks-v2`, exactly.
     The name is part of the database volume's name, so a stack under any other name starts with an empty database.
   - Build method "Web editor": paste the whole `docker-compose.yml`.
   - Under "Environment variables", "Load variables from .env file" (or "Advanced mode" and paste the lines).
   - "Deploy the stack".
     The image is public, so no registry sign-in is needed.
     Portainer deploys in the background: a failure shows on the stack's page under "Deployment error" (see "When a deployment fails").
5. Check the migrate step and the services (define the shell functions of "Conventions" first):
   ```
   docker ps -a --filter label=com.docker.compose.project=rocketstocks-v2 --format '{{.Names}}  {{.Image}}  {{.Status}}'
   docker logs rocketstocks-v2-migrate-1
   rs_run migrate "$(rs_image)" python -m rs_migrate current
   rs_run migrate "$(rs_image)" python -m rs_migrate check
   ```
   `migrate` must show `Exited (0)`, `current` must print the head revision and `check` must report no drift.
   `ingest`, `bot` and `serve` must be `healthy` within a minute or two, on the image of the version you picked.
   Ingest starts with no Schwab token, so it pauses Schwab jobs and sends one Ops ping; the Popularity poll keeps running.
   The bot starts with no Alert channel and sends one Ops ping, `No usable Alert channel: ...`.
   The steps below put both right.
6. Confirm the poll is writing:
   ```
   docker logs rocketstocks-v2-ingest-1 2>&1 | grep "popularity poll"
   psql -c "SELECT polled_at, count(*) FROM popularity_snapshot WHERE origin = 'live' GROUP BY 1 ORDER BY 1 DESC LIMIT 3"
   ```
7. In Discord, as the guild owner or the user in `RS_BOT_ADMIN_USER_ID`, run `/setup schwab` (see "Schwab sign-in with `/setup schwab`").
8. As an administrator, choose the channels with `/setup channels add`: once with purpose "Alerts" and once with purpose "Paper trading" (see "The Alert channel" and "The paper trading channel").
   No Alert posts until its channel is chosen.
9. Choose what each Trigger posts with `/setup posting`: Popularity surge On, which is also what it is with nothing chosen, and Volume surge Off.
   Volume surge is turned on later, by the launch steps in "Volume surge".
10. Set up the role pings: create a mentionable role per Trigger and map it with `/setup roles add` (see "Discord permissions and role pings").
11. Run `/setup show`.
    Nothing in its answer may carry a warning mark; a line that does ends with the command or variable that fixes it.
    A variable is fixed by adding it to the stack's variables and clicking "Update the stack".
12. Set up your backups before the data is worth keeping (see "What to back up and how to restore").

### When a deployment fails

The stack's page shows "Deployment error" with the reason.
A reason saying `set <NAME> in .env` means the stack variable `<NAME>` is missing or empty.
Correct the cause before you click "Update the stack" again: after a failed update the running containers stay, but an update that fails a second time can remove all of them, the database's among them.
The database volume stays, and the next update that succeeds makes the containers again.

"Stop this stack" in Portainer removes the containers and keeps the database volume; starting the stack makes them again.
To start over from nothing, delete the stack and then run `docker volume rm rocketstocks-v2_timescale_data`, which deletes the database.
Do this only while the data is disposable, or after you have a backup you trust.

## Move the present stack to Portainer

For a VM whose stack was started with `docker compose` from a checkout of the repo.
Portainer cannot take over a stack it did not create, so the old stack is taken down, keeping its volume, and a Portainer stack with the same name picks the volume up.
Do it outside the hours named in "Upgrade to a new version".
Run the commands from the checkout (on the deploy VM, `~/RocketStocks/v2/RocketStocks`).

1. Pick a release made from the code the old stack runs, or newer.
   A release older than the database's schema fails in `migrate` with `Can't locate revision`, having changed nothing.
   If the checkout's `.env` names an Alert channel and the release reads it from `/setup` instead, read "Upgrading to settings in `/setup`" now and follow it along the way.
2. Copy `.env` out of the checkout, to the VM's home directory and to your own machine:
   ```
   cp .env ~/rocketstocks.env
   ```
3. Stop the services that write, then back up and count the rows ("How to back up" and "Verify a restore"; define the shell functions first):
   ```
   docker stop rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1
   ```
   Keep `rocketstocks.dump` and `counts-backup.txt` outside the checkout, and the dump off the VM too.
4. Take the old stack down, without `-v`:
   ```
   docker compose -p rocketstocks-v2 down
   docker volume ls --filter name=rocketstocks-v2_timescale_data
   ```
   The volume must still be listed.
   Never add `-v` here: it deletes the database.
5. Create the stack as in "First deploy", step 4, loading your copy of `.env`.
   `RS_DB_PASSWORD` must be the one the old stack used: the database keeps the password it was created with.
6. Check that the data came along.
   Run the checks of "First deploy", step 5, then count again as in "Verify a restore":
   ```
   diff counts-backup.txt counts-restored.txt
   psql -c "SELECT min(polled_at), max(polled_at), count(*) FROM popularity_snapshot"
   ```
   Ingest and the bot are already writing, so a count may be higher than before, never lower.
   The oldest poll must be the old one; an empty database (a stack under another name) has only today's.
   The Schwab token is in the database, so no new sign-in is needed.
7. When you are satisfied, the checkout and the locally built image (`docker image rm rocketstocks-v2`) can go.
   To go back instead, delete the Portainer stack and run `docker compose up -d` in the checkout.
   If the release migrated the database past the checkout's code, `migrate` fails with `Can't locate revision`: restore the dump of step 3 first ("Restore from a dump").

## Upgrade to a new version

Do not upgrade from 18:05 ET until the evening's daily bars finish (a `daily_bars through` line in ingest's log), or from 07:00 to 09:30 ET: a restart then can lose the night's chains.
Read the new release's notes, and those of every release you skip, for a schema change.
If the stack's variables still name an Alert channel, read "Upgrading to settings in `/setup`" below before step 1.

1. Fetch the new image first, so that a slow pull comes before the backup and the stop is short: `docker pull ghcr.io/jwolf34/rocketstocks:<version>`.
   Then back up while the services still run, even without a schema change: migrations change stored rows.
   Count the rows just before and just after the dump (define the shell functions of "Conventions" first):
   ```
   counts > counts-before.txt
   docker exec rocketstocks-v2-timescaledb-1 pg_dump -U postgres -d rocketstocks -Fc > rocketstocks.dump
   counts > counts-after.txt
   ```
   Check the dump as in "How to back up", and keep it with both count files.
2. Stop ingest, the bot and serve, so that none uses a schema it does not know:
   ```
   docker stop rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1
   docker ps -a --filter name=rocketstocks-v2- --format '{{.Names}}  {{.Status}}'
   ```
   All three must show `Exited`; `timescaledb` stays `Up`.
3. In Portainer: Stacks, `rocketstocks-v2`, Editor.
   Replace the whole file with the new release's `docker-compose.yml`, add any variable its `env.example` newly requires, and click "Update the stack".
   Portainer asks "Are you sure?": leave "Re-pull image and redeploy" off (a version's image never changes) and click "Update".
   Portainer replaces the containers, runs `migrate`, and starts ingest, the bot and serve once it has succeeded.
4. Check as in "First deploy", step 5: `migrate` `Exited (0)`, the three services `healthy` on the new version's image, and `check` with no drift.

If `migrate` fails, ingest, the bot and serve are made but not started, so nothing runs on the new schema; `timescaledb` stays up, and `migrate`'s log names the problem (`docker logs rocketstocks-v2-migrate-1`).
Fix it and update the stack again, or roll back (see also "When a deployment fails").
A poll boundary missed while ingest was stopped is caught up once it starts, if it is the one boundary before the current one; older ones are lost.

The migrate gate also drops the `rs_mcp` and `rs_research` database roles that an earlier release created, wherever they exist.

### Upgrading to settings in `/setup`

This applies when the stack's variables name an Alert channel: the running release reads that channel, and whether Volume surge posts, from variables.
The new release reads both from the database, where nothing is chosen yet, and imports no old value.

Before you stop the services:

- Note the Alert channel the stack's variables name, and give the bot there the permissions in "The Alert channel"; `add` refuses a channel where one is missing.
- Note whether Volume surge posts, and whether it posts price moves only: the running release's `env.example` explains its two posting variables.
- Keep a copy of the stack's variables while you may still roll back: an earlier release reads the old ones.

Edit the variables as you deploy the new release, in step 3 before you click "Update the stack" (on the move to Portainer, in its step 5 before "Deploy the stack"), so that one deployment does it all.
Set `RS_OPS_WEBHOOK_URL` and `RS_BOT_ADMIN_USER_ID` if they are not set.
The old variables left in the stack do nothing; delete these, where present:

- `RS_BOT_ALERT_CHANNEL_ID`
- `RS_BOT_SWEEP_SECONDS`
- `RS_BOT_POST_MAX_ATTEMPTS`
- `RS_INGEST_VOLUME_SURGE_POSTING`
- `RS_INGEST_VOLUME_SURGE_VOLUME_ONLY_POSTING`
- `RS_INGEST_VOLUME_SURGE_MIN_PRICE`
- `RS_INGEST_VOLUME_SURGE_MIN_DOLLAR_VOLUME`
- `RS_INGEST_VOLUME_SURGE_START_MINUTES`
- `RS_INGEST_TOKEN_POLL_SECONDS`
- `RS_INGEST_AUTH_POLL_SECONDS`
- `RS_INGEST_SHUTDOWN_GRACE_SECONDS`
- `RS_INGEST_DAILY_BARS_STOP_AT`
- `RS_INGEST_HEALTH_MAX_AGE_SECONDS`
- `RS_OPS_DEDUP_WINDOW_SECONDS`
- `RS_OPS_TIMEOUT_SECONDS`
- `RS_DB_PASSWORD_MCP`
- `RS_DB_PASSWORD_RESEARCH`

Delete any other variable that the release's `env.example` does not list, too.

Once the new services are up and checked, and **within an hour of upgrading**, as an administrator:

1. Run `/setup channels add`, purpose "Alerts", and choose that channel.
   No Alert posts until you do: they wait, and one whose hit is over an hour old is recorded as stale and never posts.
2. If Volume surge should post, run `/setup posting`, choose Volume surge and On, or Price moves only.
   It is off until you do, and a hit while it is off is stored `withheld` and never posts.
3. Run `/setup show` and fix every line with a warning mark, as in "First deploy", step 11.

## Roll back

Rolling back is deploying the earlier version, outside the same hours.
If the two releases' compose files pin different `timescale/timescaledb` images, keep the newer `image:` line of `timescaledb` in the file you paste: an older image may not load a database whose extension was updated.
If you deleted old variables when upgrading (see "Upgrading to settings in `/setup`") and the earlier release reads them, put them back from your copy before you click "Update the stack".

**The schema did not change** between the two versions (the newer release's notes say so, and so does every release in between):

1. Stop ingest, the bot and serve, as in "Upgrade to a new version", step 2.
2. In the stack's editor, replace the file with the earlier release's `docker-compose.yml` and click "Update the stack".
3. Check as in "First deploy", step 5.

**The schema changed**, or you are not sure: the earlier version cannot run on the newer database (its `migrate` fails with `Can't locate revision`), so the backup taken before the upgrade goes back first.
Everything recorded since that backup is lost, so roll back soon or not at all.

1. Restore that backup: "Restore from a dump", steps 1 to 3, then "Verify a restore".
   Do not run `migrate` or start the services: they are still the newer version.
2. In the stack's editor, replace the file with the earlier release's `docker-compose.yml` and click "Update the stack".
3. Check as in "First deploy", step 5.

## Timescale image bump

The release's compose file pins one `timescale/timescaledb` image tag.
A volume created by an older image keeps the old extension version until you update it.
After upgrading to a release that moves the tag:
```
docker stop rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1
psql -X -c "ALTER EXTENSION timescaledb UPDATE"
psql -c "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
docker start -a rocketstocks-v2-migrate-1
docker start rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1
```
Running `migrate` again covers a migration that needed the newer extension and failed during the upgrade.
`ALTER EXTENSION ... UPDATE` must be the first statement in a fresh session, which `psql -X -c` is.
`extversion` must equal the version in the image tag.

## Discord permissions and role pings

The bot needs these permissions, granted by its role in the server (and not denied in the Alert channel):

- View Channels, Send Messages, Embed Links and Read Message History, to post Alerts and to check the channel before a resend.
- Attach Files, for an Alert's or a reply's graph, and for a Report's graph in an Alert's thread, in a `/report` answer and when one is shared.
  Without it an Alert, reply or Report goes out without its graph, saying the graph is unavailable.
  An Alert, reply or thread Report also sends the operator one Ops ping per bot run; `/report` and Share only log it.
- Create Public Threads and Send Messages in Threads, for the thread under each Alert, its Report and its replies.
- Manage Roles, so `/pings` can give and take the Alert roles on a member's behalf.
  The member needs no permission of their own.

Discord lets a bot manage only roles below its own highest role.
Move the bot's role above every role it manages (Server Settings, Roles, drag the bot's role up).
It cannot manage the `@everyone` role, a role an integration owns, or any role at or above its own.

The Share button under a `/report` answer posts an ordinary message in the channel or thread where the command was run.
There the bot needs View Channels, Send Messages (Send Messages in Threads in a thread) and Embed Links; without them the member is told it could not be shared.
It needs Attach Files there too for the graph; without it the Report is shared without one, saying the graph is unavailable.

Alerts ping by Trigger, so people opt in to what pings them:

1. Create a server role for each Trigger you want pinged, for example `popularity-surge` and `volume-surge`, and turn on "Allow anyone to @mention this role" for it.
   A role that is not mentionable is still shown in the Alert, but Discord does not notify its members.
   The alternative, giving the bot the Mention Everyone permission, lets it notify any role and is not needed.
2. As an administrator, run `/setup roles add`, choose the Trigger and the role.
   The bot refuses a role it cannot manage and says why, so the order problem shows up here and not at the first Alert.
   `/setup roles show` lists each Trigger's role and flags one that was deleted or that the bot can no longer manage, and `/setup roles remove` unmaps a Trigger (members keep the role).
3. Members run `/pings` and choose the Alerts they want; the bot adds and removes the role.
   The menu is private to the member.
   If the bot could not change a role, the menu says which one.

### `/setup`

`/setup` is hidden from members who are not administrators (Administrator is the default member permission).
A server administrator can widen or narrow that under Server Settings, Integrations.
`/setup schwab` also checks that the caller is the guild owner or `RS_BOT_ADMIN_USER_ID`.

`/setup show` answers, to you alone, with each channel, each Trigger's posting and role, when the Schwab sign-in expires, whether the Ops webhook is set and who the admin user is.
A line with a warning mark is missing or broken and ends with the command or variable that fixes it; a Trigger that is off or pings no role is a choice and is not marked.
No secret is shown.
Every change of a channel, a posting choice or a role is logged by the `bot` with the member's Discord id and the old and new value.

### The Alert channel

Alerts post to one channel, best a private one, chosen by an administrator with `/setup channels add`, purpose "Alerts".
`/setup channels show` shows it and `/setup channels remove` clears it; a change needs no restart (see "Move the Alert channel").
There the bot needs View Channel, Send Messages, Embed Links, Read Message History, Create Public Threads and Send Messages in Threads; `add` refuses a channel where one is missing and names it.
Without Attach Files it sets the channel and warns that charts will be left out.

While there is no channel the bot can post in (none chosen, the channel deleted, or one of those permissions taken away), Alerts wait without using up attempts, and Ops gets one ping, `No usable Alert channel: ...`.
The bot looks again every minute and pings once more when there is a usable channel; the waiting Alerts then post, except those whose hit is over an hour old, which are recorded as stale.
The bot starts and `/report`, `/trade` and `/setup` work without one.
A Discord outage is not a missing channel: sends are retried as usual.

The choice is stored in the `channel_setting` table of the database, so the backup carries it.

### The paper trading channel

Each filled paper trade posts one line for everyone, such as `Sam bought 10 NVDA at $182.40 (10:42 AM ET)`, and pings nobody.
As an administrator, choose its channel with `/setup channels add`, purpose "Paper trading".
`/setup channels show` shows it and `/setup channels remove` clears it; a change needs no restart.
There the bot needs View Channel, Send Messages and Read Message History, the last to check the channel before a resend; `add` refuses a channel where one is missing and names it.

A trade placed while the market is closed waits, and ingest fills it from the next open, which needs ingest running and Schwab signed in; one with no price by that session's close is cancelled.
The player gets a direct message when a waiting trade fills or is cancelled, and when a split corrects what they hold (`paper_notice`); if they block those, `/trade positions` still shows it.
The nightly Universe job closes a held stock that five stored Universe snapshots in a row do not list, at its last stored price (`paper_close`), cancels the trades waiting on it, and tells its players the same way; it posts nothing in the channel.

Without a channel, trading works and nothing is posted.
A fill made before the channel was chosen, or one over an hour old, is never posted (`paper_fill.delivery` of `stale`).
The choice is stored in the `channel_setting` table of the database, so the backup carries it.

### Splits and holds

A **hold** is paper trading's answer to a stock that may have split: nobody can trade it, holdings of it keep their value at the close of the session before and say why (shares bought the day the hold was raised, less those sold that day, keep it at the player's fill price instead, and so does SPY for an account opened since), and trades waiting on it neither fill nor run out.
Ingest raises one when a quote for a fill, or an intraday reading of a held stock or SPY, shows either sign against that stored close: Schwab's previous close differs from it by about a split ratio (a whole number or 3-for-2, either way), or the price is about a whole-number ratio away.
A stock that really doubled or halved is held too.
A 3-for-2 whose previous close Schwab did not correct raises no hold; that evening's bars pass still corrects it, sales made that day included.
Ingest logs `<stock> is on hold, it may have split (<signs>)`, and `paper_hold` keeps the row, with what was quoted, after it is released.

The same evening's bars pass settles it (see "Daily bars").
For a split it logs `<stock> split N-for-M from <day>`, stores it in `paper_split`, which every account is worked out from, and tells the players.
Otherwise it releases the hold unchanged, once Schwab's history reaches the day that raised it.
Both log `<stock> is no longer on hold`.

A hold that two evenings have not settled sends one Ops ping, `Paper trading: <stock> has been on hold since <day> ...`.
It comes within half an hour of the time the second evening's bars pass has to stop (3 a.m. Central), with the Popularity poll, whether or not the pass ran and whether or not Schwab is signed in.
No pass has got that stock's history up to that day: find out why with `docker logs rocketstocks-v2-ingest-1 2>&1 | grep <stock>` (a halted stock has no new bar; Schwab may be failing or refusing the symbol).
It is released by the first evening that gets the history.
If it cannot wait, and you have checked that the stock did not split, release it by hand; a trade that was waiting on it is then cancelled for want of a price:
```
psql -c "UPDATE paper_hold SET released_at = now() WHERE symbol = 'XYZ' AND released_at IS NULL"
```

#### Whether Schwab corrects the previous close on a split morning

Nobody has measured it (issue #262), so a hold is raised on either sign.
The first real split of any Universe stock after launch answers it from what is stored, held or not.
The bars log names the stock and the two closes of one session, whose quotient is the ratio:
```
docker logs rocketstocks-v2-ingest-1 2>&1 | grep "stored bars no longer match Schwab"
```
Then read that stock's readings around the split day `D`:
```
psql -c "SELECT polled_at AT TIME ZONE 'America/New_York' AS mark, price, previous_close FROM intraday_reading WHERE symbol = 'XYZ' AND origin = 'live' AND (polled_at AT TIME ZONE 'America/New_York')::date BETWEEN date 'D' - 4 AND date 'D' ORDER BY 1"
```
Live readings only: a backfilled reading's `previous_close` is our own daily close, not Schwab's.
Compare `previous_close` on `D` with `price` at the last mark of the session before, which is as traded.
About the same means Schwab did not correct it that morning; about that price divided by the ratio (half of it for 2-for-1) means it did.
`daily_bar` cannot answer this: by then its closes are the corrected ones.
For a held stock, `paper_hold.signs` also says which sign raised the hold.
Record the answer on #262 and in `docs/reference/schwab-facts.md`; if Schwab corrects it, the price-ratio sign can be dropped.

### Alert role pings

An Alert mentions only the role mapped to its Trigger, and Discord is told to ping nothing else.
A reply in an Alert's thread never pings.
If the role mapped to an Alert's Trigger was deleted, the Alert posts without the mention and the operator gets one Ops ping per missing role, `Alert #<id> ... posted without its role ping`; run `/setup roles add` again with a new role.
The mapping is stored in the `trigger_role` table of the database, so the backup carries it.

## Schwab sign-in with `/setup schwab`

The bot never holds the token.
It passes text through the `schwab_auth_request` table and ingest does the OAuth exchange.

1. In the Discord server, as the guild owner or the user in `RS_BOT_ADMIN_USER_ID`, run `/setup schwab`.
2. Open the sign-in URL the bot shows (only you can see it), sign in to Schwab and approve.
3. The browser lands on the registered callback URL (`https://127.0.0.1:8182` by default) and shows a connection error.
   That is expected.
   Copy the full URL from the address bar, which contains `code=`.
4. Paste it into the modal the bot offers.
   The code is single-use and the URL is never logged or echoed.
5. The bot reports the outcome.
   Ingest then logs `Schwab token renewed - resuming Schwab jobs` and sends one Ops ping.
   Confirm with `psql -c "SELECT issued_at FROM schwab_token_issue"`.

If the request fails:

- A `/setup schwab` request open across an ingest restart fails with "Ingest restarted before the sign-in finished. Run /setup schwab again."
  Just run the command again.
- A mistyped paste is rejected before it uses up the sign-in.
  A rejected exchange needs a fresh `/setup schwab`.
- A request left open longer than 10 minutes expires; run the command again.

The fallback, when Discord or the bot is down, is a sign-in from the VM.
It prints the sign-in URL and takes the pasted callback URL at the prompt, in the ingest container, which carries the Schwab credentials and the ingest DSN:
```
docker exec -it rocketstocks-v2-ingest-1 python -m rs_ingest.tools.login --manual
```
In Portainer instead: Containers, `rocketstocks-v2-ingest-1`, Console, "Connect", then `python -m rs_ingest.tools.login --manual`.
If ingest is not running, use `rs_run ingest -it "$(rs_image)" python -m rs_ingest.tools.login --manual`.
On a development machine with a browser, `.venv/bin/python -m rs_ingest.tools.login` opens the sign-in itself; it needs `SCHWAB_API_KEY`, `SCHWAB_API_SECRET`, `RS_EDGAR_USER_AGENT` and a superuser or ingest `RS_DB_URL` in the environment.
Ingest notices the new token on its next token poll, within 60 seconds: it resumes Schwab jobs when the stored token's database timestamp is newer than when they were paused.

The Schwab refresh token lives seven days.
The bot DMs you at 24 hours and 6 hours before it expires; re-run `/setup schwab` then.

## The read API (serve)

`serve` is a read-only HTTP API over the collected data, on port 8400, for the home network or VPN only.
It connects as the database role `rs_serve`, which can read the collected tables and nothing else: no Alerts, Outcomes, Track records or Schwab tables.
It has no TLS and no rate limits, so it must never be reachable from the internet.

### Set the key and the bind address

1. Set these stack variables, each value generated on the VM:
   ```
   RS_DB_PASSWORD_SERVE=<openssl rand -hex 24>
   RS_SERVE_API_KEY=<openssl rand -hex 32>
   RS_SERVE_BIND=<this VM's LAN or Tailscale address>
   ```
   Without `RS_SERVE_BIND` the API listens on `127.0.0.1` and only the VM itself can call it.
   Use an interface address, never `0.0.0.0`: ports Docker publishes bypass the host firewall (`ufw`), so the bind address is what keeps others out.
2. Click "Update the stack" (the file stays as it is), outside the hours named in "Upgrade to a new version", then:
   ```
   docker ps --filter name=rocketstocks-v2-serve-1 --format '{{.Status}}'
   ```
   `serve` must be `healthy`.
   It restarts over and over if the key is missing, shorter than 16 characters, or not printable ASCII without spaces.
   `docker logs rocketstocks-v2-serve-1` shows `invalid configuration` with the rule the key must meet, the same line for each case, so it does not say which one it is.
3. From another machine on the network, with `KEY` holding the key:
   ```
   curl -s -H "Authorization: Bearer $KEY" "http://<bind address>:8400/v1/bars/SPY"
   ```
   It returns the latest stored SPY bar as `data` plus `meta`.

Every route needs the key, the OpenAPI schema (`/openapi.json`) and the docs page (`/docs`) included; only `/health` is open.
A browser opening `/docs` sends no key and gets a 401, so fetch the schema with `curl` as above.

`/v1/intraday-readings/{symbol}?start=2026-07-06&end=2026-07-10` serves a stock's 15-minute readings for those sessions (see "Intraday readings"): price, volume so far, quote time and origin.
`volume` is what Schwab said; a backfilled reading also carries `volume_scale`, and `volume` times `volume_scale` is an estimate of the real count (see "Backfill the intraday readings").
Without the dates it serves the session of the stock's latest reading.
A mark without a reading is listed under `data.gaps` as `not_read` (polled, but the stock was not read) or `no_poll` (no poll recorded), never as zero.

`/v1/earnings/{ticker}` serves only stored calendar snapshots and computes no EDGAR estimate.
Earnings is paused (see "Earnings calendar"), so nothing stores new snapshots.
Without a `snapshot_date` it reads the latest `nightly` snapshot stored before the pause, with its As-of in `meta.as_of`, and returns 404 "no earnings snapshot" if there is none or it does not list the ticker.

### Rotate the key

1. Replace the stack variable `RS_SERVE_API_KEY` with a new `openssl rand -hex 32`.
2. "Update the stack" recreates `serve` with it.
3. Give the new key to every caller.
   The old one now gets a 401.

### Check it is unreachable from outside the network

1. On the VM, see what the port is bound to:
   ```
   docker port rocketstocks-v2-serve-1 8400
   ```
   It must print the address in `RS_SERVE_BIND`, not `0.0.0.0`.
2. Confirm your router forwards no port to 8400 on the VM.
3. From a device outside the network and off the VPN, such as a phone on mobile data, try both the VM's LAN or Tailscale address and your home's public address:
   ```
   curl -m 10 http://<address>:8400/health
   ```
   Both must fail to connect.

## Imported v1 Popularity

Popularity from v1 was imported once, from 2026-03-03 onward, and those rows carry `origin = 'v1_import'`.
The importer was v2 code, removed after the import; it lives in the repository history before the commit that removed it.

## Check a live Alert

Done when a real Popularity Alert posts and carries a Track record.

1. Leave the stack running with a valid token, Popularity history and bars loaded.
   Once the evening sweep's bars have caught up (its log line `daily_bars through ...` with nothing failed; SPY and the Triggered stocks come first, so the Track record does not wait for the rest of the Universe), measure the Track record once rather than waiting for the sweep to reach it:
   ```
   docker exec rocketstocks-v2-ingest-1 python -m rs_ingest.outcomes
   ```
   The job reads every stored Popularity snapshot, so it takes minutes.
   It rewrites the whole Track record each run, so a rerun is always safe.
2. Find the Alert:
   ```
   psql -c "SELECT id, symbol, rule_version, alert_price, quote_time, triggered_at, delivery, message_id, thread_id, post_attempts FROM alerts WHERE trigger = 'popularity_surge' ORDER BY id DESC LIMIT 5"
   ```
3. Confirm in Discord that the message reads well on a phone and was never edited:
   a header line naming the finding, which carries the role ping;
   a panel with the company name, the price with its change and the next earnings date, marked estimated when it is;
   a note with one bold conclusion and the facts Activity, Price response and Track record;
   four rows that start closed, Activity, Price response, Track record and Trigger criteria, each stating its finding and, opened, ending with a line on how to read it;
   and a small source line with the As-of times as timestamps in your own zone.
   The Track record row holds a small table per horizon (1, 5 and 20 days), with its case count and how many are live, and "too few cases" for a horizon under 30 Outcomes (the shares and the median multiple show "few" when fewer than 30 of them have a move size, and a "no size" row counts those without one).
   A fact that could not be gathered shows as `unavailable:` with its reason.
   It sends no Ops ping of its own: one stock without a fact (an ETF has no earnings date) is not a source failing, and a failing source has its own ping ("Ops pings to expect").
   The source line ends with `alert #<id>`, and the Trigger criteria row names the Trigger version.
   Volume does not appear: it moves to the Report.
4. Confirm which Track record it showed:
   ```
   psql -c "SELECT horizon, cases, live_cases, outcomes, unpriced, split_excluded, no_move_size, share_at_2x, ordinary_share, median_multiple, median_excess, computed_at FROM track_record WHERE trigger = 'popularity_surge' ORDER BY rule_version DESC, horizon"
   ```
   There is one row per horizon (1, 5 and 20 sessions).
   `live_cases` counts the cases the live poll stored; the rest are replayed from imported and stored history, which the rule was written having seen.
   The bot says "too few cases" for a horizon with fewer than 30 `outcomes`.
   It shows "few" for the shares and the median multiple when `outcomes - no_move_size` is under 30, and counts `no_move_size` in the "no size" row.
5. To check one Outcome by hand, list a stock's cases and compare with its daily bars:
   ```
   psql -c "SELECT day, horizon, case_at, entry_session, exit_session, stock_return, benchmark_return, excess_return, move_multiple, live FROM outcome WHERE symbol = 'GME' ORDER BY day, horizon"
   ```
   The entry is the open of `entry_session` and the exit the close of `exit_session` in `daily_bar`; SPY is measured over the same sessions.
   A large `unpriced` count means bars are missing (let the evening sweep run its bars and then the Track record again); a `split_excluded` count means stored bars are not marked split-adjusted and those cases were left out rather than measured.

If no surge fires for days, stage a clearly marked test Alert through the real write path to prove the posting path (it is not a real Alert; its symbol is `TEST-` and the time, because the database allows one Alert per stock per Eastern day):
```
rs_run migrate "$(rs_image)" python -m rs_bot.tools.stage_alert
```

## Rehearsals

Each rehearsal is a pass or fail on the observed outcome, never on elapsed time.
Do them in this order, with a healthy stack and a fresh token.

### Token expiry

Goal: Schwab jobs pause with a pass in flight, one Ops ping goes out, the Popularity poll continues, and after a re-login the pass resumes without a lost or duplicated record.

Do it while a Schwab pass is running, so the token dies in the middle of it.
The morning pass (07:00 to 09:30 ET) has the roomier window and is the better choice.
The evening chains (18:05 to 19:00 ET) work too, but the sign-in must be back before 19:00 ET: past it the chains' deadline has passed and every underlying left becomes a Tombstone.
Either needs a stored Universe (see "The nightly sweep").

1. Note the baseline, and run the last query twice a minute apart to see the pass is in flight (`recorded` rises by about a hundred a minute):
   ```
   curl -s 127.0.0.1:9090/metrics | grep -E "schwab_token_dead|cron_job_runs"
   psql -c "SELECT max(polled_at) FROM popularity_snapshot"
   psql -c "SELECT chain_pass, session_date, count(*) AS recorded, count(*) FILTER (WHERE status = 'failed') AS tombstones FROM chain_fetch GROUP BY 1, 2 ORDER BY 2 DESC, 1 LIMIT 2"
   ```
   Write down `recorded` and `tombstones` of the pass that is running.
2. Kill the refresh token.
   Waiting seven days works; this forces it.
   schwab-py stores `{"creation_timestamp": ..., "token": {...}}`; check the shape first with `psql -c "SELECT jsonb_object_keys(token_data) FROM schwab_tokens"`.
   ```
   psql -c "UPDATE schwab_tokens SET token_data = jsonb_set(jsonb_set(token_data, '{token,refresh_token}', '\"expired\"'), '{token,expires_at}', '0')"
   docker restart rocketstocks-v2-ingest-1
   ```
   The restart makes ingest reload the broken token and stops the pass in flight; the zero `expires_at` forces a refresh on the first Schwab call.
   Ingest runs its Schwab passes at startup, and the one that owes work (the evening sweep in the evening, the morning pass in the morning) makes that call within a minute, resuming the pass.
3. Expect, in `docker logs rocketstocks-v2-ingest-1`: `Schwab token dead - pausing Schwab jobs`.
   Expect in the ops channel: exactly one Ops ping, "Schwab token is dead ...".
   Expect `schwab_token_dead 1` and `cron_job_runs{job_name="evening_sweep",outcome="auth_error"}` (or `morning_open_interest`) on the metrics port, and `deferred_token_dead` outcomes for the Schwab jobs when one of their slots comes due.
   Run the chain query of step 1 twice, a minute apart: `recorded` no longer rises, the two readings are equal, and `tombstones` is the baseline's.
   Write that reading down.
   The underlying whose call met the dead token has no record, not a Tombstone.
   In the evening no `daily_bars:` log line follows the restart, because the bars start only when the chains finish.
4. Confirm polling continues: a new `popularity_snapshot` boundary appears within 30 minutes.
5. Recover: run `/setup schwab` (see "Schwab sign-in").
   Expect the log line `Schwab token renewed - resuming Schwab jobs`, one "renewed" Ops ping and `schwab_token_dead 0`.
6. Confirm the killed run goes again once, right after the renewal: `outcome="success"` rises for the same job, and its log line `chains of <date>: N optionable underlyings from the Universe of ..., M already recorded` has `M` equal to the reading of step 3.
   The pass ends with `recorded` equal to the Universe's optionable count and `tombstones` unchanged, provided the sign-in came before the pass's deadline.
   A slot that comes due while the token is dead is deferred, not lost; the killed run and any deferred slots together run once.

### Ingest kill mid-poll

Goal: no lost or duplicated rows or Alerts after a restart, and a Schwab pass in flight picks up where it stopped.

Do it while a chain pass is running (the evening chains from 18:10 to 18:50 ET, or the morning pass from 07:10 to 09:00 ET), so one kill covers the poll and the pass.

1. Capture counts and the newest boundary, and the chain pass's progress:
   ```
   psql -c "SELECT (SELECT count(*) FROM popularity_snapshot) AS snapshots, (SELECT count(*) FROM candidate) AS candidates, (SELECT count(*) FROM alerts) AS alerts"
   psql -c "SELECT chain_pass, session_date, count(*) AS recorded, count(*) FILTER (WHERE status = 'failed') AS tombstones FROM chain_fetch GROUP BY 1, 2 ORDER BY 2 DESC, 1 LIMIT 2"
   ```
2. Kill ingest hard while a poll is running and the pass is mid-way.
   Polls fire on the :00 and :30 UTC boundaries.
   A slot that comes due while the same job is still running is not dropped: the job runs once more as soon as that run finishes (`cron_job_runs{outcome="deferred_overlap"}` counts these).
   So a restart a few seconds before a boundary still stores that boundary, shortly after the startup poll ends.
   Slots that passed while ingest was down stay dropped.
   A poll takes a few seconds, so kill within about two seconds of the boundary.
   Kill the container's main process from the host, which Docker treats as a crash:
   ```
   sudo kill -9 "$(sudo docker inspect -f '{{.State.Pid}}' rocketstocks-v2-ingest-1)"
   ```
   Do not use `docker kill` here: Docker treats it as a manual stop, and the restart policy never brings the container back.
3. Confirm the restart policy brought ingest back (`docker ps` shows it up again, with a fresh start time).
   Ingest runs the poll and every Schwab pass at startup, so it finishes the interrupted boundary and resumes the pass: its log line `chains of <date>: ... M already recorded` has `M` equal to the `recorded` you read just before the kill or higher (the underlying in flight at the kill had no record and is fetched again).
4. Repeat the count query.
   Expect: snapshot rows for the interrupted boundary are present exactly once (the key is `polled_at, ticker` with `ON CONFLICT DO NOTHING`), every hit has exactly one `candidate` (its key is the Trigger, rule version, stock and hit time), and a rerun of the same boundary added no Alert.
   A candidate and the Alert it produced commit in one transaction, so a kill leaves both or neither.
   ```
   psql -c "SELECT polled_at, count(*), count(DISTINCT ticker) FROM popularity_snapshot GROUP BY 1 ORDER BY 1 DESC LIMIT 3"
   psql -c "SELECT (SELECT count(*) FROM candidate WHERE verdict = 'posted' AND alert_id IS NULL) AS posted_without_alert, (SELECT count(*) FROM (SELECT symbol, day FROM alerts WHERE reply_to IS NULL GROUP BY 1, 2 HAVING count(*) > 1) d) AS stocks_alerted_twice_a_day"
   ```
   Both counts must be 0 and each boundary's `count` must equal its `count(DISTINCT ticker)`.
   The chain query of step 1 must show `recorded` never falling and `tombstones` unchanged, and the pass finishing at the Universe's optionable count; a chain is stored with its fetch record in one transaction, so a kill leaves both or neither.
5. A graceful stop is a separate, simpler check: `docker stop rocketstocks-v2-ingest-1` must exit within `stop_grace_period` (45s) with a clean shutdown log.

### Bot restart after an unrecorded send

Goal: a send the bot made but did not record is found in history after a restart, and nothing is posted twice.

1. Post a marked test Alert and let the bot deliver it:
   ```
   rs_run migrate "$(rs_image)" python -m rs_bot.tools.stage_alert
   psql -c "SELECT id, delivery, message_id FROM alerts ORDER BY id DESC LIMIT 1"
   ```
   Expect `posted` with a message id, and one message in Discord.
   Note the row's `id` (not its `message_id`) for the next step.
2. Put the row back as a crash between the send and its record leaves it:
   ```
   docker stop rocketstocks-v2-bot-1
   psql -c "UPDATE alerts SET delivery = 'sending', posted_at = NULL, message_id = NULL WHERE id = <id>"
   docker start rocketstocks-v2-bot-1
   ```
   The `UPDATE` must print `UPDATE 1`; `UPDATE 0` means the id was wrong and nothing is being tested.
3. Expect the row back at `posted` with the same `message_id` as before and Discord still showing one message.
   The bot log has `was sent before the last stop and never recorded`, and `posts_reconciled_total` is 1 on the metrics port.
   `posted_at` is the time the message was created in Discord, not the restart time, because the Track record times a case from it.

Then do the same with a Report in flight, within an hour of staging the Alert above:

4. Note the Report the Alert got in its thread:
   ```
   psql -c "SELECT alert_id, delivery, message_id FROM report_delivery WHERE alert_id = <id>"
   ```
   Expect `posted` with a message id, and one Report in the thread.
5. Put the Report back as a crash between its send and its record leaves it:
   ```
   docker stop rocketstocks-v2-bot-1
   psql -c "UPDATE report_delivery SET delivery = 'sending', posted_at = NULL, message_id = NULL WHERE alert_id = <id>"
   docker start rocketstocks-v2-bot-1
   ```
6. Expect the row back at `posted` with the same `message_id` and the thread still showing one Report.
   The bot log has `the Report was sent and never recorded`.

## Operating procedures

### Move the Alert channel

No restart is needed.

1. Give the bot the permissions in "The Alert channel" in the new channel.
2. As an administrator, run `/setup channels add`, purpose "Alerts", and choose the new channel.
3. Run `/setup show`: the Alerts line names the new channel, with no warning mark.

The next Alert posts there.
Each Alert's thread stays where the Alert was posted, so its replies and Report still go there.
After a crash mid-send the bot looks for the Alert in the channel it was sent to.

### Turn a Trigger's posting off

No restart is needed.

1. As an administrator, run `/setup posting`, choose the Trigger and Off.
2. Run `/setup show`: the Trigger's posting reads Off.

It applies from the Trigger's next run, within a minute for Volume surge and half an hour for Popularity surge.
Alerts already posted stay, and one stored but not yet sent by the bot still posts, within an hour of its hit.
Later hits are stored `withheld`; collection and Track records carry on.
A Trigger then posting alone is back to its own bar and budget (see "Volume surge"); on the day itself, Alerts the other one posted earlier still count against that budget.
To turn it on again, run `/setup posting` and choose On.

### A failed-to-post Alert

The bot abandons an Alert or reply after 5 failed sends.
It sends an Ops ping for it unless Discord itself is already reported failing, because then the `Discord is failing` ping is the one cause and the queued Alerts add none of their own.
Such a row has `delivery` of `pending` or `sending` and `post_attempts >= 5`.

Find them:
```
psql -c "SELECT id, symbol, reply_to, delivery, triggered_at, post_attempts FROM alerts WHERE delivery IN ('pending', 'sending') AND post_attempts >= 5 ORDER BY id"
```

Fix the cause first (a Discord outage, an oversized field, or for a reply a permission in its Alert's thread), then re-queue by resetting the counter:
```
psql -c "UPDATE alerts SET post_attempts = 0 WHERE id = <id>"
```
To re-queue every abandoned row at once, drop the `id` filter and use the same `delivery IN ('pending', 'sending') AND post_attempts >= 5` condition.
The bot's next sweep, within 60 seconds, picks it up.
A row marked `sending` is looked up in the channel's (or its thread's) history first, so re-queuing never posts a second copy of a message that did get out.

An Alert or reply whose hit time is more than an hour old when the bot picks it up is recorded with `delivery` of `stale` and is not posted.
So a re-queue after the hour has passed records the row as stale instead of posting it, which is the intended result of the stale rule.
Never set `delivery`, `message_id` or `posted_at` by hand unless you posted the message yourself.

### An Alert that may or may not have posted

After a crash between a send and its record, the row stays `sending`, and the bot checks history before sending it again, in the channel the Alert was sent to whatever is chosen now.
If the history cannot be read, the bot posts nothing for that row and sends an Ops ping that names it (or the `Discord is failing` ping, when that is the cause).
The row is checked again every sweep, so the ping is not repeated; fix the cause (a missing Read Message History permission, a Discord outage) and the next sweep settles it.
Find rows waiting like this:
```
psql -c "SELECT id, symbol, reply_to, sending_at FROM alerts WHERE delivery = 'sending' ORDER BY id"
```

### A given-up Report

Every Alert posted gets one Report in its thread, tracked in `report_delivery` with one row per Alert.
The bot sends Reports only after every waiting Alert and reply, and waits for the thread to exist.
It gives a Report up when it is still unposted an hour after the Trigger hit (`delivery` of `stale`), or after 5 failed attempts (`delivery` stays `pending` or `sending`), and sends one Ops ping unless Discord is already reported failing.
The Alert itself is not affected.

Find them:
```
psql -c "SELECT r.alert_id, a.symbol, a.triggered_at, r.delivery, r.post_attempts FROM report_delivery r JOIN alerts a ON a.id = r.alert_id WHERE r.delivery = 'stale' OR (r.delivery IN ('pending', 'sending') AND r.post_attempts >= 5) ORDER BY r.alert_id"
```
Fix the cause first (the bot log names it), then re-queue within an hour of `triggered_at`:
```
psql -c "UPDATE report_delivery SET delivery = CASE WHEN sending_at IS NULL THEN 'pending' ELSE 'sending' END::alert_delivery, post_attempts = 0 WHERE alert_id = <id>"
```
A row that was ever sent goes back to `sending`, so the bot looks for it in the thread first and never posts it twice.
After the hour a re-queued Report is given up again; its ping is left out if the last one for it was under 15 minutes ago.

### What posts and why

Every hit of the Popularity Trigger is stored as a `candidate` with a verdict, a `raw_score` and a `strength`; only some become Alerts.
The raw score is how far the hit is from the stock's own Baseline: the median and spread of the stock's mentions and rank at every polled boundary of the 14 Eastern days before the hit's day began, so a stock is Unusual against its own normal and never against a cutoff shared by all stocks.
At a polled boundary where the stock was absent from the stored listing, its reading is zero mentions at the bottom rank (one past the last rank stored at that boundary), so a newcomer has a Baseline of "not discussed" and its first surge scores very high.
A boundary with no stored snapshot at all is downtime, not absence, and has no reading.
With fewer than 48 polled boundaries in the window (a fresh install in its first day) no stock has a Baseline: the candidates have no score or strength and are `below_bar`.
Strength is the share of the Trigger's hits over the 30 Eastern days before the hit's day that scored no higher.
That reference is a replay of the current rule over the stored Popularity, not the `candidate` table, so it is whole from the first day (imported history included) and is the same whatever ingest was doing last month.
It is computed once per Eastern day and held in memory, so the first poll after a restart takes up to a few minutes and later polls add one day's replay at most.
If fewer than 7 of the 30 days were polled, or none held a hit, there is nothing to rank against: the poll stores its snapshots, records every hit as a `below_bar` candidate with no strength, posts nothing, and then fails with `ReferenceUnavailable`, which sends an Ops ping for the `popularity_poll` job.

The bar is a strength, set from the same 30 days so that the typical (median) polled day has about 5 stocks at or above it (`BAR_TARGET_PER_DAY`).
A stock counts once a day however often it hits, and days without polls are left out, so downtime does not move the bar.
The verdicts, in the order they are decided:

- `stale`: the hit is more than an hour old when decided (a catch-up after an outage).
  Recorded, never posted.
- `reply`: the stock already has its Alert today and this hit escalates, and the stock has had fewer than 3 replies today.
  Escalation is judged against what the hit's own Trigger has said on the stock that day: a sub-rule none of its Alert or replies carried, or strength at least `REPLY_STRENGTH_MARGIN` above the highest it announced.
  The first hit of a Trigger that has said nothing on the stock escalates when it clears that Trigger's bar.
  A reply is a row in `alerts` with `reply_to` set, posts in the Alert's thread, never pings and never uses the budget.
- `repeat`: the stock already has its Alert today and this hit does not escalate (or the replies are used up).
- `below_bar`: the strength is under the bar, and either the stock has no Alert yet (it can still get its first later in the day) or this is a Trigger's first hit on a stock the other Trigger alerted.
- `over_budget`: no Alert yet, the strength clears the bar, and the day already has 5 Alerts (`DAILY_BUDGET`).
  The budget never frees within a day, so this is final for the stock until the next Eastern day.
  While two Triggers post (see "Volume surge"), they share 6 Alerts a day (`SHARED_DAILY_BUDGET`) with at most 4 from either (`SHARED_TRIGGER_BUDGET`), and each bar is set for about 3 (`SHARED_BAR_TARGET`).
- `posted`: the rest.

A day is the US Eastern calendar day.
Hits found at the same boundary are decided strongest first, so the budget goes to the strongest of them.
The log line `reference for <day>` gives the hits, the polled days and the bar behind a day.
To see why a stock did not post, read its candidates:
```
psql -c "SELECT hit_at, verdict, raw_score, strength FROM candidate WHERE symbol = 'GME' AND day = '2026-10-21' ORDER BY hit_at"
```

### Tune the selector on the stored history

`rs_ingest.tools.calibrate_selection` replays the rule, the score, the bar and the verdicts over every stored Popularity snapshot and prints aggregates only: per Eastern day, the candidates, the stocks hit and the verdict counts; the score percentiles; and a summary of Alerts and replies per day for several bar targets and reply margins.
It reads `popularity_snapshot` in a read-only transaction through the ingest container's own `RS_DB_URL`, and restarts nothing.
On the VM:
```
docker exec rocketstocks-v2-ingest-1 python -m rs_ingest.tools.calibrate_selection > selector-calibration.txt
```
Progress goes to the terminal on stderr and the report to the file.
It takes minutes (the database computes each stock's Baseline for each day), and holds nothing but the hits in memory.
Pass other settings after the module name, for example `--targets 3,4,5 --margins 0.05,0.1`.
The constants it recommends changing live in `services/ingest/src/rs_ingest/selector.py`.

### Who uses `/report`

`report_use` holds one row per Report `/report` showed: the member's Discord ID, the time and whether it was shared.
The ticker is never stored.
Uses and shares per member per week, newest week first, weeks starting Monday, Eastern:
```
psql <<'SQL'
SELECT date_trunc('week', used_at AT TIME ZONE 'America/New_York')::date AS week,
       discord_user_id,
       count(*) AS uses,
       count(*) FILTER (WHERE shared) AS shares
FROM report_use
GROUP BY week, discord_user_id
ORDER BY week DESC, uses DESC;
SQL
```

### Who still plays paper trading

`paper_view` holds one row each time a member opened their positions or the Leaderboard: their Discord ID, the time and which of the two.
With the fills (`paper_fill`), it answers the kill test: who besides John traded or opened a view in the last 30 days.
Put John's Discord ID in place of `<id>`:
```
psql -v john=<id> <<'SQL'
SELECT discord_user_id,
       count(*) FILTER (WHERE what = 'trade') AS trades,
       count(*) FILTER (WHERE what = 'view') AS views
FROM (
    SELECT player_id AS discord_user_id, filled_at AS at, 'trade' AS what FROM paper_fill
    UNION ALL
    SELECT discord_user_id, viewed_at, 'view' FROM paper_view
) AS activity
WHERE at >= now() - interval '30 days' AND discord_user_id <> :john
GROUP BY discord_user_id
ORDER BY trades DESC, views DESC;
SQL
```
Each row is one friend; fewer than two rows makes paper trading a candidate for removal.

### The nightly sweep

Every trading evening ingest records the whole market, and the next morning it records the settled open interest.
Three jobs run beside each other:

| Eastern time | Job | What it does |
| --- | --- | --- |
| 18:05 | `evening_sweep` | The chains, then the bars when the chains finish, then the Outcomes and Track record when the bars finish |
| 18:05 to 20:00 | `universe_snapshot` | The night's Universe, once the listing files are stamped after the close; it makes no Schwab calls and does not hold the chains back |
| 07:00 | `morning_open_interest` | The morning pass: every optionable chain again, keeping only open interest |

The three Schwab passes share one budget of `RS_INGEST_SCHWAB_CALLS_PER_MINUTE` (default 120, Schwab's documented limit; the intraday backfill shares it through the `schwab_budget` table), which is why they run one after the other: about 5,500 chain calls take about 46 minutes alone, and about 13,000 bar calls about 108 minutes.
Each stage starts when the one before ends, whether it ended well or not: a stage that failed does not hold back the next, which reads what is stored and skips what is recorded, and the failure is raised once the last stage has run.
A dead Schwab token, or no token stored at all, ends the whole run at once instead; the daemon pauses Schwab jobs and runs the sweep again when the sign-in reopens the gate, and every stage skips what it had already recorded.

After a restart, every Schwab job runs on start and skips the work already recorded.
That includes a restart outside a pass's window, with these results:

- Chains started after 19:00 ET write only Tombstones: the volume they would carry is gone, so the night is recorded as missed and is never caught up.
- The morning pass started after the 09:30 ET open does the same for that morning.
- A first deploy, or a restart that follows a night the daemon missed, therefore records that night's optionable underlyings as Tombstones with no attempts, and the pass counts as failing: Ops gets `Schwab is failing (N of N chains failed)` once.
  It is the record that the night was missed, not a fault; the next full evening recovers it.
- The sessions before that night, when the daemon was down for several, get their Tombstones from the same run; see "Option chains".
- A restart on a weekend or holiday finds the last session's passes recorded and does nothing.
- The bars do not start after their stop time (03:00 Central of the evening they belong to), so a restart the next morning or on a weekend leaves them to the next evening.
- The Outcomes and Track record are recomputed from storage each time they run, so they always run.

The Universe snapshot has its own section below.

### Intraday readings

The `intraday_poll` job runs every 15 minutes of the regular session, from 15 minutes after the open to the close, half days included (9:45 to 16:00 ET on a full day).
It asks Schwab batch quotes for every listing of the latest stored Universe and SPY, 200 to a call, so a poll is about 65 calls of the shared budget.
It has no setting and no off switch.

- `intraday_reading` holds one row per stock per poll: `polled_at` (the 15-minute mark), `symbol`, `price`, `previous_close` (empty when Schwab gave none), `volume` so far that day, `quote_time` and `origin` (`live`).
  Readings are compressed after their chunk ends and are never dropped.
- `intraday_poll` holds one row per poll: how many stocks were `asked`, `read` and `failed`.
  A stock that is asked and neither read nor failed is one Schwab says it does not know.
  A stock without a reading at a mark is unobserved, not zero.
- A missed poll is not caught up: a mark more than 5 minutes past (a restart, a sign-in that reopened the token gate) is left without a record.
- A poll with more than about 5% of its stocks failed, or a 429, pings `Schwab intraday quotes is failing`; the next good poll pings the recovery.

Read today's polls:
```
psql -c "SELECT polled_at AT TIME ZONE 'America/New_York' AS mark, asked, read, failed, completed_at - polled_at AS took FROM intraday_poll WHERE (polled_at AT TIME ZONE 'America/New_York')::date = (now() AT TIME ZONE 'America/New_York')::date ORDER BY 1"
```

### Volume surge

The `volume_surge` job runs every minute and judges the live readings of each poll stored since its last run, from 30 minutes after the open to the close.
Each hit is a `candidate` with `trigger` `volume_surge`; `inputs` holds the sub-rules that fired (`unusual_volume`, `price_move`) and the values it was judged on, and `price_missing` says why a price was not compared.

What each Trigger posts is chosen with `/setup posting`, as an administrator: pick the Trigger, then Off, On or, for Volume surge alone, Price moves only.
With nothing chosen, Popularity surge is on and Volume surge is off.
A change needs no restart: it applies from the Trigger's next run, and the `bot` logs each change.
To turn posting off, and for when that takes effect, see "Turn a Trigger's posting off".

While Volume surge is off, every hit has the verdict `withheld`.
While it posts, a hit posts as an Alert under the same rules as Popularity's, and:

- While both Triggers post, they share at most 6 Alerts per Eastern day, at most 4 from either, and each bar is set for about 3 on a typical day.
  A Trigger posting alone has at most 5 and a bar set for about 5.
  Both change with the choices, even while Volume surge judges nothing.
- On a stock already alerted that day, the other Trigger's hit replies in the thread only when it clears its own bar.
  A stock gets at most 3 replies a day in all.
- With Price moves only, a hit without a price move is withheld; the stock can still post later that day on a price move.
- An Alert pings the role mapped to Volume surge: create the role, then `/setup roles add`, choose Volume surge and the role, and members opt in with `/pings` (see "Discord permissions and role pings").

The normal volume by a time of day comes from the curve in the code (`VOLUME_CURVE` in `rs_analysis/intraday.py`, see "The volume probe").
Every hit is judged on that one curve, whatever the stock's size and the dollar volume floor; a Report's line on a stock under $1M a day uses a second one (`SMALL_STOCK_VOLUME_CURVE`).

To launch, in this order:

1. Deploy a release that holds the measured volume curve and scales backfilled volume (see "Upgrade to a new version"), with posting off (`/setup posting`; it is off until turned on).
2. Run the backfill to the end (see "Backfill the intraday readings"), then `docker restart rocketstocks-v2-ingest-1`.
   Hits cannot be ranked, so none posts, without readings on at least 7 of the last 30 days.
3. Check that new hits have a strength (the query under "Count today's hits").
4. Create and map the Volume surge role, if that is not done yet, then run `/setup posting`, choose Volume surge and On.

Volume surge launches before its launch test and is tuned afterwards (see "Volume surge Track records and the launch test").

What posts is all that is chosen. The rest of the rule is not a setting: a last price of at least $1, a normal of at least $1,000,000 traded a day, judging from 30 minutes after the open, and the multiples that fire (3 times the normal volume by the time of day, 2 times the typical daily move).

`strength` ranks a hit against the rule replayed over the readings, live and backfilled, of the 30 days before.
A day counts when SPY has a reading at half of its 15-minute marks or more.
With fewer than 7 counted days, or no hit in the replayed days, hits are stored with no strength and Ops hears `Volume surge ranking is failing` once.
The replayed days are kept in memory, so restart ingest after a backfill or a fill of the daily bars has finished.

Count today's hits:
```
psql -c "SELECT hit_at AT TIME ZONE 'America/New_York' AS mark, count(*), count(*) FILTER (WHERE inputs->'fired' ? 'price_move') AS price_moves, count(strength) AS ranked FROM candidate WHERE trigger = 'volume_surge' AND day = (now() AT TIME ZONE 'America/New_York')::date GROUP BY 1 ORDER BY 1"
```

### Volume surge Track records and the launch test

The nightly Outcomes job measures Volume surge's cases after Popularity's, over a replay of the rule on every stored reading merged with the candidates the live job stored.
It keeps one Track record for volume only and one for volume with a price move (`track_record.kind`, `volume_only` or `price_move`; Popularity's is empty).
A case's kind is that of the hit whose Alert posted, or of the day's first hit when none did.
A reply never times a case: a hit announced only as a reply on the other Trigger's Alert leaves the case at the day's first hit.
Each row also holds the rest of the day: from the first reading after the case to that day's last, less SPY's (`rest_of_day_cases`, `rest_of_day_median_excess`, `rest_of_day_share_beating`).
The job judges by the same price and dollar volume floors and start time as the daemon.
What `/setup posting` chose does not change which stocks and days are cases, but a case that posted takes its time and kind from its Alert, so it can change those: with volume only withheld, a later price move that posts makes it a price-move case.
A Volume surge Alert shows the Track record of its own kind with the rest-of-day line, and a Report shows each kind that has fired on the stock.

The launch test says whether each kind is worth posting.
It is run after launch, not before: posting is already on while the multiples are settled and the test is run.
Run it outside the evening sweep and market hours (it reads every stored reading, takes minutes and needs about 2.5 GB of free memory).
It reads only, and names no stock, so its output can be pasted into an issue.

1. Settle the multiples first, on hit counts alone and before looking at the test's result:
   ```
   docker exec rocketstocks-v2-ingest-1 python -m rs_ingest.tools.volume_launch_test --hits-only
   ```
   It prints the stocks hit a session at the rule's multiples (3x the normal volume, 2x the typical move) and at others, and compares judging from 15 and from 30 minutes after the open, with how often a first hit still holds 15 minutes later.
   Stocks are counted by the kind of their first hit; `any move` counts every stock with a price move that day.
   The multiples are in `rs_analysis/volume_surge.py`; changing one bumps `RULE_VERSION`.
2. Then run it without `--hits-only`.
   It adds, per kind and for 1, 5 and 20 sessions, the share of cases that moved 2x the stock's typical move or more, the same stocks' ordinary share, and the 95% interval of the difference, resampled by day.
   A kind passes when the interval is wholly above zero at one horizon or more; a horizon with fewer than 30 cases, or with cases on one day only, cannot pass.
   If volume only fails, run `/setup posting`, choose Volume surge and Price moves only, so only price moves post.
   If both fail, turn posting off (see "Turn a Trigger's posting off") and decide on the numbers.

### Backfill the intraday readings

The backfill fills past readings from Schwab's five-minute bars, about 260 days (a median of 191 sessions a stock), for every listing of the latest Universe and SPY.
Each reading it writes has `origin` `backfilled`, and none of them leads to an Alert.

Before the first run:

- Ingest runs this version, so the migrations are applied and its calls go through the shared budget.
- The Schwab sign-in is current, a Universe is stored, and the daily bars are filled: the previous close and the volume scale factor of a backfilled reading come from `daily_bar`, and a stock filled without them has neither.
- No evening's daily bars pass is under way or still to come for a session that has closed: a session filled before its daily bar is stored gets no factor, and a rerun does not add it (the statement below does).

1. Start it detached, on a day the token has more than a few hours left:
   ```
   rs_run ingest --rm=false -d --name intraday-backfill "$(rs_image)" python -m rs_ingest.tools.intraday_backfill
   docker logs -f intraday-backfill
   ```
   `rs_run` is one of the shell functions of "Conventions"; `--rm=false` keeps the container, its log and its exit status after it ends.
2. Read the closing summary, the last lines of the log: how many stocks were `filled`, `empty` and `failed`, how many are `left`, the readings stored and the stock sessions labelled suspected split.
   It exits 0 when every stock is filled or empty (`docker ps -a --filter name=intraday-backfill` shows `Exited (0)`).
   Then `docker rm intraday-backfill` removes it.
3. When it exits 1 (failures, a dead token, a 429), or after a restart of the host, fix what the log names, remove the container and start it again: it resumes.
   A new Schwab sign-in is picked up only by a new start.
   ```
   docker rm -f intraday-backfill
   ```

**Expected duration:** about 3 to 4 hours of free budget.
The 13,000 or so calls take under 2 hours at 120 a minute; reading each answer and storing its readings, about a second a stock on a development machine, takes longer.
That holds when one call answers a stock's whole history, which the volume probe reports; if it takes several calls, multiply by that number.
Stocks with no trade on the first day of SPY's history are asked twice.
It calls Schwab only in slots of the shared budget that ingest leaves free, and stands back until ingest has made no call for 30 seconds.
So it makes no progress during the chain passes and the daily bars pass, and loses about a minute in every 15 while the market is open: started before the evening sweep, it finishes hours later than its own work takes.
The volume probe and the sweep probe keep their own rate and do not take part, so do not run the backfill beside either.

What it stores:

- One reading per 15-minute mark of each session Schwab answered with a bar, up to the last settled session.
  A session with no bar is left unobserved; a mark before the session's first trade has zero volume at the previous close.
- `volume` is the five-minute bars' sum with pre-market included (`BACKFILL_VOLUME_SUM` in `rs_ingest/tools/intraday_backfill.py`), never changed afterwards.
  The reading at the close (13:00 on a half day) also counts the bar that starts at the close, which holds the closing auction.
- `volume_scale` is that day's daily bar volume over its five-minute total.
  Five-minute bars hold about three quarters of the daily bar, so everything that judges a backfilled reading uses `volume` times `volume_scale`; a live reading has no factor and needs none.
  A session with no daily bar, no volume or a suspected split has no factor, and its readings are not judged.
- `suspected_split` is true for a session whose last five-minute price and daily close differ by a split ratio or by more than 20% either way (its own or the previous session's), or whose price jumps by a split ratio from the previous close; nothing is to fire on those readings.
  Volume surge also checks each reading's previous close against the stored daily close when it judges it, so a split after the reading was stored stops it too.
- `intraday_backfill` holds one row per stock settled: `filled` or `empty`, and the last session asked for.
  A rerun skips a stock filled through the last settled session and one found empty within a week, and asks every failed one again.
  It never changes a stored reading, live or backfilled.
- It writes no `intraday_poll` rows.

Count the backfilled sessions of stocks with no factor, by month:
```
psql -c "SELECT date_trunc('month', day) AS month, count(*) FILTER (WHERE unscaled) AS unscaled, count(*) AS sessions FROM (SELECT symbol, (polled_at AT TIME ZONE 'America/New_York')::date AS day, bool_and(volume_scale IS NULL) AS unscaled FROM intraday_reading WHERE origin = 'backfilled' GROUP BY 1, 2) AS stock_session GROUP BY 1 ORDER BY 1"
```

A rerun never changes a stored reading, so it does not add or correct a factor.

#### Recompute the factor from the stored readings

The reading at the close holds the day's five-minute total as its `volume`, so the factor can be recomputed at any time from `intraday_reading` and `daily_bar`, with no call to Schwab.
Do this after daily bars were filled or corrected, or for a session that was filled before its daily bar was stored.
It changes `volume_scale` of backfilled readings only, never `volume`, a live reading or a session labelled suspected split.
A session with no daily bar or a total of zero gets no factor, and so does one whose daily close and price at the close are more than 20% apart, since the two are then on different bases.
A stock's day with no backfilled reading at the close is left as it is: no earlier mark stands in for the total.

The statement may have to decompress every compressed chunk, so check the free disk first, and run it outside the nightly sweep.
```
psql -c "SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0;
WITH closes AS (
    SELECT max(polled_at) AS closed_at FROM intraday_reading WHERE origin = 'backfilled'
    GROUP BY (polled_at AT TIME ZONE 'America/New_York')::date
    HAVING (max(polled_at) AT TIME ZONE 'America/New_York')::time IN ('13:00', '16:00')
), factors AS (
    SELECT r.symbol, (r.polled_at AT TIME ZONE 'America/New_York')::date AS day,
        CASE WHEN greatest(d.close / r.price, r.price / d.close) <= 1.2
            THEN NULLIF(d.volume, 0)::double precision / NULLIF(r.volume, 0) END AS volume_scale
    FROM closes AS c
    JOIN intraday_reading AS r ON r.polled_at = c.closed_at AND r.origin = 'backfilled' AND NOT r.suspected_split
    LEFT JOIN daily_bar AS d
        ON d.symbol = r.symbol AND d.session_date = (r.polled_at AT TIME ZONE 'America/New_York')::date
)
UPDATE intraday_reading AS t SET volume_scale = f.volume_scale FROM factors AS f
WHERE t.symbol = f.symbol AND (t.polled_at AT TIME ZONE 'America/New_York')::date = f.day
    AND t.origin = 'backfilled' AND NOT t.suspected_split AND t.volume_scale IS DISTINCT FROM f.volume_scale"
```
Then restart ingest, which keeps the days it has replayed for the Track records in memory:
```
docker restart rocketstocks-v2-ingest-1
```

#### Delete and fill again

The statement is not enough in these cases:

- the choice of bars that are summed changed;
- the readings were stored by a build without `volume_scale` (before migration `0035`), whose reading at the close lacks the bar that starts there: do not run the statement on those;
- a previous close left empty has to be filled, or a suspected split labelled again.

For these, delete the backfilled readings and the records and run the backfill again.
Schwab holds only about 260 days, so older sessions are gone for good:
```
psql -c "SET timescaledb.max_tuples_decompressed_per_dml_transaction = 0; DELETE FROM intraday_reading WHERE origin = 'backfilled'"
psql -c "TRUNCATE intraday_backfill"
```
The first line lifts Timescale's limit for that one statement, which may have to decompress every compressed chunk, so check the free disk first.

### Option chains

The chains are the irreplaceable part of the sweep: Schwab serves only the current chain, so a missed night cannot be fetched again.

**The evening pass** fetches, for every optionable listing of the latest stored Universe, the whole chain unfiltered, and stores each contract for the session (the Eastern date of the evening) in `option_contract`.
It starts at 18:05 ET over the latest Universe stored when it starts, which is last night's until the night's snapshot lands; it does not wait for the night's.
Its deadline is 19:00 ET, because Schwab resets the session's volume to zero between 19:00 and 21:00 ET (`docs/reference/schwab-facts.md`).
A chain that Schwab will not serve whole goes down a ladder: fetch, retry once, split into three expiry ranges (the last open-ended), retry each, then a Tombstone.
A 400 or an empty chain is recorded at once and never retried.
Sixteen underlyings are in flight at once, so the pass runs at the shared 120-a-minute budget and not at the pace of one call at a time.
The expected evening is about 45 minutes for about 5,400 chains (from 18:05 to about 18:50 ET), and the morning the same; the pass's last log line ends `N chains a minute over <duration>`, which should read close to 120.
At the deadline a call already in flight finishes and is recorded (or is a Tombstone with its attempts counted when its ladder needs another call); only underlyings never started are Tombstones with no attempts.

**The morning pass** starts at 07:00 ET, once open interest has settled, runs the same ladder over the same roster and stores only open interest in `option_open_interest`, under the session it settled for (the last session before the morning).
Its deadline is the 09:30 ET open.
The morning pass is the only source of open interest, because the evening chains carry 0 for most contracts (`docs/reference/schwab-facts.md`), so a missed morning is a gap that cannot be refilled.

Every pass writes one `chain_fetch` row per optionable underlying: its pass (`evening` or `morning`), session, status, attempts, contract count and fetch time.
`ok` is a stored chain, `empty` is Schwab saying there are no contracts, `rejected` is a 400 or 404 for the symbol, and `failed` is a Tombstone (the ladder ran out, or the deadline came first).
Contract rows never hold nulls or placeholders, so a Tombstone has a fetch record and no contracts.
A pass counts as failing, with an Ops ping `Schwab is failing (N of M chains failed)`, when more than about 5% of the underlyings a run handled (and at least two) are Tombstones or the run was rate limited; a 400 or an empty chain is Schwab answering.
Each pass is judged against its own underlyings: the evening's chains and bars are judged apart, so a Tombstone-heavy chain pass pings even when the bars were clean, and both are judged once, when the evening sweep ends, so the evening pings at most once.
A 429, a dead token or a missing one stops the pass without a Tombstone for the underlying in flight.

Nothing runs a stopped pass again once the next session's starts (a 429, a database failure, a token signed in again only the next day), and a daemon that was down for several sessions never runs theirs.
So every pass, before its own session, writes Tombstones with no attempts for the optionable underlyings that earlier sessions of the same pass left with no record, a month back at most and never before the pass's first record.
An earlier session's roster is the Universe its pass reads when it starts at its slot: the evening's is the snapshot before the session's own (or the session's, when there is none before), and the morning's is the session's own.
A pass restarted after the night's Universe landed read that one instead, so the two can differ by a few dozen names.
These Tombstones belong to the earlier sessions and are not judged with the pass that writes them; the log says `<pass> chains of <date>: N optionable underlyings of the Universe of <date> had no record; Tombstoned as missed`.
A fetch record therefore explains every optionable underlying of every session from a pass's first record on, as long as no gap between two runs of the pass is longer than a month.
A pass whose very first run stopped before recording anything leaves that one session unexplained.

Read a night:
```
docker logs rocketstocks-v2-ingest-1 2>&1 | grep -E "(evening|morning) chains of"
psql -c "SELECT chain_pass, session_date, count(*) AS recorded, count(*) FILTER (WHERE status = 'ok') AS ok, count(*) FILTER (WHERE status = 'empty') AS empty, count(*) FILTER (WHERE status = 'rejected') AS rejected, count(*) FILTER (WHERE status = 'failed') AS tombstones, min(fetched_at AT TIME ZONE 'America/New_York') AS first_at, max(fetched_at AT TIME ZONE 'America/New_York') AS last_at FROM chain_fetch GROUP BY 1, 2 ORDER BY 2 DESC, 1 LIMIT 4"
```
The log line reads `<pass> chains of <date>: N underlyings in the roster, M already recorded, ... calls`.
`recorded` should equal the optionable count of the Universe the pass read:
```
psql -c "SELECT snapshot_date, count(*) AS optionable FROM universe_listing WHERE optionable AND snapshot_date = (SELECT max(snapshot_date) FROM universe_snapshot) GROUP BY 1"
```
It can differ by a few dozen names when the night's Universe landed after the pass began and the roster was last night's.
Look at the Tombstones, which are the underlyings with no chain:
```
psql -c "SELECT underlying, status, attempts, fetched_at AT TIME ZONE 'America/New_York' AS at FROM chain_fetch WHERE session_date = '<date>' AND chain_pass = 'evening' AND status IN ('failed', 'rejected') ORDER BY status, underlying LIMIT 50"
```
An `attempts` of 0 is a Tombstone written past the deadline; one whose `at` falls on a later session was written by that session's pass, for a pass that stopped or never ran.
A healthy night ends with `last_at` before 19:00 ET for the evening pass and before 09:30 ET for the morning, and a handful of Tombstones at most.

Chains are stored compressed and kept indefinitely, so the tables only grow; see "Disk space".

### Daily bars

The evening sweep's bars stage keeps daily bars for every listing of the latest Universe.
SPY goes first, then the stocks held in paper trading (held, waited on or on hold), then every stock the Popularity Trigger ever hit (found by replaying the Trigger over all stored Popularity, and kept up even after it leaves the Universe), then the rest of the Universe in symbol order.
A symbol with no bars asks Schwab from 1990-01-01 and gets what it has, about 30 years for an old listing; a later night fetches only the sessions since the last settled one.
It starts when the evening's chains finish (so about 19:00 ET or earlier) and on start after a restart, and a rerun with nothing missing makes no Schwab call.
It logs `daily_bars: replaying the Popularity Trigger to find the stocks to fetch first` when it starts.
The replay can take several minutes on a large Popularity history, so the next progress line may take that long to appear.

Bars of a listing that has left the Universe are kept; the job just stops asking for them.
A stock whose stored history starts after 1990 is extended back once.
`bar_request` records the earliest start already asked of Schwab per symbol, so a listing younger than the seed is asked once and not every night.
Each symbol is fetched, written and committed on its own, so no write decompresses more than that symbol's history (Timescale aborts a transaction that decompresses over 100,000 rows).
Schwab's spelling of a Universe symbol is one function, `schwab_symbol` in `libs/sources/src/rs_sources/schwab/symbols.py`, used by both the chains and the bars: class shares are slashed (`BRK.B` is asked as `BRK/B`), and bars are always stored under the Universe's own symbol.
A symbol Schwab cannot price is recorded in `unpriced_symbol` with the spelling it was asked under and is left alone for a week, unless that spelling has changed since, in which case the next run asks again.

The pass stops itself at the first 03:00 America/Chicago (04:00 ET) after its evening starts, three hours before the morning pass starts at 07:00 ET, and logs `stop time ... reached with N of M symbols left`.
The next evening's run skips every symbol that is already current and resumes with the rest, so the first seed takes as many nights as the Universe needs at the shared call rate (about 108 minutes per 13,000 calls at 120 a minute, and the chains go first).
A run that starts after that stop time (a restart the next day) skips the bars and leaves them to the next evening.
The sweep's timeout is 13 hours, a backstop just past the bars' stop time and the Outcomes after it.

Schwab's daily history is split-adjusted as of the moment it is fetched, so bars are stored with `adjusted` true.
A split after bars were stored leaves them at the old scale beside new bars at the new scale, and reverse splits are common among Popularity stocks.
So a tail fetch starts 3 sessions before the newest stored bar, on the same call, and compares the closes of the overlap with the stored ones.
If any differs by more than 1 percent, the stock's stored bars are deleted and replaced by a fresh full fetch from 1990, in one transaction, and the job logs `stored bars no longer match Schwab` with the stock and the first disagreement.
A repair that is a split also corrects the paper trading accounts that held the stock, in the same transaction (see "Splits and holds").
If that fetch fails the stored bars stay as they were and the next run tries again; an empty answer (a delisted or halted stock) never replaces or deletes anything.
A stock already at the last settled session is not checked until the next session adds a bar, so a split can sit unrepaired for up to a day, and in that window the Track record job's split guard does not cover it, because its bars are marked adjusted.
An answer that shares no session with the stored bars is a ticker reused by another company (or a stock halted for the whole overlap), and replaces the stored history the same way: the job logs `no session in common with the stored bars` and the run summary counts it in `N replaced (reused ticker)`.
Count repairs in the run summary (`N repaired`):
```
docker logs rocketstocks-v2-ingest-1 2>&1 | grep "daily_bars through"
```

If the run stops (the stop time, a 429, a restart), the next run resumes where it left off, because each symbol's bars and request are committed together.
Watch it with:
```
docker logs -f rocketstocks-v2-ingest-1 2>&1 | grep daily_bars
psql -c "SELECT count(*) AS asked FROM bar_request"
```

### The Universe snapshot

The `universe_snapshot` job stores the Universe once per trading session: every non-test listing of Nasdaq Trader's `nasdaqlisted.txt` and `otherlisted.txt`, marked optionable when its symbol is an underlying in `options.txt` or a symbol in Cboe's options directory (an exact match).
The job fires every calendar day at 18:05 ET and at startup.
Each run takes the last session whose evening (18:05 ET) has started and does nothing when that session already has its snapshot.
So a restart before 18:05 ET finds the previous evening's snapshot stored and does nothing, and a Saturday 18:05 run retries a Friday that was missed.

The files are re-stamped through the day, so a file belongs to a session only when its File Creation Time is after the session's close (an early close counts) and before the next session's open.
Cboe's directory has no stamp, so a stale Cboe directory counts as that day's.
The job keeps retrying every 15 minutes whatever it has not yet accepted: the two listing files, then `options.txt` and the Cboe directory.
A source that is stale, unreadable (a 503, a cut download) or looks truncated is retried like any other.

A cut download is already caught by its missing footer, so the size guard only fires on a complete but much smaller file: one with under 90 percent of the previous snapshot's entries is treated as truncated.
If Ops says a file looks truncated and the file is genuinely that much smaller, take the snapshot by hand with the guard off, the same evening or before the next open (the stamp rule still applies):
```
docker exec rocketstocks-v2-ingest-1 python -m rs_ingest.tools.universe_snapshot --accept-shrink
```
It runs the nightly code for the current session, refuses a stale or cut file as usual, does nothing if the session already has its snapshot, and exits 0 once the snapshot is stored.
Between 18:05 and 20:00 ET it waits and retries every 15 minutes until the files qualify or 20:00, like the job; after 20:00 it makes one attempt and exits 1 if the night still has no snapshot.

At 20:00 ET the job gives up.
If the listing files never qualified, the night uses the previous snapshot, the run is logged as failed, and Ops gets `Nasdaq Trader is failing (<file> ...)`.
If only an optionable source never qualified, the snapshot is taken with the names the previous snapshot called optionable plus whatever the working source says, so a bad source never turns optionable names off.
`universe_snapshot.optionable_carried` is true for such a night, and Ops gets `Nasdaq options list is failing (...)` for `options.txt` or `Cboe is failing (...)` for Cboe.
Nasdaq Trader, the Nasdaq options list and Cboe each ping and recover on their own.
A run that starts after the give-up (a restart the next afternoon, or the first deploy) makes one attempt without waiting, and a failure pings Ops like any other night's, so a source that is down when the box comes back is not hidden.
The one case that pings nothing is a file already stamped after the next session opened: it is a later day's file, so none of the missed night can be fetched any more, and the night stays on the previous snapshot (or carries that source's names).
When no snapshot exists at all the run fails with `no Universe snapshot exists yet`, and a later pass skips the night.

Read the result and the night's counts:
```
docker logs rocketstocks-v2-ingest-1 2>&1 | grep "Universe of"
psql -c "SELECT * FROM universe_snapshot ORDER BY snapshot_date DESC LIMIT 5"
```
The log line reads `Universe of <date>: N listings (...), N optionable, N optionable symbols joined no listing`; about 13,000 listings, about 5,440 optionable and about 40 unjoined (index products, OTC names) is the shape to expect.
Listings keep the file's own symbol (`BRK.B`, `ABR$D`); `cqs_symbol` and `nasdaq_symbol` hold the other two spellings from `otherlisted.txt`.
The snapshot is about 13,000 rows a day, a few hundred MB a year; it is derived from files that cannot be fetched again for a past date, so it is in the backup set.

### Earnings calendar

Earnings is paused: Nasdaq's earnings calendar does not answer scripts (`docs/reference/earnings-calendar-block.md`).
Nothing schedules the `earnings_snapshot` job, so ingest makes no earnings calls and sends no Ops ping about them.
Do not run the backfill.

The Alert's next Catalyst is the date estimated from SEC filings (EDGAR) and marked estimated.
A `nightly` snapshot stored before the pause is still read first until it is more than two trading sessions old.
The `earnings_snapshot` table and its rows, the adapter, the backfill tool (`rs_ingest.tools.earnings_backfill`) and `/v1/earnings` stay for when earnings comes back with another source.

### The sweep probe

The probe measures Schwab, not RocketStocks: chain sizes and failures on a sample, bar depth, and each chain at intervals from the close to the open.
Its results are the aggregates in `docs/reference/schwab-facts.md`; run it again when a number there is in doubt or Schwab changes behaviour.
It reads the Schwab token without writing it, keeps to 20 calls a minute by default, and its output holds vendor payloads, so it goes in a directory outside the repo and is never committed.

1. Check the plan without touching Schwab or the database:
   ```
   mkdir -p ~/sweep-probe
   rs_run ingest --user "$(id -u):$(id -g)" -v ~/sweep-probe:/probe "$(rs_image)" python -m rs_ingest.tools.sweep_probe run --out /probe --dry-run
   ```
2. Start it detached.
   Its first Schwab call is a check, and it exits non-zero at once when the token or Schwab does not answer.
   By default the first sample is five minutes after the next session's close and it samples through the next morning, so start it before a close:
   ```
   rs_run ingest --rm=false -d --name sweep-probe --user "$(id -u):$(id -g)" -v ~/sweep-probe:/probe "$(rs_image)" python -m rs_ingest.tools.sweep_probe run --out /probe
   ```
   `docker logs -f sweep-probe` follows it, and `docker rm sweep-probe` removes it once it has ended.
   A rerun with the same `--out` resumes where it stopped.
   Its rate limit is its own and not ingest's shared budget, so run it when no pass of the nightly sweep is running, or the two together can pass Schwab's 120 a minute.
3. Print the aggregates and copy the numbers you need into `docs/reference/schwab-facts.md` (aggregates only, never rows or payloads):
   ```
   rs_run ingest --user "$(id -u):$(id -g)" -v ~/sweep-probe:/probe "$(rs_image)" python -m rs_ingest.tools.sweep_probe summary /probe
   ```

### The volume probe

The volume probe measures how volume builds through a day and whether Schwab's live quotes, five-minute bars and daily bars count it the same way.
It fixes the volume curve that Volume surge and the Report use, and its results go in `docs/reference/schwab-facts.md`.
It reads the stored Universe and the Schwab token without writing either, keeps to 20 calls a minute by default, and its output holds vendor payloads, so it goes in a directory outside the repo and is never committed.
It needs a current Schwab sign-in and a stored Universe, not stored daily bars.

1. Start it detached on a trading day while the market is open, by 11:00 ET if you can (10:00 America/Chicago), on a deployed release that holds the probe (see "Upgrade to a new version").
   Its first Schwab call is a check, and it exits non-zero at once when the token or Schwab does not answer.
   ```
   mkdir -p ~/volume-probe
   rs_run ingest --rm=false -d --name volume-probe --user "$(id -u):$(id -g)" -v ~/volume-probe:/probe "$(rs_image)" python -m rs_ingest.tools.volume_probe run --out /probe
   docker logs -f volume-probe
   ```
   It runs beside ingest; its rate limit is its own, so start it in market hours, when no pass of the nightly sweep is running.
   It takes about 40 minutes to size its sample and about 20 to fetch the sample's history, and compares live volume every half hour while the market is open.
   After the close it waits: one quote call at 20:05 ET, then the day's bars from 04:05 ET the next morning, between the evening sweep and the morning pass, and it is done a few minutes later (`probe complete`).
   Started with less than two hours of the session left, or outside one, it compares the next session and waits for it.
2. If it stops (`volume probe stopped: ...`, a restart of the host), fix what it names, remove the container and start it again with the same `--out`: it resumes where its records stop.
   Do the same when it ends with `no live comparison was taken`; a session that passed without one is replaced by the next.
   ```
   docker rm -f volume-probe
   ```
3. Print the summary, and paste it into the operator ticket.
   It reads five-minute bars as the backfill does, so a day with a bad bar is in no curve and no comparison.
   Its curves are what the code takes: each stock-day's five-minute bars scaled to its daily bar, with the bar at the close counted at the close, so the last point is the whole day.
   It holds counts, times, shares and ratios only, and ends with the two curves the code takes: $1M and over, which every hit is judged on, and under $1M, which only a Report shows.
   When the captured data can only build one, the output says so.
   ```
   rs_run ingest --user "$(id -u):$(id -g)" -v ~/volume-probe:/probe "$(rs_image)" python -m rs_ingest.tools.volume_probe summary /probe
   ```
4. Copy the numbers into `docs/reference/schwab-facts.md`, then remove the container (`docker rm volume-probe`); delete `~/volume-probe` once nothing needs its payloads.

### Disk space

The chains add about 1.9 million contract rows a night (about 9.7 million a five-session week), kept compressed and indefinitely.
The disk was 502 GB with 270 GB free and growable on 2026-10-27.
The plan is that the whole disk, projected from measured growth, stays under 80% for two years; if it does not, grow the disk, and only if the host has no room keep only contracts that have open interest or volume.

**Set the alarm.**
Disk alarms are the host's own tool, not the stack's.
Alarm when the filesystem holding the database volume passes 70% used, so there are weeks left to grow it before it fills.
Find that filesystem:
```
docker volume inspect rocketstocks-v2_timescale_data -f '{{ .Mountpoint }}'
df -h <the mountpoint it printed>
```
When Postgres runs out of disk, every write fails: ingest's jobs, the poll and the bot.

**Measure growth after the first recorded night.**
The compression policy compresses a chunk three days after its data, so compress the first night's chunk by hand to see the real ratio now, and size every table:
```
psql -c "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('option_contract') c"
psql -c "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('option_open_interest') c"
psql -c "SELECT total_chunks, number_compressed_chunks, pg_size_pretty(before_compression_total_bytes) AS before, pg_size_pretty(after_compression_total_bytes) AS after FROM hypertable_compression_stats('option_contract')"
psql -c "SELECT c.relname AS table_name, pg_size_pretty(s.bytes) AS size FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN timescaledb_information.hypertables h ON h.hypertable_schema = n.nspname AND h.hypertable_name = c.relname CROSS JOIN LATERAL (SELECT CASE WHEN h.hypertable_name IS NULL THEN pg_total_relation_size(c.oid) ELSE hypertable_size(c.oid) END AS bytes) s WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY s.bytes DESC LIMIT 12"
psql -c "SELECT pg_size_pretty(pg_database_size('rocketstocks'))"
df -h <the mountpoint>
```
Take the same sizes again after the first week and note both sets on the operator ticket.
Project the whole database, not only the chains: a night's compressed chain size times about 500 sessions for two years, plus the other tables' own growth (the bars seed is a one-off, the Universe adds a few hundred MB a year), against the free space on `df`.
If the projection passes 80% of the disk, grow it.

**Measure the intraday readings' growth in the first days.**
The estimate is 2 to 4 GB a year, at about 340,000 rows a trading day.
A chunk spans 28 days, so the policy compresses nothing for weeks: after the first few trading days, compress by hand and read the ratio and the size.
Later polls still write into a chunk compressed this way.
```
psql -c "SELECT compress_chunk(c, if_not_compressed => true) FROM show_chunks('intraday_reading') c"
psql -c "SELECT pg_size_pretty(before_compression_total_bytes) AS before, pg_size_pretty(after_compression_total_bytes) AS after FROM hypertable_compression_stats('intraday_reading')"
psql -c "SELECT pg_size_pretty(hypertable_size('intraday_reading')) AS size, count(*) AS readings, count(DISTINCT polled_at) AS polls FROM intraday_reading"
```
Bytes per reading (`size` over `readings`) times about 85 million is a year's growth.

**Grow the disk.**
The first step depends on the host and is yours; the steps after it run inside the VM.
1. Take a backup first (see "How to back up").
2. Grow the virtual disk in the hypervisor, or the volume at your provider, by the amount the projection needs.
3. In the VM, make the kernel see the new size and grow the partition and filesystem that hold the Docker volume.
   `lsblk` and `df -hT` name the disk, partition, the volume group if any, and the filesystem type; the commands below are for a plain partition and `ext4`, so adapt the middle ones to what you see:
   ```
   lsblk
   df -hT <the mountpoint>
   echo 1 | sudo tee /sys/class/block/<disk, for example sda>/device/rescan
   sudo growpart /dev/<disk> <partition number>
   sudo resize2fs /dev/<partition>
   ```
   With LVM, run `sudo pvresize /dev/<partition>`, `sudo lvextend -r -l +100%FREE /dev/<vg>/<lv>` instead of the last two lines; with `xfs`, `sudo xfs_growfs <mountpoint>` instead of `resize2fs`.
4. `df -h <the mountpoint>` shows the new size, and the stack never needed to stop: `docker ps` still shows `ingest` and `bot` healthy.
   Raise the alarm's threshold only if you want it to track the new size; it is a percentage and already does.

### The night that records the sweep

This is the checklist for the evening that proves the sweep (the recorded night) and the morning after it.
Do the one-time steps first, on any day before it.

One-time, before the night:

1. Deploy this version (see "Upgrade to a new version") with a fresh Schwab sign-in, so the token does not run out mid-night.
2. Have a Universe stored: the chains read the latest one and fetch nothing without it.
   Either wait for one evening's `universe_snapshot` or take it by hand (see "The Universe snapshot") and confirm `psql -c "SELECT snapshot_date, count(*) FROM universe_listing WHERE optionable GROUP BY 1 ORDER BY 1 DESC LIMIT 1"` shows about 5,500.
3. Set the disk alarm and note `df` (see "Disk space").
4. Check the stack's variables: `RS_INGEST_SCHWAB_CALLS_PER_MINUTE` unset or 120.

The evening (a trading day; a restart during the evening resumes, so the night survives one):

| Eastern time | Expect |
| --- | --- |
| 18:05 | `evening_sweep` and `universe_snapshot` start; `evening chains of <date>: N optionable underlyings ...` in the log |
| about 18:50 | the chains finish; `evening chains of <date>: ...` summary line; the bars start (`daily_bars: replaying the Popularity Trigger ...`) |
| by 19:00 | the last `chain_fetch.fetched_at` of the pass is before 19:00 |
| about 20:40 to 21:00 | the bars finish when about 13,000 calls are done; on the first night they may run on, and stop at 04:00 ET |
| after the bars | `the Outcomes and Track record run finished` |

Check it afterwards, in this order:

1. The chain pass: the "Read a night" queries in "Option chains": `recorded` equals the optionable count, `last_at` is before 19:00, and every underlying without a chain is a Tombstone you can read.
2. The bars: the log line `daily_bars through <date>: ... 0 left at the stop time, 0 failed`; on the first nights `left at the stop time` shows what is left for the next evening, and the seed is complete when a run reports nothing to fetch.
   `psql -c "SELECT count(DISTINCT symbol) FROM daily_bar"` is about the Universe's size, about 13,000.
3. The Track record rewrote: `psql -c "SELECT max(computed_at) FROM track_record"`.
4. The job runs: `curl -s 127.0.0.1:9090/metrics | grep cron_job_runs` shows `evening_sweep` with `outcome="success"` for the night and no `failure`.
5. Growth: compress the night's chunk and measure it (see "Disk space").

The next morning:

1. Between 07:00 and 09:30 ET the `morning_open_interest` job runs: the log line `morning chains of <date>: ...` and `psql -c "SELECT count(*) FROM option_open_interest"` rising.
2. After it ends, the "Read a night" query shows the `morning` row with `last_at` before 09:30 and every underlying recorded.
   The `<date>` is the evening's session, the one the open interest settled for.

If a pass was missed (the stack down, a dead token past the deadline), its underlyings are Tombstones and the night is not recorded; run the next evening instead.

### Logs, metrics and health

- Logs are JSON on stdout: `docker logs -f rocketstocks-v2-ingest-1` (likewise `bot` and `serve`), or Containers, Logs in Portainer.
  They belong to the container, so an upgrade starts them afresh.
  Each record carries `service` and a `correlation_id`.
- Metrics are on `127.0.0.1:9090` (ingest), `127.0.0.1:9091` (bot) and `127.0.0.1:9092` (serve).
- Health: `docker ps`, or the stack's page in Portainer.
  Ingest's check reads the loop heartbeat from its metrics, so a loop that has not ticked for 120 seconds turns it unhealthy.
  The bot's check probes its metrics port.
  Serve's check calls `/health`, which fails when the database does not answer.

### Ops pings to expect

A source pings once when it starts failing and once when it clears; repeated failures in between say nothing.
The sources are ApeWisdom, Schwab, Schwab intraday quotes, Nasdaq Trader (the listing files), the Nasdaq options list (`options.txt`), Cboe (its options directory), EDGAR and Discord.
A ping reads `<source> is failing (<reason>). See the <service> logs.` and later `<source> recovered.`.
The reason is an exception type or a count, never vendor text; the logs have the detail.

What counts as failing:

- A source failing: a connection error, a timeout, a 5xx, a 429 or a payload that is not what it should be.
- More than about 5% of a sweep's per-stock requests failing, and at least two requests.
- Never one stock: a 400 or 404 for a symbol, no data for it, or a single failed request among many pings nothing.

Which pings to expect, by cause:

- `ApeWisdom is failing ...`: the Popularity poll could not fetch the listing, or fetched it empty.
  The poll fails without a second ping; a boundary is missed until the next poll.
- `Schwab is failing ...`: quotes for an Alert's facts failed, or one of the sweep's passes failed by itself: more than about 5% of the evening's chains (a Tombstone counts, one written past its deadline too), of its bar requests, or of the morning's chains.
  The reason names each failing pass, such as `(400 of 5500 chains failed)` or `(700 of 13000 bar requests failed)`.
  The Alert still posts, with the missing facts labelled.
- `Schwab intraday quotes is failing (N of M stock quotes failed)`: a 15-minute poll; see "Intraday readings".
- `EDGAR is failing ...`: the filings lookup failed.
  The next-earnings date, which is estimated from EDGAR, is then missing from the Alert and labelled so.
- `Nasdaq Trader is failing ...`, `Nasdaq options list is failing ...` and `Cboe is failing ...`: the Universe snapshot could not use the listing files, `options.txt` or the Cboe directory.
  See "The Universe snapshot" for what the night then uses.
- `Discord is failing ...`: the bot's sends or history reads failed for a reason other than one Alert (a rejected post is one Alert).
  An Alert refused by its channel, or a history the bot may not read, is not this: see the `Alert channel` and `may or may not have posted` pings.
  Undelivered Alerts stay queued and the sweep retries them; one older than an hour when Discord returns is recorded as stale and not posted.
- `Volume surge ranking is failing ...`: hits could not be ranked, because fewer than 7 of the 30 days before them count, or no replayed day holds a hit.
  They are stored with no strength, so none posts an Alert.
  `Volume surge ranking recovered.` follows when later hits are ranked; see "Volume surge".
- `Ingest job <name> is failing (<type>)` and `Ingest job <name> recovered.`: a job failed for a reason that is not a source, such as the database being down or a bug.
  It pings on its first failure, not after several, and once when the job next succeeds.
- `Serve database is failing (<type>)` and `Serve database recovered.`: serve's health check could not reach the database, then could again.
- `Schwab token is dead ...` and `Schwab token renewed ...`: see "Schwab sign-in" and the token-expiry rehearsal.
  A dead token, or no token stored, has these pings only; it does not also send `Schwab is failing`.
- `No usable Alert channel: ...`: none is chosen, or the chosen one is deleted or missing a permission, which the ping names; see "The Alert channel".
  `The Alert channel is usable: ...` follows once it is put right.
- `Alert #<id> ... failed to post after N attempts ...`: the procedure above.
  It is sent only when Discord is not already reported failing.
- `Alert #<id> ... may or may not have posted ...`: the history check above could not be read.
- `The Report for Alert #<id> <stock> was given up: ...`: see "A given-up Report".
- `Paper fill #<id> <stock> was not posted: ...`: the bot tried 5 times, or could not read the channel's history for an hour.
  The trade itself is filled.
  Check the bot's permissions in the paper trading channel (see "The paper trading channel").
- `Paper trading: <stock> has been on hold since <day> ...`: see "Splits and holds".
- `The bot may not attach files, so Alerts, replies and Reports post without their graphs. ...`: give the bot's role the Attach Files permission (see "Discord permissions and role pings").
- The evening sweep or the morning pass failing for a reason that is not Schwab (`Ingest job evening_sweep is failing ...`, `Ingest job morning_open_interest is failing ...`).
  When the Outcomes stage is what failed, the stored Track record stays as it was until the next successful run.
  A few bar symbols failing fails the run without a ping of its own, because one stock never pings.
- `Alert #<id> <stock> <trigger> posted without its role ping: the role mapped to <trigger> ... no longer exists`: see "Discord permissions and role pings".
  It is sent once per missing role, not once per Alert, so a deleted role does not ping for every Alert until it is mapped again.

- `A member's /feedback could not be sent to you as a DM ...`: check `RS_BOT_ADMIN_USER_ID`, and that you accept DMs from members of the server.
  The member was given their text back; it is not in the ping or the logs.

One cause sends one ping: a source failure that also fails its job does not send a job ping on top.

Health is remembered in process only.
After an ingest or bot restart, a source that is still failing pings once more when the next request fails, and one that recovered while the service was down says nothing.

## What to back up and how to restore

Backups, disk monitoring and host health are the operator's job, done with your own tools.
This section says what is irreplaceable and how to bring it back.

### What is irreplaceable

Everything lives in the one Postgres database `rocketstocks` in the `timescaledb` service.
These kinds of data cannot be fetched again:

- Popularity snapshots (`popularity_snapshot`): ApeWisdom serves only the current reading, so a missed poll is gone for good.
- The `/report` usage record (`report_use`): who used it and when.
- Paper trading (`paper_fill`, `paper_split`, `paper_close`, `paper_hold`, `paper_trade_request`, `paper_notice` and `paper_view`): the fills, splits and closed positions are the only record of every account, so losing them loses what each player holds; the requests include the trades still waiting for the open, the notices what each player was told, and the views who opened positions or the Leaderboard.
- User state such as settings and roles.
  These are written by the bot and live in the same database.
- Intraday readings (`intraday_reading` and `intraday_poll`): the backfill can fill price and volume from Schwab's five-minute bars for only about 260 days, and not the record of a poll, so older readings are gone for good.
- Universe snapshots (`universe_snapshot` and `universe_listing`): the listing files serve only the current day, so a missed night cannot be rebuilt.
- Nightly earnings snapshots (`earnings_snapshot` rows with origin `nightly`): they record what Nasdaq's calendar said on each date, which cannot be fetched again; earnings is paused, so no new ones are written.
- Option chains (`option_contract`, the morning's `option_open_interest` and the `chain_fetch` records beside them): Schwab serves only the current chain, so a missed night is gone.
  They are by far the largest tables; see "Disk space" before sizing a backup.

Daily bars are repaired automatically (the seed from 1990 is one evening or two of calls), and Baselines, Track records and Reports are rebuilt at will.
Back up the whole database anyway; it is the simplest way to be sure neither is missed, and it keeps the history of posted Alerts too.

A dump also contains the Schwab refresh token (`schwab_tokens`).
Store backups as you would a credential.
Losing the token costs only one `/setup schwab`.
The database does not hold the stack's variables; keep your copy of them too.

### How to back up

Use whichever of these fits your host, and store the result off the VM.

- A logical dump, taken while the stack runs:
  ```
  docker exec rocketstocks-v2-timescaledb-1 pg_dump -U postgres -d rocketstocks -Fc > rocketstocks.dump
  ```
  `pg_dump` prints a warning about circular foreign keys on `continuous_agg`; it is expected.
  Check the file before relying on it: an empty file means the dump failed, even when nothing on screen said so.
  ```
  ls -l rocketstocks.dump
  docker exec -i rocketstocks-v2-timescaledb-1 pg_restore --list < rocketstocks.dump | tail -1
  ```
  The size is far from zero and `pg_restore` prints the dump's last entry, not an error.
- A block-level, crash-consistent snapshot of the VM disk or the `timescale_data` volume.
  Postgres replays its write-ahead log when it starts from such a snapshot.

Keep the files out of the repo.
They are vendor data and never get committed.

### Restore from a dump

The dump goes into a fresh, empty database.
On a new host, first make the stack as in "First deploy" with the release the dump was taken on.

1. Stop the services that write; the database stays up:
   ```
   docker stop rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1
   ```
2. Check the dump, before anything is deleted.
   A dump loads only into the Timescale version that took it, not into a newer one.
   The image carries earlier versions too, so step 3 creates the extension at the dump's version and updates it afterwards.
   The Postgres major version must match.
   These commands read the whole dump, then its Timescale version, and look for that version in the image:
   ```
   docker exec -i rocketstocks-v2-timescaledb-1 pg_restore -f - < rocketstocks.dump > /dev/null && echo "the dump reads to its end"
   ts="$(docker exec -i rocketstocks-v2-timescaledb-1 pg_restore --data-only --table=metadata -f - < rocketstocks.dump | awk '$1 == "timescaledb_version" {print $2}')"
   psql -X -At -c "SELECT version FROM pg_available_extension_versions WHERE name = 'timescaledb' AND version = '$ts'"
   ```
   It must print `the dump reads to its end` and then a version number.
   If either is missing, stop here: nothing has been deleted.
   Either the dump cannot be read, or this image cannot load it and you need a release with a newer `timescaledb` image.
3. In the same shell, replace the database, put Timescale into restore mode, load the dump, leave restore mode and update the extension to the image's version.
   `dropdb` deletes the existing database, so be sure that is what you want.
   `-T template0` makes the new database without an extension: the default template still has the version the volume was first made with.
   Each statement runs in its own session, as shown.
   ```
   docker exec rocketstocks-v2-timescaledb-1 dropdb -U postgres --force rocketstocks
   docker exec rocketstocks-v2-timescaledb-1 createdb -U postgres -T template0 rocketstocks
   psql -X -At -c "CREATE EXTENSION timescaledb VERSION '$ts'"
   psql -X -At -c "SELECT timescaledb_pre_restore()"
   docker exec -i rocketstocks-v2-timescaledb-1 pg_restore -U postgres -d rocketstocks --no-owner --no-privileges < rocketstocks.dump
   psql -X -At -c "SELECT timescaledb_post_restore()"
   psql -X -c "ALTER EXTENSION timescaledb UPDATE"
   psql -c "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'"
   ```
   Read the `pg_restore` output: a clean restore prints nothing and exits 0.
   `extversion` must equal the version in the `timescaledb` image tag.
   A notice that the version is already installed means there was nothing to update.
   Now verify the restore (see "Verify a restore"), before step 4 runs `migrate`.
4. Run the deployed version's migrate step again, then check the schema.
   The dump leaves out role grants (`--no-privileges`), so the step reapplies them and the per-service roles' passwords from the stack's variables.
   If the dump is from an older release, it also upgrades the schema to head.
   ```
   docker start -a rocketstocks-v2-migrate-1
   rs_run migrate "$(rs_image)" python -m rs_migrate current
   rs_run migrate "$(rs_image)" python -m rs_migrate check
   ```
   `current` must print the head revision and `check` must report no drift.
5. Start the services and watch them come up healthy on the restored data:
   ```
   docker start rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1
   docker ps
   ```
6. Account for the gap between the backup and now.
   Popularity snapshots from that window are lost for good.
   Daily bars repair themselves on the next runs.
   If the restored token is older than seven days, run `/setup schwab`.

### Restore from a volume snapshot

1. Stop all four running containers:
   ```
   docker stop rocketstocks-v2-ingest-1 rocketstocks-v2-bot-1 rocketstocks-v2-serve-1 rocketstocks-v2-timescaledb-1
   ```
   Do not use "Stop this stack" here: it removes the containers.
   Then restore the snapshot to the volume, with your own tools, and only after that start the database alone:
   ```
   docker start rocketstocks-v2-timescaledb-1
   ```
2. Confirm `database system is ready to accept connections` in `docker logs rocketstocks-v2-timescaledb-1`.
3. Run the migrate step and the `current` and `check` commands from "Restore from a dump", step 4, then start the services as in its step 5.

### Verify a restore

Compare per-table row counts against counts recorded when the backup was taken, with the `counts` function of "Conventions".
Count the restored rows straight after the load, before `migrate` runs and before the services start: `migrate` can add, drop or rename tables, and the services write new rows.

For a backup taken with ingest and the bot stopped, record the counts once, at backup time:
```
counts > counts-backup.txt
```
After the restore, each count must be the same:
```
counts > counts-restored.txt
diff counts-backup.txt counts-restored.txt; wc -l < counts-restored.txt
```
It passes when it prints only a number, the tables counted, and that number is not 0.

For a backup taken while they run, as in "Upgrade to a new version", record the counts just before and just after it, as `counts-before.txt` and `counts-after.txt`.
After the restore, each count must fall between those two:
```
counts > counts-restored.txt
paste -d'|' counts-before.txt counts-restored.txt counts-after.txt | awk -F'|' '$1 != $3 || $1 != $5 || ($4 < $2 && $4 < $6) || ($4 > $2 && $4 > $6)'; wc -l < counts-restored.txt
```
It passes when it prints only a number, the tables counted, and that number is not 0.
A line above the number reads `table|before|table|restored|table|after`: that count is outside the two, or the three files do not list the same table there.
A table that one file lacks puts the lines after it out of step, so they are printed too.

Also check the newest data is where it should be:
```
psql -c "SELECT max(polled_at) FROM popularity_snapshot"
```
