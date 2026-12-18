# Spec: Milestone 3: John's research through the API

Kind: Spec
Map: none
Ref: none

Status: draft until Milestone 2 is in use (vision process rule). `docs/vision.md` is the authority; this spec holds only what a builder cannot decide alone, and is rewritten in place when reality differs.

## Problem statement
Everything Milestone 2 collects (Popularity, the Universe, daily bars, chains, open interest, earnings) is only readable with psql on the VM, so John's research agent, his scripts and other apps can't use it.

## Solution
A read-only HTTP API, `serve`, on the home network or VPN. One bearer key lets any caller read any stock's collected data as JSON, with each value's As-of time and every gap labelled.

## User stories
1. As John's research agent, I want to pull a stock's Popularity, bars, chains, open interest and earnings over HTTP, so that I can build an analysis of a stock John picks.
2. As John's script or another app, I want the same reads with one documented contract, so that I need no database access.
3. As the operator, I want serve to be one more compose service with its own key and read-only role, so that a leak or crash can't touch Schwab tokens, judgments or collection.

## Implementation decisions
- New member `services/serve` (`rs_serve`), built fresh in today's conventions (`rs_observability`'s logs, metrics and health; the glossary; no plan citations), with correlation IDs and clean 500s that keep them. Tag `v2-foundation-archive-2026-10` is a reference only; its key table, provisioning and stream-bar route are not brought back.
- Auth: one static key (`RS_SERVE_API_KEY`) sent as `Authorization: Bearer`, compared in constant time; missing or wrong keys get the same 401. Every route needs it, `/docs` and the OpenAPI schema included, except an unauthenticated health route for compose.
- Network: compose publishes serve's port on an operator-set bind address (`RS_SERVE_BIND`, default `127.0.0.1`), for the LAN or Tailscale interface. No TLS proxy and no rate limits.
- Database role `rs_serve`: `SELECT` on the collected tables only (popularity_snapshot, universe_snapshot, universe_listing, daily_bar, chain_fetch, option_contract, option_open_interest, earnings_snapshot), never alerts, candidates, Outcomes, Track records or Schwab tables. `roles.py` grants it; no schema change.
- Reads are new `rs_query` functions returning frozen models; serve only maps them to JSON. serve never calls a vendor and never imports ingest or bot (import-linter contract).
- Routes, all `GET` under `/v1`, one stock (or one date) per call, with no paging and no bulk export:
  - Popularity snapshots for a ticker over a time range.
  - The Universe listings of one snapshot date, with the snapshot's As-of and its carried-optionable flag.
  - Daily bars for a symbol over a date range, with the adjusted flag.
  - One underlying's chain for one session: the evening fetch record and its contracts.
  - One underlying's morning open interest for the session it settled, with that pass's fetch record.
  - A ticker's earnings rows from one snapshot date.
  - An omitted date means the latest stored one.
- Envelope: `data` plus `meta` with an `as_of` (the newest `fetched_at` or the snapshot As-of) and the resolved dates. Times are UTC ISO 8601, sessions are ISO dates, ticker case is normalised, and class shares are spelled as the Universe spells them (`BRK.B`).
- Labelled gaps: a Tombstone returns 200 with its status and attempts and no contracts. A key with no record at all (never swept, unknown ticker, no snapshot on that date) returns 404 with the reason. Nothing is ever filled with zero.
- Earnings serves only stored snapshots, with no EDGAR estimate computed. If Nasdaq stays blocked it returns 404 "no earnings snapshot", and `docs/operations.md` says so.
- `docs/operations.md` gains a serve section: setting the key and the bind address, rotating the key, and confirming the API is unreachable from outside the network.

## Testing decisions
- Main seam: the HTTP routes, called through httpx's ASGI transport on the real app over a real migrated TimescaleDB (`rs_persistence.testing`), with rows seeded through the repositories. The archived `rs_serve` tests are the prior art.
- Each route gets: the happy read, the latest-date default, a 404 with its reason, the 401 (missing and wrong key), and for chains a Tombstone shape with no contracts.
- The second seam is the existing role grants: `rs_migrate`'s role tests prove `rs_serve` can read the collected tables and is refused on alerts and `schwab_tokens`.
- Gates as always: ruff, mypy, import-linter, the clock gate, alembic check, and CI's compose build.

## Out of scope
Alerts, Outcomes and Track records; MCP; writes of any kind; public ingress, TLS and rate limits; per-caller keys; paging, bulk or Parquet exports; EDGAR estimates and other derived values; fetching untracked data on request; intraday quotes.

## Done
John's research agent, working from its own instructions and the OpenAPI docs, builds an analysis of a stock he picks from data pulled through the API on portainer. serve is unreachable from outside the home network or VPN. CI is green.
