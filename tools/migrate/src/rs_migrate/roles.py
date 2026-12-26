"""Per-service database roles: created and granted by migrate, after `upgrade`.

Migrate is the only superuser path. Every other service connects as its own
least-privilege role, so a compromise of the internet-facing one (bot) cannot
read the Schwab refresh token.

GRANTS is the single source of truth: one entry per table, naming what each
service may do. A table with no entry fails the test suite, so adding a table
forces a decision. `apply_roles` revokes everything and re-grants from GRANTS in
one transaction, so it is idempotent and also removes stale privileges. It also
drops the roles in RETIRED_SERVICES wherever they still exist.
"""

import logging
import re
from collections.abc import Mapping

import psycopg
from psycopg import sql
from sqlalchemy.engine import make_url

logger = logging.getLogger(__name__)

SERVICES = ("ingest", "bot", "serve")
# Roles an earlier release created and nothing connects as any more. Each upgrade
# drops them where they exist; a deploy that never had them is unaffected.
RETIRED_SERVICES = ("mcp", "research")
ROLE_PREFIX = "rs_"

# Compose interpolates these passwords into DSNs unencoded, so reject characters
# that would silently break the URL instead of encoding them.
_URL_SAFE_PASSWORD = re.compile(r"[A-Za-z0-9._~-]{16,}")

_SELECT = ("SELECT",)
_SELECT_INSERT = ("SELECT", "INSERT")

# table -> service -> privileges (GRANT syntax, so column lists are allowed).
# `{}` means no service has access (migrate only). serve is read-only: it reads the
# collected data and never judgments (Alerts, Outcomes, Track records) or Schwab tables.
GRANTS: dict[str, dict[str, tuple[str, ...]]] = {
    "alerts": {
        "ingest": _SELECT_INSERT,
        "bot": (
            "SELECT",
            "UPDATE (delivery, sending_at, posted_at, message_id, thread_id, post_attempts, channel_id)",
        ),
    },
    # Written once by ingest and never changed.
    "candidate": {
        "ingest": _SELECT_INSERT,
    },
    # Inserted by the bars job, which deletes a symbol's bars to replace them when a split makes them stale.
    "daily_bar": {
        "ingest": ("SELECT", "INSERT", "DELETE"),
        "bot": _SELECT,
        "serve": _SELECT,
    },
    # Written whole per underlying by the chain passes (a record and its contracts, never changed); the bot's
    # Report reads them.
    "chain_fetch": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    "option_contract": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    "option_open_interest": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    # Written by the intraday job every 15 minutes and never changed.
    "intraday_reading": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    "intraday_poll": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    # The intraday backfill's record of each stock.
    "intraday_backfill": {
        "ingest": ("SELECT", "INSERT", "UPDATE"),
    },
    # One row through which the daemon and the backfill space their Schwab calls.
    "schwab_budget": {
        "ingest": ("SELECT", "INSERT", "UPDATE"),
    },
    "bar_request": {
        "ingest": ("SELECT", "INSERT", "UPDATE"),
    },
    # Written by the nightly snapshot and the backfill; ingest's Catalyst lookup reads it, and the bot a Report's next earnings.
    "earnings_snapshot": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    "popularity_snapshot": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    # callback_url carries a single-use OAuth code: the bot writes it and only
    # ingest consumes it; no other role has any grant on this table.
    "schwab_auth_request": {
        "ingest": ("SELECT", "UPDATE"),
        "bot": ("SELECT", "INSERT", "UPDATE (state, callback_url)"),
    },
    "schwab_tokens": {
        "ingest": ("SELECT", "INSERT", "UPDATE"),
    },
    # Which expiry DMs went out for which token issue; no secret in it.
    "schwab_token_notice": {
        "bot": _SELECT_INSERT,
    },
    # Rewritten whole for a Trigger version by the nightly job (delete, insert) and read by the rest.
    "outcome": {
        "ingest": ("SELECT", "INSERT", "DELETE"),
        "bot": _SELECT,
    },
    # Upserted per horizon by the nightly job; the bot shows it beside an Alert.
    "track_record": {
        "ingest": ("SELECT", "INSERT", "UPDATE"),
        "bot": _SELECT,
    },
    # The bot queues a Report when it records an Alert as posted, then delivers it.
    "report_delivery": {
        "bot": (
            "SELECT",
            "INSERT",
            "UPDATE (delivery, sending_at, posted_at, message_id, post_attempts)",
        ),
    },
    # Which server role an Alert pings per Trigger; the bot's /setup roles writes it.
    "trigger_role": {
        "bot": ("SELECT", "INSERT", "UPDATE", "DELETE"),
    },
    # What each Trigger posts; the bot's /setup posting writes it and ingest's Trigger jobs read it.
    "trigger_posting": {
        "ingest": _SELECT,
        "bot": ("SELECT", "INSERT", "UPDATE"),
    },
    # One row per Report `/report` showed; a share changes only that flag.
    "report_use": {
        "bot": ("SELECT", "INSERT", "UPDATE (shared)"),
    },
    # Stored whole each evening by ingest and never changed; the bot's Report reads it.
    "universe_snapshot": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    "universe_listing": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
        "serve": _SELECT,
    },
    "unpriced_symbol": {
        "ingest": ("SELECT", "INSERT", "UPDATE", "DELETE"),
    },
    # A trade the bot asks for and ingest settles or lets wait; the bot can only cancel one.
    "paper_trade_request": {
        "ingest": ("SELECT", "UPDATE"),
        "bot": ("SELECT", "INSERT", "UPDATE (state, settled_at)"),
    },
    # The record accounts are worked out from: only ingest writes it. The bot posts each fill
    # and marks its delivery.
    "paper_fill": {
        "ingest": _SELECT_INSERT,
        "bot": (
            "SELECT",
            "UPDATE (delivery, sending_at, posted_at, message_id, post_attempts, channel_id, post_text)",
        ),
    },
    # Positions closed because their stock left the listings, part of the record accounts are
    # worked out from: only ingest writes it.
    "paper_close": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
    },
    # Splits, part of the record accounts are worked out from: only ingest writes them.
    "paper_split": {
        "ingest": _SELECT_INSERT,
        "bot": _SELECT,
    },
    # Stocks on hold while a split is suspected: ingest raises and releases them.
    "paper_hold": {
        "ingest": ("SELECT", "INSERT", "UPDATE"),
        "bot": _SELECT,
    },
    # What happened to an account without the player asking: only ingest writes it. The bot
    # sends each as a direct message and marks its delivery.
    "paper_notice": {
        "ingest": _SELECT_INSERT,
        "bot": (
            "SELECT",
            "UPDATE (delivery, sending_at, posted_at, message_id, post_attempts, post_text)",
        ),
    },
    # Which channel each kind of post goes to; the bot's /setup channels writes it.
    "channel_setting": {
        "bot": ("SELECT", "INSERT", "UPDATE", "DELETE"),
    },
    # One row per opening of positions or the Leaderboard.
    "paper_view": {
        "bot": _SELECT_INSERT,
    },
}

# view -> service -> privileges. schwab_token_issue exposes only when the token was
# issued, so the bot can time its expiry notices without ever reading schwab_tokens.
VIEW_GRANTS: dict[str, dict[str, tuple[str, ...]]] = {
    "schwab_token_issue": {"bot": _SELECT},
}


class RolesConfigError(Exception):
    """Role passwords are missing or unusable; the message names the variables."""


def password_var(service: str) -> str:
    return f"RS_DB_PASSWORD_{service.upper()}"


def read_passwords(environ: Mapping[str, str]) -> dict[str, str]:
    """Every service's password from the environment, or RolesConfigError."""
    missing = [password_var(s) for s in SERVICES if not environ.get(password_var(s))]
    if missing:
        raise RolesConfigError(f"missing role password variable(s): {', '.join(missing)}")
    passwords = {s: environ[password_var(s)] for s in SERVICES}
    weak = [password_var(s) for s, p in passwords.items() if not _URL_SAFE_PASSWORD.fullmatch(p)]
    if weak:
        raise RolesConfigError(
            f"{', '.join(weak)} must be at least 16 characters of A-Z a-z 0-9 . _ ~ - "
            "(compose puts them in DSNs unencoded); generate one with `openssl rand -hex 24`"
        )
    return passwords


def role_name(service: str, prefix: str = ROLE_PREFIX) -> str:
    return f"{prefix}{service}"


def apply_roles(
    admin_url: str, passwords: Mapping[str, str], *, prefix: str = ROLE_PREFIX
) -> list[str]:
    """Create or update every service role and its grants; returns the role names.

    `admin_url` is the superuser SQLAlchemy DSN (the same RS_DB_URL migrate uses).
    `prefix` exists so tests can use throwaway names: roles are cluster-global and
    concurrent GRANTs on the same role race.
    """
    conninfo = make_url(admin_url).set(drivername="postgresql").render_as_string(False)
    roles = {service: role_name(service, prefix) for service in SERVICES}
    with psycopg.connect(conninfo) as conn:  # one transaction: all or nothing
        for service, role in roles.items():
            _ensure_role(conn, role, passwords[service])
            _grant(conn, role, service)
        for service in RETIRED_SERVICES:
            _drop_role(conn, role_name(service, prefix))
    logger.info("database roles applied: %s", ", ".join(roles.values()))
    return list(roles.values())


def _drop_role(conn: psycopg.Connection, role: str) -> None:
    """Remove a retired role and everything it was granted; a no-op where it is absent.

    DROP OWNED BY revokes the role's privileges in this database, which DROP ROLE
    refuses to leave behind. A role holding privileges in another database of the
    cluster still fails the drop, loudly, rather than being half removed.
    """
    if not conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
        return
    name = sql.Identifier(role)
    conn.execute(sql.SQL("DROP OWNED BY {}").format(name))
    conn.execute(sql.SQL("DROP ROLE {}").format(name))
    logger.info("retired database role dropped: %s", role)


def _ensure_role(conn: psycopg.Connection, role: str, password: str) -> None:
    name = sql.Identifier(role)
    exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
    verb = "ALTER" if exists else "CREATE"
    conn.execute(
        sql.SQL(
            "{verb} ROLE {name} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION"
        ).format(verb=sql.SQL(verb), name=name)
    )
    # Store a SCRAM verifier, never the plaintext: DDL cannot take bind
    # parameters, and plaintext in the statement would reach server logs.
    verifier = conn.pgconn.encrypt_password(password.encode(), role.encode(), b"scram-sha-256")
    conn.execute(
        sql.SQL("ALTER ROLE {name} PASSWORD {v}").format(
            name=name, v=sql.Literal(verifier.decode())
        )
    )


def _grant(conn: psycopg.Connection, role: str, service: str) -> None:
    name = sql.Identifier(role)
    conn.execute(sql.SQL("REVOKE ALL ON ALL TABLES IN SCHEMA public FROM {}").format(name))
    conn.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(name))
    for table, by_service in (GRANTS | VIEW_GRANTS).items():
        privileges = by_service.get(service)
        if privileges:
            conn.execute(
                sql.SQL("GRANT {privileges} ON TABLE {table} TO {name}").format(
                    privileges=sql.SQL(", ").join(sql.SQL(p) for p in privileges),
                    table=sql.Identifier(table),
                    name=name,
                )
            )
