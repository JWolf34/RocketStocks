# ruff: noqa: F811 - fixture params named after the imported migrated_db_url
# fixture are how pytest injects it, not redefinitions (test_cli idiom).

import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import psycopg
import pytest
from psycopg import errors
from sqlalchemy import select
from sqlalchemy.engine import make_url

from rs_domain import (
    Alert,
    AuthRequestState,
    BackfillStatus,
    IntradayBackfill,
    IntradayPoll,
    IntradayReading,
    PaperFill,
    PopularityOrigin,
    PopularitySnapshot,
    ReadingOrigin,
    StoredDailyBar,
    TrackRecord,
    TradeSide,
    TradeState,
)
from rs_migrate.__main__ import main
from rs_migrate.roles import (
    GRANTS,
    RETIRED_SERVICES,
    SERVICES,
    VIEW_GRANTS,
    RolesConfigError,
    apply_roles,
    password_var,
    read_passwords,
    role_name,
)
from rs_persistence import (
    NOTIFY_CHANNEL,
    AlertRepository,
    AuthRequestRepository,
    Base,
    DailyBarRepository,
    IntradayRepository,
    PaperTradeRepository,
    PopularityRepository,
    ReportDeliveryRepository,
    ReportUseRepository,
    SchwabBudget,
    SchwabTokenStore,
    TokenNoticeRepository,
    TrackRecordRepository,
    TrackRecordRow,
    TriggerRoleRepository,
    build_engine,
    build_session_factory,
)
from rs_persistence.testing import migrated_db_url  # noqa: F401
from rs_query import (
    announcements,
    chain,
    daily_bars,
    daily_bars_as_of,
    evening_sessions,
    latest_reading,
    latest_track_records,
    polled_on_day,
    popularity_begins,
    readings_begin,
    search_universe,
    settled_open_interest_as_of,
    stock_outcomes,
    universe_header,
)

NOW = datetime(2026, 7, 6, 14, 0, tzinfo=UTC)
TABLE_PRIVILEGES = ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER")


def _conninfo(url: str, role: str | None = None, password: str | None = None) -> str:
    parsed = make_url(url).set(drivername="postgresql")
    if role is not None:
        parsed = parsed.set(username=role, password=password)
    return parsed.render_as_string(False)


class Roles:
    """The service roles applied to a migrated database under throwaway names."""

    def __init__(self, admin_url: str, prefix: str) -> None:
        self.admin_url = admin_url
        self.prefix = prefix
        self.passwords = {s: f"pw-{s}-{uuid.uuid4().hex}" for s in SERVICES}

    def apply(self) -> None:
        apply_roles(self.admin_url, self.passwords, prefix=self.prefix)

    def name(self, service: str) -> str:
        return role_name(service, self.prefix)

    def url(self, service: str, driver: str = "postgresql+psycopg") -> str:
        return (
            make_url(self.admin_url)
            .set(drivername=driver, username=self.name(service), password=self.passwords[service])
            .render_as_string(False)
        )

    def connect(self, service: str) -> psycopg.Connection:
        return psycopg.connect(_conninfo(self.url(service)), autocommit=True)

    def admin(self) -> psycopg.Connection:
        return psycopg.connect(_conninfo(self.admin_url), autocommit=True)


def _clear_data(r: Roles) -> None:
    with r.admin() as conn:
        conn.execute(
            "TRUNCATE alerts, candidate, outcome, track_record, popularity_snapshot, daily_bar, schwab_auth_request,"
            " schwab_tokens, schwab_token_notice, trigger_role, trigger_posting, report_delivery, report_use,"
            " intraday_reading, intraday_poll, intraday_backfill, schwab_budget, paper_fill, paper_trade_request,"
            " channel_setting, paper_notice, paper_close, paper_split, paper_hold"
            " RESTART IDENTITY"
        )


@pytest.fixture
def roles(migrated_db_url) -> Iterator[Roles]:
    # Roles are cluster-global and the test cluster is shared, so every test gets
    # its own names; the grants live in this test's throwaway database.
    r = Roles(migrated_db_url, f"rs_t{uuid.uuid4().hex[:8]}_")
    r.apply()
    _clear_data(r)
    yield r
    _clear_data(r)
    with r.admin() as conn:
        for service in SERVICES:
            conn.execute(f'DROP OWNED BY "{r.name(service)}"')
            conn.execute(f'DROP ROLE "{r.name(service)}"')


def _denied(conn: psycopg.Connection, statement: str) -> None:
    with pytest.raises(errors.InsufficientPrivilege):
        conn.execute(statement)


# --- the grants table -------------------------------------------------------


def test_every_orm_table_has_a_grant_decision():
    tables = set(Base.metadata.tables)
    undecided = sorted(tables - GRANTS.keys())
    assert not undecided, (
        f"table(s) {undecided} have no entry in rs_migrate.roles.GRANTS: decide which "
        "services may read or write each (an empty dict means migrate only)"
    )
    stale = sorted(GRANTS.keys() - tables)
    assert not stale, f"GRANTS names table(s) {stale} that are not in the ORM metadata"


def test_every_migrated_table_has_a_grant_decision(roles):
    with roles.admin() as conn:
        migrated = {
            name
            for (name,) in conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
                " AND tablename <> 'alembic_version'"
            )
        }
    undecided = sorted(migrated - GRANTS.keys())
    assert not undecided, (
        f"migrated table(s) {undecided} have no entry in rs_migrate.roles.GRANTS"
    )


def test_every_migrated_view_has_a_grant_decision(roles):
    with roles.admin() as conn:
        views = {
            name for (name,) in conn.execute("SELECT viewname FROM pg_views WHERE schemaname = 'public'")
        }
    assert views == VIEW_GRANTS.keys()


def test_grants_only_name_known_services():
    for table, by_service in (GRANTS | VIEW_GRANTS).items():
        assert set(by_service) <= set(SERVICES), f"{table} grants an unknown service"


def test_applied_privileges_match_the_grants_table(roles):
    with roles.admin() as conn:
        for table, by_service in GRANTS.items():
            columns = [
                c
                for (c,) in conn.execute(
                    "SELECT column_name FROM information_schema.columns"
                    " WHERE table_schema = 'public' AND table_name = %s",
                    (table,),
                )
            ]
            for service in SERVICES:
                role = roles.name(service)
                declared = by_service.get(service, ())
                table_level = {p for p in declared if "(" not in p}
                column_update = {
                    c.strip()
                    for p in declared
                    if p.startswith("UPDATE (")
                    for c in p[len("UPDATE (") : -1].split(",")
                }
                for privilege in TABLE_PRIVILEGES:
                    (has,) = conn.execute(
                        "SELECT has_table_privilege(%s, %s, %s)", (role, table, privilege)
                    ).fetchone()
                    assert has == (privilege in table_level), f"{role} {privilege} on {table}"
                for column in columns:
                    (has,) = conn.execute(
                        "SELECT has_column_privilege(%s, %s, %s, 'UPDATE')",
                        (role, table, column),
                    ).fetchone()
                    expected = "UPDATE" in table_level or column in column_update
                    assert has == expected, f"{role} UPDATE on {table}.{column}"


# --- acceptance: denied where it matters ------------------------------------


def test_only_ingest_reads_schwab_tokens(roles):
    with roles.connect("bot") as conn:
        _denied(conn, "SELECT * FROM schwab_tokens")
        _denied(conn, "SELECT token_data FROM schwab_tokens")
        _denied(conn, "INSERT INTO schwab_tokens (id, token_data) VALUES (1, '{}')")


def test_bot_reads_token_age_but_never_the_token(roles):
    with roles.admin() as conn:
        conn.execute(
            "INSERT INTO schwab_tokens (id, token_data) VALUES"
            " (1, '{\"creation_timestamp\": 1760443200, \"token\": {\"refresh_token\": \"secret\"}}')"
        )
    with roles.connect("bot") as conn:
        cursor = conn.execute("SELECT * FROM schwab_token_issue")
        assert [c.name for c in cursor.description] == ["issued_at"]
        assert cursor.fetchone() == (datetime(2025, 10, 14, 12, 0, tzinfo=UTC),)
        _denied(conn, "SELECT * FROM schwab_tokens")
        _denied(conn, "SELECT token_data FROM schwab_tokens")
        (can_write,) = conn.execute(
            "SELECT has_table_privilege(current_user, 'schwab_token_issue', 'INSERT, UPDATE, DELETE')"
        ).fetchone()
        assert can_write is False


def test_only_the_bot_reads_token_age(roles):
    with roles.connect("ingest") as conn:
        _denied(conn, "SELECT * FROM schwab_token_issue")


def test_bot_records_notices_but_cannot_rewrite_them(roles):
    with roles.connect("bot") as conn:
        conn.execute("INSERT INTO schwab_token_notice (issued_at, threshold_hours) VALUES (now(), 24)")
        conn.execute("SELECT * FROM schwab_token_notice")
        _denied(conn, "UPDATE schwab_token_notice SET threshold_hours = 6")
        _denied(conn, "DELETE FROM schwab_token_notice")


def test_bot_maps_triggers_to_roles_and_nobody_else_touches_them(roles):
    with roles.connect("bot") as conn:
        conn.execute("INSERT INTO trigger_role (trigger, role_id) VALUES ('popularity_surge', 1)")
        conn.execute("UPDATE trigger_role SET role_id = 2")
        conn.execute("SELECT * FROM trigger_role")
        conn.execute("DELETE FROM trigger_role")
    with roles.connect("ingest") as conn:
        _denied(conn, "SELECT * FROM trigger_role")
        _denied(conn, "INSERT INTO trigger_role (trigger, role_id) VALUES ('t', 1)")


def test_bot_writes_the_posting_choices_and_ingest_only_reads_them(roles):
    with roles.connect("bot") as conn:
        conn.execute("INSERT INTO trigger_posting (trigger, choice) VALUES ('volume_surge', 'on')")
        conn.execute("UPDATE trigger_posting SET choice = 'off'")
        conn.execute("SELECT * FROM trigger_posting")
        _denied(conn, "DELETE FROM trigger_posting")
    with roles.connect("ingest") as conn:
        assert conn.execute("SELECT choice FROM trigger_posting").fetchall() == [("off",)]
        _denied(conn, "INSERT INTO trigger_posting (trigger, choice) VALUES ('popularity_surge', 'on')")
        _denied(conn, "UPDATE trigger_posting SET choice = 'on'")
        _denied(conn, "DELETE FROM trigger_posting")
    with roles.connect("serve") as conn:
        _denied(conn, "SELECT * FROM trigger_posting")


def test_bot_records_report_uses_and_can_change_only_whether_they_were_shared(roles):
    with roles.connect("bot") as conn:
        conn.execute("INSERT INTO report_use (discord_user_id, used_at) VALUES (1, now())")
        conn.execute("UPDATE report_use SET shared = true")
        assert conn.execute("SELECT discord_user_id, shared FROM report_use").fetchall() == [(1, True)]
        _denied(conn, "UPDATE report_use SET discord_user_id = 2")
        _denied(conn, "DELETE FROM report_use")
    for service in ("ingest", "serve"):
        with roles.connect(service) as conn:
            _denied(conn, "SELECT * FROM report_use")
            _denied(conn, "INSERT INTO report_use (discord_user_id, used_at) VALUES (1, now())")


def test_bot_records_paper_views_and_cannot_change_them(roles):
    with roles.connect("bot") as conn:
        conn.execute("INSERT INTO paper_view (discord_user_id, viewed_at, view) VALUES (1, now(), 'positions')")
        assert conn.execute("SELECT discord_user_id FROM paper_view").fetchall() == [(1,)]
        _denied(conn, "UPDATE paper_view SET discord_user_id = 2")
        _denied(conn, "DELETE FROM paper_view")
    for service in ("ingest", "serve"):
        with roles.connect(service) as conn:
            _denied(conn, "SELECT * FROM paper_view")


def test_bot_asks_for_paper_trades_but_cannot_write_a_fill(roles):
    with roles.connect("bot") as conn:
        conn.execute(
            "INSERT INTO paper_trade_request (player_id, requested_at, symbol, side, shares)"
            " VALUES (1, now(), 'AAA', 'buy', 1)"
        )
        conn.execute("UPDATE paper_trade_request SET state = 'cancelled', settled_at = now()")
        conn.execute("SELECT * FROM paper_fill")
        _denied(conn, "UPDATE paper_trade_request SET shares = 2")
        _denied(conn, "DELETE FROM paper_trade_request")
        _denied(
            conn,
            "INSERT INTO paper_fill (request_id, player_id, symbol, side, shares, price, traded_at, filled_at)"
            " VALUES (1, 1, 'AAA', 'buy', 1, 1, now(), now())",
        )
        _denied(conn, "UPDATE paper_fill SET shares = 2")
        _denied(conn, "DELETE FROM paper_fill")
    with roles.connect("serve") as conn:
        for table in ("paper_trade_request", "paper_fill"):
            _denied(conn, f"SELECT * FROM {table}")


def test_only_ingest_closes_a_position(roles):
    insert = (
        "INSERT INTO paper_close (player_id, symbol, shares, price, price_day, closed_at)"
        " VALUES (1, 'AAA', 1, 1, current_date, now())"
    )
    with roles.connect("ingest") as conn:
        conn.execute(insert)
        _denied(conn, "UPDATE paper_close SET shares = 2")
        _denied(conn, "DELETE FROM paper_close")
    with roles.connect("bot") as conn:
        conn.execute("SELECT * FROM paper_close")
        _denied(conn, insert)
        _denied(conn, "UPDATE paper_close SET shares = 2")
        _denied(conn, "DELETE FROM paper_close")
    with roles.connect("serve") as conn:
        _denied(conn, "SELECT * FROM paper_close")


def test_only_ingest_corrects_a_split_and_holds_a_stock(roles):
    split = (
        "INSERT INTO paper_split (symbol, day, new_shares, old_shares, price, recorded_at)"
        " VALUES ('AAA', current_date, 2, 1, 1, now())"
    )
    hold = (
        "INSERT INTO paper_hold (symbol, day, held_at, price, price_day, quoted, signs)"
        " VALUES ('AAA', current_date, now(), 1, current_date, 1, 'price_ratio')"
    )
    with roles.connect("ingest") as conn:
        conn.execute(split)
        conn.execute(hold)
        conn.execute("UPDATE paper_hold SET released_at = now()")
        _denied(conn, "UPDATE paper_split SET new_shares = 3")
        _denied(conn, "DELETE FROM paper_split")
        _denied(conn, "DELETE FROM paper_hold")
    with roles.connect("bot") as conn:
        conn.execute("SELECT * FROM paper_split")
        conn.execute("SELECT * FROM paper_hold")
        _denied(conn, split)
        _denied(conn, hold)
        _denied(conn, "UPDATE paper_hold SET released_at = now()")
    with roles.connect("serve") as conn:
        _denied(conn, "SELECT * FROM paper_split")
        _denied(conn, "SELECT * FROM paper_hold")


def test_bot_sends_notices_but_cannot_write_one(roles):
    with roles.connect("ingest") as conn:
        conn.execute(
            "INSERT INTO paper_notice (player_id, kind, symbol, happened_at, facts)"
            " VALUES (1, 'waiting_filled', 'AAA', now(), '{}')"
        )
    with roles.connect("bot") as conn:
        conn.execute(
            "UPDATE paper_notice SET delivery = 'sending', sending_at = now(), posted_at = now(), message_id = 1,"
            " post_attempts = 1, post_text = 'x'"
        )
        for column in ("kind", "symbol", "player_id", "facts", "happened_at"):
            _denied(conn, f"UPDATE paper_notice SET {column} = {column}")
        _denied(
            conn,
            "INSERT INTO paper_notice (player_id, kind, symbol, happened_at, facts)"
            " VALUES (1, 'x', 'AAA', now(), '{}')",
        )
        _denied(conn, "DELETE FROM paper_notice")
    with roles.connect("serve") as conn:
        _denied(conn, "SELECT * FROM paper_notice")


def test_bot_marks_fill_deliveries_and_sets_the_channel(roles):
    with roles.connect("bot") as conn:
        conn.execute(
            "UPDATE paper_fill SET delivery = 'sending', sending_at = now(), posted_at = now(), message_id = 1,"
            " post_attempts = 1, channel_id = 1, post_text = 'x'"
        )
        for column in ("price", "symbol", "player_id", "filled_at", "request_id"):
            _denied(conn, f"UPDATE paper_fill SET {column} = {column}")
        conn.execute("INSERT INTO channel_setting VALUES ('paper_trading', 1, now())")
        conn.execute("UPDATE channel_setting SET channel_id = 2")
        conn.execute("DELETE FROM channel_setting")
    for service in ("ingest", "serve"):
        with roles.connect(service) as conn:
            _denied(conn, "SELECT * FROM channel_setting")


def test_bot_reads_the_universe_and_the_earnings_calendar_but_writes_none_of_them(roles):
    with roles.connect("bot") as conn:
        for table in ("universe_snapshot", "universe_listing", "earnings_snapshot"):
            conn.execute(f"SELECT * FROM {table}")
            _denied(conn, f"INSERT INTO {table} DEFAULT VALUES")
            _denied(conn, f"DELETE FROM {table}")
        _denied(conn, "SELECT * FROM schwab_tokens")


async def test_bot_reads_the_chains_compressed_or_not_and_writes_none_of_them(roles):
    day = date(2026, 7, 6)
    read_at = NOW + timedelta(days=36500)  # after the rows' own now()
    with roles.admin() as conn:
        conn.execute("TRUNCATE chain_fetch, option_contract, option_open_interest")
        conn.execute(
            "INSERT INTO chain_fetch VALUES ('2026-07-06', 'evening', 'A', 'ok', 1, 1, now()),"
            " ('2026-07-06', 'morning', 'A', 'ok', 1, 1, now())"
        )
        conn.execute(
            "INSERT INTO option_contract (session_date, underlying, option_symbol, expiry, strike, put_call, bid,"
            " ask, last, mark, bid_size, ask_size, last_size, volume)"
            " VALUES ('2026-07-06', 'A', 'A1', '2026-07-17', 1, 'C', 1, 1, 1, 1, 1, 1, 1, 3)"
        )
        conn.execute("INSERT INTO option_open_interest VALUES ('2026-07-06', 'A', 'A1', 5)")
        for table in ("option_contract", "option_open_interest"):
            conn.execute(f"SELECT compress_chunk(c) FROM show_chunks('{table}') c")

    bot = _factory(roles, "bot")
    async with bot() as s:
        assert [c.volume for c in (await chain(s, "A", day)).contracts] == [3]
        (fetched,) = await evening_sessions(s, "A", read_at, limit=2)
        assert (fetched.session_date, fetched.contracts_traded) == (day, 3)
        (settled,) = (await settled_open_interest_as_of(s, "A", day, read_at)).open_interest
        assert settled.open_interest == 5

    with roles.connect("bot") as conn:
        for table in ("chain_fetch", "option_contract", "option_open_interest"):
            _denied(conn, f"INSERT INTO {table} DEFAULT VALUES")
            _denied(conn, f"DELETE FROM {table}")
        _denied(conn, "SELECT * FROM schwab_tokens")


def test_ingest_writes_the_intraday_readings_and_bot_and_serve_only_read_them(roles):
    reading = (
        "INSERT INTO intraday_reading (polled_at, symbol, price, volume, quote_time, origin)"
        " VALUES (now(), 'A', 1, 1, now(), 'live')"
    )
    record = "INSERT INTO intraday_poll (polled_at, asked, read, failed, completed_at) VALUES (now(), 1, 1, 0, now())"
    with roles.connect("ingest") as conn:
        conn.execute(reading)
        conn.execute(record)
        _denied(conn, "UPDATE intraday_reading SET price = 2")
        _denied(conn, "DELETE FROM intraday_reading")
    for service in ("bot", "serve"):
        with roles.connect(service) as conn:
            for table, insert in (("intraday_reading", reading), ("intraday_poll", record)):
                assert len(conn.execute(f"SELECT * FROM {table}").fetchall()) == 1
                _denied(conn, insert)
                _denied(conn, f"DELETE FROM {table}")


def test_ingest_reads_and_writes_schwab_tokens(roles):
    with roles.connect("ingest") as conn:
        conn.execute("INSERT INTO schwab_tokens (id, token_data) VALUES (1, '{}')")
        assert conn.execute("SELECT token_data FROM schwab_tokens").fetchone() == ({},)


def test_ingest_rewrites_outcomes_and_track_records_and_the_bot_only_reads_them(roles):
    outcome = (
        "INSERT INTO outcome (trigger, rule_version, symbol, day, horizon, case_at, hit_at, live,"
        " entry_session, exit_session, stock_return, benchmark_return, excess_return)"
        " VALUES ('t', '1', 'A', '2026-07-06', 5, now(), now(), true, '2026-07-07', '2026-07-13', 0, 0, 0)"
    )
    record = (
        "INSERT INTO track_record (trigger, rule_version, horizon, computed_at, cases, live_cases,"
        " outcomes, unpriced, split_excluded, no_move_size) VALUES ('t', '1', 5, now(), 0, 0, 0, 0, 0, 0)"
    )
    with roles.connect("ingest") as conn:
        conn.execute(outcome)
        conn.execute(record)
        conn.execute("UPDATE track_record SET outcomes = 1")
        conn.execute("DELETE FROM outcome")
        _denied(conn, "UPDATE outcome SET live = false")
        _denied(conn, "DELETE FROM track_record")
        conn.execute(outcome)
    with roles.connect("bot") as conn:
        conn.execute("SELECT * FROM track_record")
        assert len(conn.execute("SELECT * FROM outcome").fetchall()) == 1
        _denied(conn, outcome)
        _denied(conn, "DELETE FROM outcome")
        _denied(conn, "UPDATE outcome SET live = false")
        _denied(conn, record)
        _denied(conn, "UPDATE track_record SET outcomes = 2")


def test_ingest_may_replace_a_symbols_daily_bars_but_not_rewrite_them(roles):
    bar = (
        "INSERT INTO daily_bar (symbol, session_date, open, high, low, close, volume, fetched_at, adjusted)"
        " VALUES ('A', '2026-07-06', 1, 1, 1, 1, 1, now(), true)"
    )
    with roles.connect("ingest") as conn:
        conn.execute(bar)
        conn.execute("DELETE FROM daily_bar WHERE symbol = 'A'")
        conn.execute(bar)
        _denied(conn, "UPDATE daily_bar SET close = 2")
        _denied(conn, "TRUNCATE daily_bar")
    with roles.connect("bot") as conn:
        _denied(conn, "DELETE FROM daily_bar")


def test_bot_may_only_touch_delivery_columns_of_alerts(roles):
    with roles.admin() as conn:
        conn.execute(
            "INSERT INTO alerts (symbol, trigger, triggered_at, payload)"
            " VALUES ('A', 't', now(), '{}')"
        )
    with roles.connect("bot") as conn:
        conn.execute(
            "UPDATE alerts SET delivery = 'posted', sending_at = now(), posted_at = now(),"
            " message_id = 5, thread_id = 6, post_attempts = 1, channel_id = 7"
        )
        _denied(conn, "UPDATE alerts SET payload = '{\"x\": 1}'")
        _denied(conn, "UPDATE alerts SET symbol = 'B'")
        _denied(conn, "INSERT INTO alerts (symbol, trigger, triggered_at, payload) "
                "VALUES ('A', 't', now(), '{}')")
        _denied(conn, "DELETE FROM alerts")


def test_ingest_decides_candidates_once_and_nobody_else_touches_them(roles):
    insert = (
        "INSERT INTO candidate (trigger, rule_version, symbol, hit_at, inputs, verdict, decided_at)"
        " VALUES ('t', '1', 'A', now(), '{}', 'repeat', now())"
    )
    with roles.connect("ingest") as conn:
        conn.execute(insert)
        conn.execute("SELECT * FROM candidate")
        _denied(conn, "UPDATE candidate SET verdict = 'posted'")
        _denied(conn, "DELETE FROM candidate")
    with roles.connect("bot") as conn:
        _denied(conn, "SELECT * FROM candidate")
        _denied(conn, insert)


def test_bot_may_insert_auth_requests_and_set_the_callback_only(roles):
    with roles.connect("bot") as conn:
        conn.execute("INSERT INTO schwab_auth_request (requested_by) VALUES (7)")
        conn.execute("UPDATE schwab_auth_request SET state = 'callback_received', callback_url = 'u'")
        _denied(conn, "UPDATE schwab_auth_request SET auth_url = 'https://evil'")
        _denied(conn, "UPDATE schwab_auth_request SET requested_by = 8")
        _denied(conn, "DELETE FROM schwab_auth_request")


def test_no_role_can_create_objects_or_is_privileged(roles):
    with roles.admin() as admin:
        for service in SERVICES:
            row = admin.execute(
                "SELECT rolsuper, rolcreatedb, rolcreaterole, rolcanlogin FROM pg_roles"
                " WHERE rolname = %s",
                (roles.name(service),),
            ).fetchone()
            assert row == (False, False, False, True)
    for service in SERVICES:
        with roles.connect(service) as conn:
            _denied(conn, "CREATE TABLE intruder (id int)")


# serve's whole reach: the collected data, read-only.
COLLECTED = (
    "popularity_snapshot",
    "universe_snapshot",
    "universe_listing",
    "daily_bar",
    "chain_fetch",
    "option_contract",
    "option_open_interest",
    "earnings_snapshot",
    "intraday_reading",
    "intraday_poll",
)


def test_serve_reads_the_collected_tables_and_writes_none(roles):
    with roles.connect("serve") as conn:
        for table in COLLECTED:
            conn.execute(f"SELECT * FROM {table}")
            _denied(conn, f"DELETE FROM {table}")
            _denied(conn, f"INSERT INTO {table} DEFAULT VALUES")
            _denied(conn, f"TRUNCATE {table}")


def test_serve_is_refused_everything_else(roles):
    with roles.connect("serve") as conn:
        for relation in sorted((GRANTS.keys() | VIEW_GRANTS.keys()) - set(COLLECTED)):
            _denied(conn, f"SELECT * FROM {relation}")


# --- the roles work for the real repositories -------------------------------


def _factory(roles: Roles, service: str):
    return build_session_factory(build_engine(roles.url(service)))


async def test_services_run_their_real_repositories_under_their_roles(roles):
    ingest, bot, serve = (_factory(roles, s) for s in SERVICES)
    alert = Alert(symbol="AAA", trigger="surge", triggered_at=NOW)
    snapshot = PopularitySnapshot(
        polled_at=NOW,
        ticker="AAA",
        rank=3,
        mentions=120,
        upvotes=8,
        fetched_at=NOW,
        origin=PopularityOrigin.LIVE,
    )

    # ingest: poll write (creates a fresh hypertable chunk), alert, token.
    async with ingest() as s:
        assert await PopularityRepository(s).insert_many([snapshot]) == 1
        assert await AlertRepository(s).insert(alert) is not None
        await s.commit()
    await SchwabTokenStore(ingest).save({"refresh_token": "r"})
    assert await SchwabTokenStore(ingest).load() == {"refresh_token": "r"}

    # bot: token-age notice bookkeeping.
    async with bot() as s:
        await TokenNoticeRepository(s).record(NOW, 24)
        await s.commit()
    async with bot() as s:
        assert await TokenNoticeRepository(s).sent_thresholds(NOW) == {24}

    # ingest: a poll's readings and record, the readings into a fresh hypertable chunk.
    reading = IntradayReading(
        polled_at=NOW, symbol="AAA", price=1.0, volume=1, quote_time=NOW, origin=ReadingOrigin.LIVE
    )
    async with ingest() as s:
        intraday = IntradayRepository(s)
        assert await intraday.insert_readings([reading]) == 1
        assert await intraday.insert_readings([reading]) == 0
        await intraday.record_poll(IntradayPoll(polled_at=NOW, asked=1, read=1, failed=0, completed_at=NOW))
        assert await intraday.has_poll(NOW)
        record = IntradayBackfill(
            symbol="AAA", status=BackfillStatus.FILLED, through=NOW.date(), requested_as="AAA", attempted_at=NOW
        )
        await intraday.record_backfill(record)
        await intraday.record_backfill(record.model_copy(update={"status": BackfillStatus.EMPTY}))
        assert (await intraday.backfills())["AAA"].status is BackfillStatus.EMPTY
        await s.commit()

    # ingest: the daemon's and the backfill's shares of the Schwab budget.
    await SchwabBudget(ingest).reserve(0.01)
    assert await SchwabBudget(ingest).try_take(0.01, 60.0) > 0

    # bot: the role mapping /setup roles writes.
    async with bot() as s:
        await TriggerRoleRepository(s).set("popularity_surge", 77)
        await s.commit()
    async with bot() as s:
        assert await TriggerRoleRepository(s).all() == {"popularity_surge": 77}

    # bot: sweep, retry bookkeeping, mark posted.
    async with bot() as s:
        pending = await AlertRepository(s).list_undelivered()
        assert [p.alert.symbol for p in pending] == ["AAA"]
        assert await AlertRepository(s).increment_post_attempts(pending[0].id) == 1
        assert await AlertRepository(s).mark_posted(pending[0].id, 555) is not None
        await s.commit()

    # bot: deliver the Report that recording the post queued.
    async with bot() as s:
        reports = ReportDeliveryRepository(s)
        (owed,) = await reports.list_undelivered(5)
        assert await reports.mark_sending(owed.alert_id)
        assert await reports.increment_post_attempts(owed.alert_id) == 1
        assert await reports.mark_posted(owed.alert_id, 556)
        assert not await reports.mark_stale(owed.alert_id)
        await s.commit()

    # the re-auth handshake crosses bot and ingest.
    async with bot() as s:
        request = await AuthRequestRepository(s).create(requested_by=42)
        await s.commit()
    async with ingest() as s:
        assert await AuthRequestRepository(s).set_auth_url(request.id, "https://auth")
        await s.commit()
    async with bot() as s:
        assert await AuthRequestRepository(s).set_callback_url(request.id, "https://cb?code=x")
        await s.commit()
    async with ingest() as s:
        repo = AuthRequestRepository(s)
        assert [r.id for r in await repo.list_in_state(AuthRequestState.CALLBACK_RECEIVED)]
        assert await repo.complete(request.id)
        assert await repo.expire_older_than(NOW + timedelta(days=1)) == 0
        await s.commit()

    # bot: the usage record of /report.
    async with bot() as s:
        uses = ReportUseRepository(s)
        await uses.mark_shared(await uses.record(42, NOW))
        await s.commit()

    # the paper trade path crosses them too: bot asks, ingest fills.
    async with bot() as s:
        request_id = await PaperTradeRepository(s).request(42, "AAA", TradeSide.BUY, 1, NOW)
        await s.commit()
    async with ingest() as s:
        trades = PaperTradeRepository(s)
        assert [r.id for r in await trades.open_requests()] == [request_id]
        assert await trades.lock_open(request_id)
        assert await trades.record(42) == []
        fill = PaperFill(
            request_id=request_id, player_id=42, symbol="AAA", side=TradeSide.BUY, shares=1,
            price=Decimal("1.5"), traded_at=NOW, filled_at=NOW,
        )
        assert await trades.fill(fill)
        await s.commit()
    async with bot() as s:
        trades = PaperTradeRepository(s)
        assert not await trades.cancel(request_id, NOW)
        assert (await trades.get(request_id)).state is TradeState.FILLED
        assert await trades.fill_of(request_id) == fill

    # ingest rewrites a Trigger version's Outcomes and Track record; the bot reads the Track record.
    async with ingest() as s:
        repo = TrackRecordRepository(s)
        await repo.replace_outcomes("surge", "1", [])
        await repo.upsert(
            [TrackRecord(trigger="surge", rule_version="1", horizon=5, computed_at=NOW, cases=0, live_cases=0, outcomes=0)]
        )
        await s.commit()
    async with bot() as s:
        assert (await s.scalars(select(TrackRecordRow.horizon))).all() == [5]
    async with bot() as s:
        got = await PopularityRepository(s).list_between(NOW, NOW + timedelta(minutes=30))
        assert [g.ticker for g in got] == ["AAA"]

    # bot: the reads of a Report, over a hypertable chunk created after the grants.
    async with bot() as s:
        assert await universe_header(s) is None
        assert await search_universe(s, "A", "a", 25) == ()
        assert await daily_bars_as_of(s, "AAA", NOW) == ()
        assert [r.horizon for r in await latest_track_records(s, "surge")] == [5]
        assert await stock_outcomes(s, "surge", "1", "AAA") == []
        assert await announcements(s, "surge", "AAA") != []
        assert await popularity_begins(s, NOW) == NOW
        assert await latest_reading(s, "AAA", NOW) == reading
        assert await polled_on_day(s, NOW)
        assert await readings_begin(s, NOW) is None  # SPY has none here

    # serve: its read, over a hypertable chunk created after the grants.
    bar = StoredDailyBar(
        symbol="AAA",
        session_date=NOW.date(),
        open=1,
        high=1,
        low=1,
        close=1,
        volume=1,
        fetched_at=NOW,
        adjusted=True,
    )
    async with ingest() as s:
        await DailyBarRepository(s).insert_many([bar])
        await s.commit()
    async with serve() as s:
        read = await daily_bars(s, "AAA")
        assert read is not None and read.bars == (bar,)
    async with bot() as s:
        assert await daily_bars_as_of(s, "AAA", NOW + timedelta(days=1)) == (bar,)


def test_listen_notify_reaches_the_bot_role(roles):
    with roles.connect("bot") as listener, roles.connect("ingest") as writer:
        listener.execute(f"LISTEN {NOTIFY_CHANNEL}")
        writer.execute("SELECT pg_notify(%s, '1')", (NOTIFY_CHANNEL,))
        notices = list(listener.notifies(timeout=5, stop_after=1))
    assert [n.payload for n in notices] == ["1"]


# --- idempotence -------------------------------------------------------------


def _acl_snapshot(roles: Roles) -> set[tuple[str, str, str]]:
    with roles.admin() as conn:
        table_acls = conn.execute(
            "SELECT c.relname, '', unnest(c.relacl)::text FROM pg_class c"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p')"
        ).fetchall()
        column_acls = conn.execute(
            "SELECT c.relname, a.attname, unnest(a.attacl)::text FROM pg_attribute a"
            " JOIN pg_class c ON c.oid = a.attrelid"
            " JOIN pg_namespace n ON n.oid = c.relnamespace"
            " WHERE n.nspname = 'public' AND a.attacl IS NOT NULL"
        ).fetchall()
    return {(t, c, acl) for t, c, acl in table_acls + column_acls if roles.prefix in acl}


def test_applying_twice_is_a_no_op(roles):
    before = _acl_snapshot(roles)
    assert before
    roles.apply()
    assert _acl_snapshot(roles) == before
    for service in SERVICES:  # the same passwords still log in
        with roles.connect(service) as conn:
            conn.execute("SELECT 1")


def test_a_changed_password_takes_effect_and_stale_grants_are_removed(roles):
    with roles.admin() as conn:
        conn.execute(f'GRANT SELECT ON schwab_tokens TO "{roles.name("bot")}"')
    roles.passwords["bot"] = f"pw-bot-{uuid.uuid4().hex}"
    roles.apply()
    with roles.connect("bot") as conn:
        _denied(conn, "SELECT * FROM schwab_tokens")


# --- retired roles -----------------------------------------------------------


def _existing_roles(roles: Roles, services: tuple[str, ...]) -> set[str]:
    names = [roles.name(s) for s in services]
    with roles.admin() as conn:
        return {
            r for (r,) in conn.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (names,))
        }


def _create_retired_roles_with_grants(roles: Roles) -> None:
    with roles.admin() as conn:
        for service in RETIRED_SERVICES:
            name = f'"{roles.name(service)}"'
            conn.execute(f"CREATE ROLE {name} LOGIN PASSWORD 'old-{uuid.uuid4().hex}'")
            conn.execute(f"GRANT USAGE ON SCHEMA public TO {name}")
            conn.execute(f"GRANT SELECT ON alerts, candidate, track_record TO {name}")
            conn.execute(f"GRANT UPDATE (payload) ON alerts TO {name}")
            conn.execute(f"GRANT SELECT ON schwab_token_issue TO {name}")


def test_retired_roles_are_dropped_with_their_grants(roles):
    _create_retired_roles_with_grants(roles)
    assert len(_existing_roles(roles, RETIRED_SERVICES)) == len(RETIRED_SERVICES)

    roles.apply()

    assert _existing_roles(roles, RETIRED_SERVICES) == set()
    assert _existing_roles(roles, SERVICES) == {roles.name(s) for s in SERVICES}
    for service in SERVICES:  # the live roles are untouched
        with roles.connect(service) as conn:
            conn.execute("SELECT 1")


def test_dropping_retired_roles_is_idempotent_and_a_no_op_when_they_never_existed(roles):
    assert _existing_roles(roles, RETIRED_SERVICES) == set()
    before = _acl_snapshot(roles)
    roles.apply()  # nothing to drop
    _create_retired_roles_with_grants(roles)
    roles.apply()
    roles.apply()  # already gone
    assert _existing_roles(roles, RETIRED_SERVICES) == set()
    assert _acl_snapshot(roles) == before


# --- the CLI -----------------------------------------------------------------


def _all_passwords() -> dict[str, str]:
    return {password_var(s): f"pw-{s}-{'0' * 16}" for s in SERVICES}


def test_read_passwords_names_every_missing_variable():
    environ = _all_passwords()
    del environ["RS_DB_PASSWORD_INGEST"]
    del environ["RS_DB_PASSWORD_BOT"]
    del environ["RS_DB_PASSWORD_SERVE"]
    with pytest.raises(
        RolesConfigError, match="RS_DB_PASSWORD_INGEST, RS_DB_PASSWORD_BOT, RS_DB_PASSWORD_SERVE"
    ):
        read_passwords(environ)


def test_read_passwords_ignores_the_retired_roles_leftover_variables():
    environ = _all_passwords() | {
        "RS_DB_PASSWORD_MCP": "left-over-in-an-old-dot-env",
        "RS_DB_PASSWORD_RESEARCH": "x",
    }
    assert read_passwords(environ).keys() == set(SERVICES)


@pytest.mark.parametrize("bad", ["short", "has@sign-and-is-long-enough", "a b c d e f g h i j k l"])
def test_read_passwords_rejects_what_would_break_a_dsn(bad):
    environ = _all_passwords() | {"RS_DB_PASSWORD_INGEST": bad}
    with pytest.raises(RolesConfigError, match="RS_DB_PASSWORD_INGEST"):
        read_passwords(environ)


def test_roles_command_requires_the_passwords(monkeypatch, capsys, migrated_db_url):
    monkeypatch.setenv("RS_DB_URL", migrated_db_url)
    for service in SERVICES:
        monkeypatch.delenv(password_var(service), raising=False)
    assert main(["roles"]) == 2
    assert "RS_DB_PASSWORD_INGEST" in capsys.readouterr().err


def test_upgrade_fails_without_passwords_unless_roles_are_skipped(
    monkeypatch, capsys, migrated_db_url
):
    monkeypatch.setenv("RS_DB_URL", migrated_db_url)
    for service in SERVICES:
        monkeypatch.delenv(password_var(service), raising=False)
    assert main(["upgrade"]) == 2
    assert "RS_DB_PASSWORD_INGEST" in capsys.readouterr().err
    assert main(["upgrade", "--skip-roles"]) == 0
    assert main(["upgrade", "0003"]) == 0  # not head: no roles step either
    assert main(["upgrade"]) == 2  # re-upgrade to head still demands the passwords


def test_upgrade_fails_on_a_partial_password_set(monkeypatch, capsys, migrated_db_url):
    monkeypatch.setenv("RS_DB_URL", migrated_db_url)
    for service in SERVICES:
        monkeypatch.delenv(password_var(service), raising=False)
    monkeypatch.setenv("RS_DB_PASSWORD_INGEST", "x" * 20)
    assert main(["upgrade"]) == 2
    assert "RS_DB_PASSWORD_BOT" in capsys.readouterr().err
