"""Token bootstrap: write the Schwab OAuth token into the DB row (rev-002).

    python -m rs_ingest.tools.login --from-file data/schwab-spike-token.json
    python -m rs_ingest.tools.login          # browser OAuth flow (first login;
                                             # later logins use /setup schwab)
    python -m rs_ingest.tools.login --manual # the same on a machine with no browser

The browser flow runs schwab-py's login against a temp file, then imports it -
same code path as --from-file, and we stay off schwab-py's token internals.

The manual flow is for a server or a container, where schwab-py's login flow dies for
want of a browser. It prints the authorization URL; you open it in any browser and sign
in; Schwab redirects to the callback URL, which shows a connection error; you paste the
full URL from the address bar (it has ?code=...) back at the terminal prompt.
"""

import argparse
import asyncio
import json
import logging
import sys
import tempfile
from pathlib import Path

from rs_ingest.settings import IngestSettings
from rs_persistence import SchwabTokenStore, build_engine, build_session_factory

logger = logging.getLogger(__name__)


async def _store_token(settings: IngestSettings, token: dict) -> None:
    engine = build_engine(settings.rs_db_url)
    try:
        store = SchwabTokenStore(build_session_factory(engine))
        await store.save(token)
    finally:
        await engine.dispose()


def _token_from_browser_flow(settings: IngestSettings) -> dict:
    from schwab.auth import client_from_login_flow

    with tempfile.TemporaryDirectory() as tmp:
        token_path = Path(tmp) / "token.json"
        client_from_login_flow(
            settings.schwab_api_key,
            settings.schwab_api_secret.get_secret_value(),
            settings.schwab_callback_url,
            str(token_path),
        )
        return json.loads(token_path.read_text())


def _token_from_manual_flow(settings: IngestSettings) -> dict:
    from schwab.auth import client_from_manual_flow

    with tempfile.TemporaryDirectory() as tmp:
        token_path = Path(tmp) / "token.json"
        # Reads the pasted redirect URL from the terminal: no callback server, no browser.
        client_from_manual_flow(
            settings.schwab_api_key,
            settings.schwab_api_secret.get_secret_value(),
            settings.schwab_callback_url,
            str(token_path),
        )
        return json.loads(token_path.read_text())


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    source_args = parser.add_mutually_exclusive_group()
    source_args.add_argument("--from-file", type=Path, default=None, help="import an existing schwab-py token file")
    source_args.add_argument("--manual", action="store_true", help="paste the redirect URL: needs no browser here")
    args = parser.parse_args()

    settings = IngestSettings()
    if args.from_file is not None:
        token = json.loads(args.from_file.read_text())
        source = str(args.from_file)
    elif args.manual:
        token = _token_from_manual_flow(settings)
        source = "manual login flow"
    else:
        token = _token_from_browser_flow(settings)
        source = "browser login flow"

    if "token" not in token:
        print(f"{source}: not a schwab-py token file (missing 'token' wrapper)", file=sys.stderr)
        return 1
    asyncio.run(_store_token(settings, token))
    print(f"token from {source} stored in schwab_tokens (id=1)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
