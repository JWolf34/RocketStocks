"""Which Universe listings are a company's shares.

Class shares and depositary shares count. ETFs, warrants, rights, units, preferreds and
notes do not: the first by the Universe's flag, the others by the listed name. A partnership's
common units are its shares.
"""

import re

from rs_domain import UniverseListing

# Only words that name a kind of security: "Preferred Bank" and "Bright Horizons" are companies.
_OTHER_SECURITY = re.compile(
    r"""
    \bwarrants?\b
    | \brights?\b
    | (?<!common\s)(?<!depositary\s)(?<!partnership\s)\bunits?\b(?!\s+representing\s+(?:limited|common))
    | \bpreferred\s+(?:stock|shares?|securities|units?|series)\b
    | \bpreference\s+(?:shares?|stock)\b
    | \bperpetual\s+preferred\b
    | %.*\bpreferred\b
    | \bnotes?\s+due\b
    | \bnotes\b
    | \bdebentures?\b
    """,
    re.IGNORECASE | re.VERBOSE,
)


def is_company_share(listing: UniverseListing) -> bool:
    # A "$" in the listing file's symbol marks a preferred.
    return not (listing.etf or "$" in listing.symbol or _OTHER_SECURITY.search(listing.security_name))
