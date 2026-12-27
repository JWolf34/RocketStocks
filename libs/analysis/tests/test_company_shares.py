import pytest

from rs_analysis.company_shares import is_company_share
from rs_domain import UniverseListing


def listing(name: str, *, symbol: str = "ABCD", etf: bool = False) -> UniverseListing:
    return UniverseListing(
        symbol=symbol,
        security_name=name,
        exchange="Q",
        etf=etf,
        financial_status=None,
        cqs_symbol=None,
        nasdaq_symbol=None,
        optionable=False,
    )


@pytest.mark.parametrize(
    "name",
    [
        "Example Inc. - Common Stock",
        "Example Holdings Inc. Class B Common Stock",
        "Example plc - American Depositary Shares",
        "Example Ltd. - Class A Ordinary Shares",
        "Example Partners L.P. Common Units representing Limited Partner Interests",
        "Example Partners L.P. Units Representing Limited Partner Interests",
        "Example Enterprises L.P. - Depositary Units",
        "Example Partners LP Limited Partnership Units",
        "Preferred Bank - Common Stock",
        "Bright Example Corp. Common Stock",
        "United Example Inc. Common Stock",
    ],
)
def test_common_class_and_depositary_shares_are_company_shares(name):
    assert is_company_share(listing(name))


@pytest.mark.parametrize(
    "name",
    [
        "Example Acquisition Corp. - Warrant",
        "Example Corp. Warrants to purchase Common Stock",
        "Example Acquisition Corp. - Rights",
        "Example Acquisition Corp. - Unit",
        "Example Acquisition Corp. Units, each consisting of one share and one-half of one warrant",
        "Example Corp. 6.00% Series A Cumulative Redeemable Preferred Stock",
        "Example Corp. Depositary Shares each representing a 1/1000th interest in a share of Preferred Stock",
        "Example Corp. 5.25% Non-Cumulative Preference Shares",
        "Example Capital 7.875% Senior Notes due 2029",
        "Example Corp. 6.50% Subordinated Debentures",
    ],
)
def test_other_securities_are_not_company_shares(name):
    assert not is_company_share(listing(name))


def test_an_etf_and_a_preferred_symbol_are_not_company_shares():
    assert not is_company_share(listing("Example Trust", etf=True))
    assert not is_company_share(listing("Example Corp.", symbol="ABCD$A"))
