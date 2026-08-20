from pathlib import Path

from bs4 import BeautifulSoup

from housing_finder.sources.funda import FundaSource

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "funda_sample.html"


def _parse_fixture(source: FundaSource):
    soup = BeautifulSoup(FIXTURE_PATH.read_text(), "html.parser")
    return source.parse_listings(soup)


def test_parses_all_listing_cards():
    listings = _parse_fixture(FundaSource())
    assert len(listings) == 2


def test_extracts_title_from_link_attribute():
    listing = _parse_fixture(FundaSource())[0]
    assert listing.title == "Weesperzijde 1B"
    assert listing.price == 1750


def test_resolves_relative_url():
    listing = _parse_fixture(FundaSource())[0]
    assert listing.url == "https://www.funda.nl/en/huur/amsterdam/appartement-12345-weesperzijde-1b/"


def test_search_url_uses_city():
    source = FundaSource(city="rotterdam")
    assert source.search_url() == "https://www.funda.nl/en/huur/rotterdam/"
