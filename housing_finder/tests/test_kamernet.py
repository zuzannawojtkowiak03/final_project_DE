from pathlib import Path

from bs4 import BeautifulSoup

from housing_finder.sources.kamernet import KamernetSource

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "kamernet_sample.html"


def _parse_fixture(source: KamernetSource):
    soup = BeautifulSoup(FIXTURE_PATH.read_text(), "html.parser")
    return source.parse_listings(soup)


def test_parses_all_listing_cards():
    listings = _parse_fixture(KamernetSource())
    assert len(listings) == 2


def test_extracts_title_and_price():
    listing = _parse_fixture(KamernetSource())[0]
    assert listing.title == "Room near Roeterseiland campus"
    assert listing.price == 650


def test_resolves_relative_url():
    listing = _parse_fixture(KamernetSource())[0]
    assert listing.url == "https://kamernet.nl/en/for-rent/room-amsterdam/roetersstraat-11223"


def test_search_url_uses_city():
    source = KamernetSource(city="rotterdam")
    assert source.search_url() == "https://kamernet.nl/en/for-rent/rooms-rotterdam"
