from pathlib import Path

from bs4 import BeautifulSoup

from housing_finder.sources.pararius import ParariusSource

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "pararius_sample.html"


def _parse_fixture(source: ParariusSource):
    soup = BeautifulSoup(FIXTURE_PATH.read_text(), "html.parser")
    return source.parse_listings(soup)


def test_parses_only_real_listing_cards():
    listings = _parse_fixture(ParariusSource())
    assert len(listings) == 2


def test_extracts_title_and_price():
    listing = _parse_fixture(ParariusSource())[0]
    assert listing.title == "Studio Nieuwe Achtergracht"
    assert listing.price == 1450


def test_resolves_relative_url():
    listing = _parse_fixture(ParariusSource())[0]
    assert listing.url == "https://www.pararius.com/apartment-for-rent/amsterdam/abc123/roeterseiland-studio"
    assert listing.id == listing.url


def test_keeps_absolute_url_unchanged():
    listing = _parse_fixture(ParariusSource())[1]
    assert listing.url == "https://www.pararius.com/apartment-for-rent/amsterdam/def456/plantage-loft"


def test_search_url_uses_city():
    source = ParariusSource(city="utrecht")
    assert source.search_url() == "https://www.pararius.com/apartments/utrecht"
