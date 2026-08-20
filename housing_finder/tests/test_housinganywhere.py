from pathlib import Path

from bs4 import BeautifulSoup

from housing_finder.sources.housinganywhere import HousingAnywhereSource

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "housinganywhere_sample.html"


def _parse_fixture(source: HousingAnywhereSource):
    soup = BeautifulSoup(FIXTURE_PATH.read_text(), "html.parser")
    return source.parse_listings(soup)


def test_parses_all_listing_cards():
    listings = _parse_fixture(HousingAnywhereSource())
    assert len(listings) == 2


def test_extracts_title_and_price():
    listing = _parse_fixture(HousingAnywhereSource())[0]
    assert listing.title == "Furnished room, Amsterdam-Oost"
    assert listing.price == 800


def test_resolves_relative_url():
    listing = _parse_fixture(HousingAnywhereSource())[0]
    assert listing.url == "https://housinganywhere.com/en/room/amsterdam/oost-77889"
