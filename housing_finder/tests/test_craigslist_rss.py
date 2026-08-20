from pathlib import Path
from unittest.mock import patch

import feedparser

from housing_finder.geo import UVA_BUSINESS_SCHOOL_LAT, UVA_BUSINESS_SCHOOL_LON
from housing_finder.sources.craigslist_rss import CraigslistRSSSource

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample_feed.xml"


def _parse_fixture(source: CraigslistRSSSource):
    feed = feedparser.parse(str(FIXTURE_PATH))
    return [source._parse_entry(entry) for entry in feed.entries]


def _fetch_fixture(source: CraigslistRSSSource):
    fixture_feed = feedparser.parse(str(FIXTURE_PATH))
    with patch(
        "housing_finder.sources.craigslist_rss.feedparser.parse",
        return_value=fixture_feed,
    ):
        return source.fetch_listings()


def test_parses_all_entries():
    source = CraigslistRSSSource(subdomain="newyork")
    listings = _parse_fixture(source)
    assert len(listings) == 4


def test_extracts_price_from_title():
    source = CraigslistRSSSource(subdomain="newyork")
    listings = _parse_fixture(source)
    assert listings[0].price == 2150


def test_price_is_none_when_absent_from_title():
    source = CraigslistRSSSource(subdomain="newyork")
    listings = _parse_fixture(source)
    assert listings[1].price is None


def test_listing_fields():
    source = CraigslistRSSSource(subdomain="newyork")
    listing = _parse_fixture(source)[0]
    assert listing.source == "craigslist"
    assert listing.url.startswith("https://newyork.craigslist.org/")
    assert listing.posted_at is not None
    assert listing.id == listing.url


def test_listing_without_geo_tags_has_no_coordinates():
    source = CraigslistRSSSource(subdomain="newyork")
    listing = _parse_fixture(source)[0]
    assert listing.lat is None
    assert listing.lon is None
    assert listing.distance_km is None


def test_listing_with_geo_tags_has_coordinates():
    source = CraigslistRSSSource(subdomain="amsterdam")
    listing = _parse_fixture(source)[2]
    assert listing.lat == 52.3370
    assert listing.lon == 4.9110


def test_distance_km_computed_when_target_set():
    source = CraigslistRSSSource(
        subdomain="amsterdam",
        target_lat=UVA_BUSINESS_SCHOOL_LAT,
        target_lon=UVA_BUSINESS_SCHOOL_LON,
    )
    listings = _parse_fixture(source)
    near_uva, far_from_uva = listings[2], listings[3]
    assert near_uva.distance_km is not None
    assert far_from_uva.distance_km is not None
    assert near_uva.distance_km < far_from_uva.distance_km


def test_feed_url_includes_filters():
    source = CraigslistRSSSource(
        subdomain="newyork", query="loft", min_price=1000, max_price=3000, bedrooms=2
    )
    url = source.feed_url()
    assert url.startswith("https://newyork.craigslist.org/search/apa?")
    assert "query=loft" in url
    assert "min_price=1000" in url
    assert "max_price=3000" in url
    assert "bedrooms=2" in url


def test_feed_url_omits_unset_filters():
    source = CraigslistRSSSource(subdomain="newyork")
    url = source.feed_url()
    assert "query=" not in url
    assert "min_price=" not in url


def test_fetch_listings_without_radius_keeps_everything():
    source = CraigslistRSSSource(subdomain="amsterdam")
    listings = _fetch_fixture(source)
    assert len(listings) == 4


def test_fetch_listings_with_radius_drops_far_geo_tagged_listing():
    source = CraigslistRSSSource(
        subdomain="amsterdam",
        target_lat=UVA_BUSINESS_SCHOOL_LAT,
        target_lon=UVA_BUSINESS_SCHOOL_LON,
        radius_km=3.0,
    )
    listings = _fetch_fixture(source)
    urls = {listing.url for listing in listings}
    assert "https://amsterdam.craigslist.org/apa/d/bright-room/3333333333.html" in urls
    assert "https://amsterdam.craigslist.org/apa/d/noord-apt/4444444444.html" not in urls


def test_fetch_listings_with_radius_keeps_listings_without_geo_by_default():
    source = CraigslistRSSSource(
        subdomain="amsterdam",
        target_lat=UVA_BUSINESS_SCHOOL_LAT,
        target_lon=UVA_BUSINESS_SCHOOL_LON,
        radius_km=3.0,
    )
    listings = _fetch_fixture(source)
    urls = {listing.url for listing in listings}
    assert "https://newyork.craigslist.org/brk/apa/d/sunny-2br/1111111111.html" in urls


def test_fetch_listings_with_require_geo_drops_listings_without_coordinates():
    source = CraigslistRSSSource(
        subdomain="amsterdam",
        target_lat=UVA_BUSINESS_SCHOOL_LAT,
        target_lon=UVA_BUSINESS_SCHOOL_LON,
        radius_km=3.0,
        require_geo=True,
    )
    listings = _fetch_fixture(source)
    assert len(listings) == 1
    assert listings[0].url == "https://amsterdam.craigslist.org/apa/d/bright-room/3333333333.html"
