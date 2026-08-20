from pathlib import Path

import feedparser

from housing_finder.sources.craigslist_rss import CraigslistRSSSource

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "sample_feed.xml"


def _parse_fixture(source: CraigslistRSSSource):
    feed = feedparser.parse(str(FIXTURE_PATH))
    return [source._parse_entry(entry) for entry in feed.entries]


def test_parses_all_entries():
    source = CraigslistRSSSource(subdomain="newyork")
    listings = _parse_fixture(source)
    assert len(listings) == 2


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
