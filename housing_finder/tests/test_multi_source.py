from unittest.mock import MagicMock

from housing_finder.sources.multi import MultiSource


def make_source(name, listings=None, raises=False):
    source = MagicMock()
    source.name = name
    if raises:
        source.fetch_listings.side_effect = RuntimeError("boom")
    else:
        source.fetch_listings.return_value = listings or []
    return source


def test_combines_listings_from_all_sources():
    a = make_source("a", listings=["listing-a"])
    b = make_source("b", listings=["listing-b", "listing-b2"])
    multi = MultiSource([a, b])

    assert multi.fetch_listings() == ["listing-a", "listing-b", "listing-b2"]


def test_one_failing_source_does_not_break_others():
    good = make_source("good", listings=["ok"])
    bad = make_source("bad", raises=True)
    multi = MultiSource([bad, good])

    assert multi.fetch_listings() == ["ok"]
