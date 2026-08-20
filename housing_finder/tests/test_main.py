from unittest.mock import MagicMock

from housing_finder.main import run_once
from housing_finder.models import Listing


def make_listing(listing_id: str) -> Listing:
    return Listing(
        id=listing_id,
        title=f"Listing {listing_id}",
        price=1000,
        url=f"https://example.com/{listing_id}",
        posted_at=None,
        source="test",
    )


def test_run_once_notifies_only_unseen_listings():
    listings = [make_listing("a"), make_listing("b")]
    source = MagicMock()
    source.fetch_listings.return_value = listings

    store = MagicMock()
    store.is_seen.side_effect = lambda listing_id: listing_id == "a"

    notifier = MagicMock()

    new_count = run_once(source, notifier, store)

    assert new_count == 1
    notifier.send_listing.assert_called_once_with(listings[1])
    store.mark_seen.assert_called_once_with("b")


def test_run_once_notifies_nothing_when_all_seen():
    source = MagicMock()
    source.fetch_listings.return_value = [make_listing("a")]

    store = MagicMock()
    store.is_seen.return_value = True

    notifier = MagicMock()

    new_count = run_once(source, notifier, store)

    assert new_count == 0
    notifier.send_listing.assert_not_called()
