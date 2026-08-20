import argparse
import logging
import time

from housing_finder.config import Settings
from housing_finder.notifier.telegram_notifier import TelegramNotifier
from housing_finder.sources.craigslist_rss import CraigslistRSSSource
from housing_finder.sources.base import ListingSource
from housing_finder.storage.seen_store import SeenStore

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("housing_finder")


def run_once(
    source: ListingSource, notifier: TelegramNotifier, store: SeenStore
) -> int:
    """Fetch current listings, notify about ones not seen before, return count."""
    new_count = 0
    for listing in source.fetch_listings():
        if store.is_seen(listing.id):
            continue
        notifier.send_listing(listing)
        store.mark_seen(listing.id)
        new_count += 1
        logger.info("Notified: %s", listing.title)
    return new_count


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Poll rental listings and notify about new ones via Telegram."
    )
    parser.add_argument(
        "--once", action="store_true", help="Run a single check and exit."
    )
    args = parser.parse_args()

    settings = Settings.from_env()
    source = CraigslistRSSSource(
        subdomain=settings.craigslist_subdomain,
        query=settings.search_query,
        min_price=settings.min_price,
        max_price=settings.max_price,
        bedrooms=settings.bedrooms,
        target_lat=settings.target_lat,
        target_lon=settings.target_lon,
        radius_km=settings.radius_km,
        require_geo=settings.require_geo,
    )
    notifier = TelegramNotifier(settings.telegram_bot_token, settings.telegram_chat_id)
    store = SeenStore(settings.db_path)

    logger.info(
        "Starting housing finder (feed: %s, poll every %ss)",
        source.feed_url(),
        settings.poll_interval_seconds,
    )
    try:
        while True:
            new_count = run_once(source, notifier, store)
            logger.info("Checked feed, %d new listing(s)", new_count)
            if args.once:
                break
            time.sleep(settings.poll_interval_seconds)
    finally:
        store.close()


if __name__ == "__main__":
    main()
