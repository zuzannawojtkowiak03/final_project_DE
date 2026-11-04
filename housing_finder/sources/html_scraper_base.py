import logging
from typing import List, Optional

import requests
from bs4 import BeautifulSoup

from housing_finder.models import Listing
from housing_finder.sources.base import ListingSource
from housing_finder.sources.geo_filter_mixin import GeoFilterMixin

logger = logging.getLogger("housing_finder")

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; housing-finder-bot/1.0; "
        "personal rental listing alert)"
    )
}


class HTMLListingSource(GeoFilterMixin, ListingSource):
    """Base for sources that scrape a search-results page's static HTML.

    IMPORTANT: concrete subclasses in this package use CSS selectors that
    are BEST-EFFORT GUESSES, not verified against the live site — this
    environment's network policy blocks these hosts outright, so there was
    no way to confirm the real markup. Expect to need to fix them by
    inspecting the actual page in a browser. See housing_finder/README.md,
    "Fixing a broken scraper".
    """

    def __init__(
        self,
        target_lat: Optional[float] = None,
        target_lon: Optional[float] = None,
        radius_km: Optional[float] = None,
        require_geo: bool = False,
    ):
        self.target_lat = target_lat
        self.target_lon = target_lon
        self.radius_km = radius_km
        self.require_geo = require_geo

    def search_url(self) -> str:
        raise NotImplementedError

    def parse_listings(self, soup: BeautifulSoup) -> List[Listing]:
        raise NotImplementedError

    def fetch_listings(self) -> List[Listing]:
        response = requests.get(self.search_url(), headers=DEFAULT_HEADERS, timeout=15)
        response.raise_for_status()
        soup = BeautifulSoup(response.text, "html.parser")
        listings = self.parse_listings(soup)
        if not listings:
            logger.warning(
                "%s: parsed 0 listings from %s -- the site's markup probably "
                "doesn't match this scraper's selectors (never verified "
                "live) or the page needs JavaScript to render. See "
                "housing_finder/README.md, 'Fixing a broken scraper'.",
                self.name,
                self.search_url(),
            )
        return self.filter_by_geo(listings)


def absolute_url(base: str, href: str) -> str:
    return href if href.startswith("http") else f"{base}{href}"
