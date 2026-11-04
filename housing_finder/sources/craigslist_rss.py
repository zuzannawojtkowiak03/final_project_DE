import re
from datetime import datetime, timezone
from typing import List, Optional

import feedparser

from housing_finder.models import Listing
from housing_finder.sources.base import ListingSource
from housing_finder.sources.geo_filter_mixin import GeoFilterMixin

PRICE_RE = re.compile(r"\$([\d,]+)")


class CraigslistRSSSource(GeoFilterMixin, ListingSource):
    """Reads Craigslist's public search-results RSS feed for apartment listings.

    RSS is used instead of HTML scraping because it's a stable, documented
    format that doesn't break every time the site's markup changes.

    When a listing carries geo coordinates (Craigslist RSS exposes these as
    ``<geo:lat>``/``<geo:long>`` for map-pinned posts) and ``target_lat``/
    ``target_lon`` are set, results are filtered to within ``radius_km`` of
    that point. Listings without coordinates are kept unless
    ``require_geo=True``, since most posts don't carry a map pin and
    dropping them all would leave nothing to notify about.
    """

    name = "craigslist"

    def __init__(
        self,
        subdomain: str,
        query: str = "",
        min_price: Optional[int] = None,
        max_price: Optional[int] = None,
        bedrooms: Optional[int] = None,
        target_lat: Optional[float] = None,
        target_lon: Optional[float] = None,
        radius_km: Optional[float] = None,
        require_geo: bool = False,
    ):
        self.subdomain = subdomain
        self.query = query
        self.min_price = min_price
        self.max_price = max_price
        self.bedrooms = bedrooms
        self.target_lat = target_lat
        self.target_lon = target_lon
        self.radius_km = radius_km
        self.require_geo = require_geo

    def feed_url(self) -> str:
        params = {"format": "rss"}
        if self.query:
            params["query"] = self.query
        if self.min_price is not None:
            params["min_price"] = str(self.min_price)
        if self.max_price is not None:
            params["max_price"] = str(self.max_price)
        if self.bedrooms is not None:
            params["bedrooms"] = str(self.bedrooms)
        query_string = "&".join(f"{key}={value}" for key, value in params.items())
        return f"https://{self.subdomain}.craigslist.org/search/apa?{query_string}"

    def fetch_listings(self) -> List[Listing]:
        feed = feedparser.parse(self.feed_url())
        listings = [self._parse_entry(entry) for entry in feed.entries]
        return self.filter_by_geo(listings)

    def _parse_entry(self, entry) -> Listing:
        price_match = PRICE_RE.search(entry.title)
        price = int(price_match.group(1).replace(",", "")) if price_match else None

        posted_at = None
        if getattr(entry, "published_parsed", None):
            posted_at = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)

        lat = _to_float(entry.get("geo_lat"))
        lon = _to_float(entry.get("geo_long"))
        distance_km = self.compute_distance_km(lat, lon)

        return Listing(
            id=entry.get("id") or entry.link,
            title=entry.title,
            price=price,
            url=entry.link,
            posted_at=posted_at,
            source=self.name,
            lat=lat,
            lon=lon,
            distance_km=distance_km,
        )


def _to_float(value) -> Optional[float]:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None
