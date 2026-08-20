import re
from datetime import datetime, timezone
from typing import List, Optional

import feedparser

from housing_finder.models import Listing
from housing_finder.sources.base import ListingSource

PRICE_RE = re.compile(r"\$([\d,]+)")


class CraigslistRSSSource(ListingSource):
    """Reads Craigslist's public search-results RSS feed for apartment listings.

    RSS is used instead of HTML scraping because it's a stable, documented
    format that doesn't break every time the site's markup changes.
    """

    name = "craigslist"

    def __init__(
        self,
        subdomain: str,
        query: str = "",
        min_price: Optional[int] = None,
        max_price: Optional[int] = None,
        bedrooms: Optional[int] = None,
    ):
        self.subdomain = subdomain
        self.query = query
        self.min_price = min_price
        self.max_price = max_price
        self.bedrooms = bedrooms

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
        return [self._parse_entry(entry) for entry in feed.entries]

    def _parse_entry(self, entry) -> Listing:
        price_match = PRICE_RE.search(entry.title)
        price = int(price_match.group(1).replace(",", "")) if price_match else None

        posted_at = None
        if getattr(entry, "published_parsed", None):
            posted_at = datetime(*entry.published_parsed[:6], tzinfo=timezone.utc)

        return Listing(
            id=entry.get("id") or entry.link,
            title=entry.title,
            price=price,
            url=entry.link,
            posted_at=posted_at,
            source=self.name,
        )
