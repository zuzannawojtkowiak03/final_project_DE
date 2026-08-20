from typing import List

from bs4 import BeautifulSoup

from housing_finder.models import Listing
from housing_finder.sources.html_scraper_base import HTMLListingSource, absolute_url
from housing_finder.sources.price_parsing import parse_dutch_price

# UNVERIFIED — best-effort guess at Kamernet's search-results markup, not
# confirmed against the live site (this environment can't reach it).
# Kamernet's listing grid is very likely rendered client-side (React): a
# plain requests.get() may return an empty page shell with none of these
# elements present at all, in which case scraping needs a headless browser
# (e.g. Playwright) instead of BeautifulSoup — the "parsed 0 listings"
# warning from this source is the signal to check that first. See
# housing_finder/README.md, "Fixing a broken scraper".
SELECTORS = {
    "listing": "a.tile-click-through",
    "title": ".tile-title",
    "price": ".tile-price",
}


class KamernetSource(HTMLListingSource):
    name = "kamernet"

    def __init__(self, city: str = "amsterdam", **geo_kwargs):
        super().__init__(**geo_kwargs)
        self.city = city

    def search_url(self) -> str:
        return f"https://kamernet.nl/en/for-rent/rooms-{self.city}"

    def parse_listings(self, soup: BeautifulSoup) -> List[Listing]:
        listings = []
        for card in soup.select(SELECTORS["listing"]):
            href = card.get("href")
            if not href:
                continue
            url = absolute_url("https://kamernet.nl", href)
            title_el = card.select_one(SELECTORS["title"])
            price_el = card.select_one(SELECTORS["price"])
            price = parse_dutch_price(price_el.get_text()) if price_el else None
            listings.append(
                Listing(
                    id=url,
                    title=title_el.get_text(strip=True) if title_el else url,
                    price=price,
                    url=url,
                    posted_at=None,
                    source=self.name,
                )
            )
        return listings
