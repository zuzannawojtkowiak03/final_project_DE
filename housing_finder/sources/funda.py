from typing import List

from bs4 import BeautifulSoup

from housing_finder.models import Listing
from housing_finder.sources.html_scraper_base import HTMLListingSource, absolute_url
from housing_finder.sources.price_parsing import parse_dutch_price

# UNVERIFIED — best-effort guess at Funda's search-results markup, not
# confirmed against the live site (this environment can't reach it). Funda
# also actively fights scraping with bot detection, so a plain requests.get()
# may get blocked outright even with correct selectors — if this keeps
# returning nothing, that's the more likely cause. See
# housing_finder/README.md, "Fixing a broken scraper".
SELECTORS = {
    "listing": "div[data-test-id='search-result-item']",
    "title_link": "a[data-test-id='object-image-link']",
    "price": "[data-test-id='price-rent']",
}


class FundaSource(HTMLListingSource):
    name = "funda"

    def __init__(self, city: str = "amsterdam", **geo_kwargs):
        super().__init__(**geo_kwargs)
        self.city = city

    def search_url(self) -> str:
        return f"https://www.funda.nl/en/huur/{self.city}/"

    def parse_listings(self, soup: BeautifulSoup) -> List[Listing]:
        listings = []
        for card in soup.select(SELECTORS["listing"]):
            link = card.select_one(SELECTORS["title_link"])
            if not link or not link.get("href"):
                continue
            url = absolute_url("https://www.funda.nl", link["href"])
            price_el = card.select_one(SELECTORS["price"])
            price = parse_dutch_price(price_el.get_text()) if price_el else None
            title = link.get("title") or link.get_text(strip=True) or url
            listings.append(
                Listing(
                    id=url,
                    title=title,
                    price=price,
                    url=url,
                    posted_at=None,
                    source=self.name,
                )
            )
        return listings
