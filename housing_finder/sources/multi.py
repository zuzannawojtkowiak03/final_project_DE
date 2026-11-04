import logging
from typing import List

from housing_finder.models import Listing
from housing_finder.sources.base import ListingSource

logger = logging.getLogger("housing_finder")


class MultiSource(ListingSource):
    """Combines several sources so the polling loop only has to deal with one."""

    name = "multi"

    def __init__(self, sources: List[ListingSource]):
        self.sources = sources

    def fetch_listings(self) -> List[Listing]:
        listings: List[Listing] = []
        for source in self.sources:
            try:
                listings.extend(source.fetch_listings())
            except Exception:
                logger.exception("%s: failed to fetch listings, skipping", source.name)
        return listings
