from abc import ABC, abstractmethod
from typing import List

from housing_finder.models import Listing


class ListingSource(ABC):
    """A pluggable source of rental listings.

    Implement this to add a new site: return the listings currently visible
    for the configured search. The caller handles dedup against past runs.
    """

    name: str

    @abstractmethod
    def fetch_listings(self) -> List[Listing]:
        raise NotImplementedError
