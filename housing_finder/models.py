from dataclasses import dataclass
from datetime import datetime
from typing import Optional


@dataclass
class Listing:
    """A single rental listing, normalized across sources."""

    id: str
    title: str
    price: Optional[int]
    url: str
    posted_at: Optional[datetime]
    source: str
    lat: Optional[float] = None
    lon: Optional[float] = None
    distance_km: Optional[float] = None
