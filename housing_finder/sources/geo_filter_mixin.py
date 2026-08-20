from typing import List, Optional

from housing_finder.geo import haversine_km
from housing_finder.models import Listing


class GeoFilterMixin:
    """Shared distance-based filtering for ListingSource implementations.

    A subclass sets target_lat/target_lon/radius_km/require_geo (typically
    in __init__), calls compute_distance_km while building each Listing,
    and runs the final list through filter_by_geo before returning it.
    """

    target_lat: Optional[float] = None
    target_lon: Optional[float] = None
    radius_km: Optional[float] = None
    require_geo: bool = False

    def compute_distance_km(
        self, lat: Optional[float], lon: Optional[float]
    ) -> Optional[float]:
        if lat is None or lon is None or self.target_lat is None or self.target_lon is None:
            return None
        return haversine_km(lat, lon, self.target_lat, self.target_lon)

    def _passes_geo_filter(self, listing: Listing) -> bool:
        if self.target_lat is None or self.target_lon is None or self.radius_km is None:
            return True
        if listing.distance_km is None:
            return not self.require_geo
        return listing.distance_km <= self.radius_km

    def filter_by_geo(self, listings: List[Listing]) -> List[Listing]:
        return [listing for listing in listings if self._passes_geo_filter(listing)]
