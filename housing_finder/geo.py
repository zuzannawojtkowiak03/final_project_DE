import math

# University of Amsterdam Faculty of Economics and Business (Roeterseiland
# campus, Roetersstraat 11) — approximate coordinates, used as the default
# point listings are measured against.
UVA_BUSINESS_SCHOOL_LAT = 52.3364
UVA_BUSINESS_SCHOOL_LON = 4.9106


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two lat/lon points, in kilometers."""
    earth_radius_km = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = (
        math.sin(dphi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    )
    return 2 * earth_radius_km * math.asin(math.sqrt(a))
