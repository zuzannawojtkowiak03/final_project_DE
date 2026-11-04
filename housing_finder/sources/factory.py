from housing_finder.config import Settings
from housing_finder.sources.base import ListingSource
from housing_finder.sources.craigslist_rss import CraigslistRSSSource
from housing_finder.sources.funda import FundaSource
from housing_finder.sources.housinganywhere import HousingAnywhereSource
from housing_finder.sources.kamernet import KamernetSource
from housing_finder.sources.multi import MultiSource
from housing_finder.sources.pararius import ParariusSource


def build_source(settings: Settings) -> ListingSource:
    """Builds the combined source for whichever sites are enabled in settings."""
    geo_kwargs = dict(
        target_lat=settings.target_lat,
        target_lon=settings.target_lon,
        radius_km=settings.radius_km,
        require_geo=settings.require_geo,
    )

    available = {
        "craigslist": lambda: CraigslistRSSSource(
            subdomain=settings.craigslist_subdomain,
            query=settings.search_query,
            min_price=settings.min_price,
            max_price=settings.max_price,
            bedrooms=settings.bedrooms,
            **geo_kwargs,
        ),
        "pararius": lambda: ParariusSource(**geo_kwargs),
        "funda": lambda: FundaSource(**geo_kwargs),
        "kamernet": lambda: KamernetSource(**geo_kwargs),
        "housinganywhere": lambda: HousingAnywhereSource(**geo_kwargs),
    }

    sources = [available[name]() for name in settings.enabled_sources]
    return MultiSource(sources)
