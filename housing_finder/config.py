import os
from dataclasses import dataclass, field
from typing import List, Optional

from dotenv import load_dotenv

from housing_finder.geo import UVA_BUSINESS_SCHOOL_LAT, UVA_BUSINESS_SCHOOL_LON

load_dotenv()

ALL_SOURCE_NAMES = ["craigslist", "pararius", "funda", "kamernet", "housinganywhere"]


@dataclass
class Settings:
    telegram_bot_token: str
    telegram_chat_id: str
    craigslist_subdomain: str = "amsterdam"
    search_query: str = ""
    min_price: Optional[int] = None
    max_price: Optional[int] = None
    bedrooms: Optional[int] = None
    target_lat: Optional[float] = UVA_BUSINESS_SCHOOL_LAT
    target_lon: Optional[float] = UVA_BUSINESS_SCHOOL_LON
    radius_km: Optional[float] = 3.0
    require_geo: bool = False
    enabled_sources: List[str] = field(default_factory=lambda: list(ALL_SOURCE_NAMES))
    poll_interval_seconds: int = 120
    db_path: str = "housing_finder/data/seen.sqlite3"

    @classmethod
    def from_env(cls) -> "Settings":
        token = os.environ.get("TELEGRAM_BOT_TOKEN")
        chat_id = os.environ.get("TELEGRAM_CHAT_ID")
        if not token or not chat_id:
            raise RuntimeError(
                "TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID must be set "
                "(copy housing_finder/.env.example to .env and fill them in)"
            )

        def int_or_none(name: str) -> Optional[int]:
            value = os.environ.get(name)
            return int(value) if value else None

        def float_or(name: str, default: Optional[float]) -> Optional[float]:
            value = os.environ.get(name)
            return float(value) if value else default

        return cls(
            telegram_bot_token=token,
            telegram_chat_id=chat_id,
            craigslist_subdomain=os.environ.get("CRAIGSLIST_SUBDOMAIN", "amsterdam"),
            search_query=os.environ.get("SEARCH_QUERY", ""),
            min_price=int_or_none("MIN_PRICE"),
            max_price=int_or_none("MAX_PRICE"),
            bedrooms=int_or_none("BEDROOMS"),
            target_lat=float_or("TARGET_LAT", UVA_BUSINESS_SCHOOL_LAT),
            target_lon=float_or("TARGET_LON", UVA_BUSINESS_SCHOOL_LON),
            radius_km=float_or("RADIUS_KM", 3.0),
            require_geo=os.environ.get("REQUIRE_GEO_MATCH", "false").lower() == "true",
            enabled_sources=_parse_enabled_sources(os.environ.get("ENABLED_SOURCES")),
            poll_interval_seconds=int(os.environ.get("POLL_INTERVAL_SECONDS", "120")),
            db_path=os.environ.get("DB_PATH", "housing_finder/data/seen.sqlite3"),
        )


def _parse_enabled_sources(raw: Optional[str]) -> List[str]:
    if not raw:
        return list(ALL_SOURCE_NAMES)
    names = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = set(names) - set(ALL_SOURCE_NAMES)
    if unknown:
        raise RuntimeError(
            f"ENABLED_SOURCES has unknown source(s): {sorted(unknown)}. "
            f"Valid names: {ALL_SOURCE_NAMES}"
        )
    return names
