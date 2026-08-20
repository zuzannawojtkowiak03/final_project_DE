import os
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv

from housing_finder.geo import UVA_BUSINESS_SCHOOL_LAT, UVA_BUSINESS_SCHOOL_LON

load_dotenv()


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
            poll_interval_seconds=int(os.environ.get("POLL_INTERVAL_SECONDS", "120")),
            db_path=os.environ.get("DB_PATH", "housing_finder/data/seen.sqlite3"),
        )
