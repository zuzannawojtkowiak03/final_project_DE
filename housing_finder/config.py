import os
from dataclasses import dataclass
from typing import Optional

from dotenv import load_dotenv

load_dotenv()


@dataclass
class Settings:
    telegram_bot_token: str
    telegram_chat_id: str
    craigslist_subdomain: str = "newyork"
    search_query: str = ""
    min_price: Optional[int] = None
    max_price: Optional[int] = None
    bedrooms: Optional[int] = None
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

        return cls(
            telegram_bot_token=token,
            telegram_chat_id=chat_id,
            craigslist_subdomain=os.environ.get("CRAIGSLIST_SUBDOMAIN", "newyork"),
            search_query=os.environ.get("SEARCH_QUERY", ""),
            min_price=int_or_none("MIN_PRICE"),
            max_price=int_or_none("MAX_PRICE"),
            bedrooms=int_or_none("BEDROOMS"),
            poll_interval_seconds=int(os.environ.get("POLL_INTERVAL_SECONDS", "120")),
            db_path=os.environ.get("DB_PATH", "housing_finder/data/seen.sqlite3"),
        )
