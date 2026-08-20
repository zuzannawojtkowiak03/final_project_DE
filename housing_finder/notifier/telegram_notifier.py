import requests

from housing_finder.models import Listing

TELEGRAM_API_URL = "https://api.telegram.org/bot{token}/sendMessage"


class TelegramNotifier:
    """Sends a Telegram message for each new listing via the Bot API."""

    def __init__(self, bot_token: str, chat_id: str):
        self.bot_token = bot_token
        self.chat_id = chat_id

    def send_listing(self, listing: Listing) -> None:
        response = requests.post(
            TELEGRAM_API_URL.format(token=self.bot_token),
            data={
                "chat_id": self.chat_id,
                "text": self._format_message(listing),
                "parse_mode": "HTML",
            },
            timeout=10,
        )
        response.raise_for_status()

    @staticmethod
    def _format_message(listing: Listing) -> str:
        price_str = f"${listing.price:,}" if listing.price is not None else "Price n/a"
        return (
            f"\U0001F3E0 <b>New listing</b>\n"
            f"{listing.title}\n"
            f"{price_str}\n"
            f"{listing.url}"
        )
