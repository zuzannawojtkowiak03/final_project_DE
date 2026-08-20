from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from housing_finder.models import Listing
from housing_finder.notifier.telegram_notifier import TelegramNotifier


def make_listing(**overrides) -> Listing:
    defaults = dict(
        id="https://newyork.craigslist.org/brk/apa/d/x/1.html",
        title="Sunny 2BR near park",
        price=2150,
        url="https://newyork.craigslist.org/brk/apa/d/x/1.html",
        posted_at=datetime(2026, 8, 20, 9, 15, tzinfo=timezone.utc),
        source="craigslist",
    )
    defaults.update(overrides)
    return Listing(**defaults)


@patch("housing_finder.notifier.telegram_notifier.requests.post")
def test_send_listing_calls_telegram_api(mock_post):
    mock_post.return_value = MagicMock(status_code=200)
    notifier = TelegramNotifier(bot_token="TOKEN", chat_id="CHAT")

    notifier.send_listing(make_listing())

    mock_post.assert_called_once()
    url, kwargs = mock_post.call_args[0][0], mock_post.call_args[1]
    assert url == "https://api.telegram.org/botTOKEN/sendMessage"
    assert kwargs["data"]["chat_id"] == "CHAT"
    assert "Sunny 2BR near park" in kwargs["data"]["text"]
    assert "$2,150" in kwargs["data"]["text"]


@patch("housing_finder.notifier.telegram_notifier.requests.post")
def test_send_listing_formats_missing_price(mock_post):
    mock_post.return_value = MagicMock(status_code=200)
    notifier = TelegramNotifier(bot_token="TOKEN", chat_id="CHAT")

    notifier.send_listing(make_listing(price=None))

    text = mock_post.call_args[1]["data"]["text"]
    assert "Price n/a" in text


@patch("housing_finder.notifier.telegram_notifier.requests.post")
def test_send_listing_raises_on_http_error(mock_post):
    response = MagicMock()
    response.raise_for_status.side_effect = RuntimeError("boom")
    mock_post.return_value = response
    notifier = TelegramNotifier(bot_token="TOKEN", chat_id="CHAT")

    try:
        notifier.send_listing(make_listing())
        assert False, "expected RuntimeError to propagate"
    except RuntimeError:
        pass
