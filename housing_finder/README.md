# housing_finder

A small program that polls rental listings and pings you on Telegram the
moment a new one appears — the same idea as apps like RentSlam, minus the
subscription.

## How it works

```
ListingSource.fetch_listings()  ->  SeenStore (dedup)  ->  TelegramNotifier
```

- `sources/craigslist_rss.py` — pulls Craigslist's public search-results RSS
  feed for apartment listings and parses it into `Listing` objects. RSS is
  used instead of HTML scraping because it's a stable format that doesn't
  break every time a site's markup changes.
- `storage/seen_store.py` — a tiny SQLite table of listing IDs already
  notified about, so you don't get pinged twice for the same listing.
- `notifier/telegram_notifier.py` — sends a formatted message to a Telegram
  chat via the Bot API.
- `main.py` — polls the source on an interval, notifies about anything new.

Adding a new site means implementing `ListingSource.fetch_listings()` in
`sources/` and swapping it in in `main.py` — the storage and notifier layers
don't change.

## Setup

1. Install dependencies:

   ```bash
   pip install -r housing_finder/requirements.txt
   ```

2. Create a Telegram bot and get your chat id:
   - Message [@BotFather](https://t.me/BotFather) on Telegram, run `/newbot`,
     and copy the token it gives you.
   - Message your new bot once (anything), then either visit
     `https://api.telegram.org/bot<TOKEN>/getUpdates` and read your chat id
     from the JSON, or message [@userinfobot](https://t.me/userinfobot) to
     get your id directly.

3. Copy `housing_finder/.env.example` to `.env` in the repo root and fill in
   `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, and your search filters
   (`CRAIGSLIST_SUBDOMAIN` — e.g. `newyork`, `losangeles`, `seattle` — plus
   `SEARCH_QUERY`, `MIN_PRICE`, `MAX_PRICE`, `BEDROOMS`).

## Run

```bash
# one check, then exit — good for testing your setup
python -m housing_finder.main --once

# keep running, polling every POLL_INTERVAL_SECONDS
python -m housing_finder.main
```

## Tests

```bash
pip install pytest
pytest housing_finder/tests
```
