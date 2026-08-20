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
  break every time a site's markup changes. Defaults to
  `amsterdam.craigslist.org`, with an optional distance filter (see below).
- `geo.py` — Haversine distance helper, plus the default target coordinates
  (UvA Faculty of Economics and Business, Roeterseiland campus).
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
   `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`. Search filters default to
   Amsterdam apartments within 3 km of the UvA business school
   (`CRAIGSLIST_SUBDOMAIN=amsterdam`, `TARGET_LAT`/`TARGET_LON`/`RADIUS_KM`)
   — adjust `SEARCH_QUERY`, `MIN_PRICE`, `MAX_PRICE`, `BEDROOMS` as needed.

## Location filtering

Only listings within `RADIUS_KM` of `TARGET_LAT`/`TARGET_LON` are notified
about. The catch: most Craigslist posts don't carry a map pin, so a listing
with no coordinates is kept by default (there's no way to know how far it
is) rather than silently dropped — set `REQUIRE_GEO_MATCH=true` in `.env` to
instead only notify about listings that are confirmed to be in range.

Craigslist's Amsterdam coverage is thin compared to Dutch-specific sites
like Pararius, Kamernet, or HousingAnywhere. It was chosen here because it
publishes a public, stable RSS feed that this program can poll directly —
most Dutch rental sites don't, and scraping their HTML would be both fragile
and against their terms of service. Swapping in another source later just
means implementing `ListingSource.fetch_listings()` for it (see
`sources/base.py`); the geo-filtering and dedup logic in `main.py` doesn't
change.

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
