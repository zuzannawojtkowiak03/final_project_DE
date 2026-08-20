# housing_finder

A small program that polls rental listings and pings you on Telegram the
moment a new one appears — the same idea as apps like RentSlam, minus the
subscription.

## ⚠️ Read this before running it

Five sources are wired up: **Craigslist, Pararius, Funda, Kamernet, and
HousingAnywhere**. Only Craigslist is built against something verified —
its public RSS feed, which is a stable, documented format. The other four
are HTML scrapers written from general knowledge of how those sites are
usually structured, **not confirmed against the live sites** — the
environment this was built in has outbound network access to
`pararius.com`, `funda.nl`, `kamernet.nl`, and `housinganywhere.com`
blocked by policy, so there was no way to load a real page and check.

In practice this means: Pararius, Funda, Kamernet, and HousingAnywhere may
return zero listings until you fix their CSS selectors (see "Fixing a
broken scraper" below). Craigslist also has very thin actual coverage for
Amsterdam rentals — it's mostly there because it's the one part of this
program guaranteed to work out of the box, not because it's where Dutch
listings actually show up.

## How it works

```
build_source(settings)  ->  MultiSource  ->  SeenStore (dedup)  ->  TelegramNotifier
                          (each site's ListingSource)
```

- `sources/craigslist_rss.py` — pulls Craigslist's public search-results RSS
  feed and parses it into `Listing` objects. Verified structure.
- `sources/pararius.py`, `sources/funda.py`, `sources/kamernet.py`,
  `sources/housinganywhere.py` — HTML scrapers (requests + BeautifulSoup)
  for each site's search-results page. **Unverified selectors** — see the
  warning at the top of each file and "Fixing a broken scraper" below.
  Kamernet and HousingAnywhere in particular are React apps, so a plain
  HTTP GET may return an empty page shell with no listings in the raw HTML
  at all, in which case scraping needs a headless browser (e.g. Playwright)
  instead — not something this version does.
- `sources/multi.py` — `MultiSource` combines all enabled sources into one;
  if one site's scraper throws (blocked, selectors broken, site down), the
  others still run.
- `sources/factory.py` — builds the right set of sources from `Settings`.
- `sources/geo_filter_mixin.py` — shared distance-filtering logic used by
  every source.
- `geo.py` — Haversine distance helper, plus the default target coordinates
  (UvA Faculty of Economics and Business, Roeterseiland campus).
- `sources/price_parsing.py` — parses Dutch-formatted prices ("€ 1.500 per
  maand", period as thousands separator) into whole euros.
- `storage/seen_store.py` — a tiny SQLite table of listing IDs already
  notified about, so you don't get pinged twice for the same listing.
- `notifier/telegram_notifier.py` — sends a formatted message to a Telegram
  chat via the Bot API.
- `main.py` — polls the combined source on an interval, notifies about
  anything new.

Adding another site means implementing `ListingSource.fetch_listings()` (or
subclassing `HTMLListingSource` if it's a scraper) and registering it in
`sources/factory.py` — the dedup, geo-filter, and notification layers don't
change.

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
   (`TARGET_LAT`/`TARGET_LON`/`RADIUS_KM`) — adjust `SEARCH_QUERY`,
   `MIN_PRICE`, `MAX_PRICE`, `BEDROOMS` as needed.

4. Run `python -m housing_finder.main --once` and check the log output —
   any source that logs "parsed 0 listings" needs its selectors fixed (see
   below) before it's actually useful. Once you know which sources work,
   set `ENABLED_SOURCES` in `.env` to just those, so the polling loop isn't
   wasting requests on broken scrapers.

## Fixing a broken scraper

Each scraper file (`sources/pararius.py`, `sources/funda.py`,
`sources/kamernet.py`, `sources/housinganywhere.py`) has a `SELECTORS` dict
at the top — that's the only part that should need changing.

1. Open that site's search-results page for Amsterdam in a real browser.
2. Right-click a single listing card → **Inspect**.
3. Find the repeating container element (the thing that wraps one listing —
   usually a `<li>`, `<div>`, or `<a>` that repeats once per card). Note its
   tag and class/attribute — that's the new `"listing"` selector.
4. Within that element, find the title/link and the price, and note their
   selectors the same way.
5. Update the `SELECTORS` dict in the corresponding file and re-run
   `python -m housing_finder.main --once`.
6. If the listing container isn't in the page source at all (view source,
   not devtools — devtools shows the DOM *after* JavaScript ran), the site
   renders listings client-side and this scraping approach won't work;
   that's the case flagged as likely for Kamernet and HousingAnywhere.

## Location filtering

Only listings within `RADIUS_KM` of `TARGET_LAT`/`TARGET_LON` are notified
about. The catch: most listings don't carry map coordinates through the
search-results page, so one with no coordinates is kept by default (there's
no way to know how far it is) rather than silently dropped — set
`REQUIRE_GEO_MATCH=true` in `.env` to instead only notify about listings
confirmed to be in range. Currently only the Craigslist source ever
populates coordinates (from `<geo:lat>`/`<geo:long>` in its RSS); the four
scrapers don't extract a location, so their listings always pass the filter
unless `REQUIRE_GEO_MATCH=true`, in which case they'd always be dropped.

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

Tests for the four scrapers run `parse_listings()` against small fixture
HTML files built to match each `SELECTORS` dict — they confirm the parsing
*logic* is correct, not that the selectors match the real site.
