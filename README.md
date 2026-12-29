<h1 align="center">XShare Scraper</h1>
<p align="center"><b>Scheduled ingestion service · Multi-source connectors · Supabase synchronization</b></p>
<p align="center">Python 3.12 · Playwright · APScheduler · Supabase · Flask</p>

## Overview

Built as part of the XShare Software Development Internship (Jan–Apr 2026), this service consolidates external career opportunities into PostgreSQL, automatically refreshes configured sources and deduplicates listings by stable source URL. The React companion provides the user-facing presentation.


Python 3.12 ingestion service for XShare. Playwright handles browser-dependent sources; Requests handles direct HTTP sources; Apify tasks supply LinkedIn and Indeed jobs. APScheduler runs every six hours, with an optional startup run. Flask/Waitress exposes health and authenticated operational endpoints.

## Architecture

```mermaid
flowchart LR
    S["Authorized sources / Apify tasks"] --> C["Source-specific connectors"]
    A["APScheduler: six-hour cadence"] --> C
    C --> V["Normalize, deduplicate and batch upsert"]
    V --> D[("Supabase PostgreSQL")]
    D --> W["XShare Dashboard"]
    H["Flask health / protected trigger"] --> A
```

### Connector scope

| Source category | Connectors |
|---|---|
| Hackathons | Unstop, Devfolio, Devpost, HackerEarth |
| Internships | Unstop internships |
| Scholarships | Buddy4Study |
| Jobs | LinkedIn and Indeed via authorized Apify tasks |

Only explicitly enabled, authorized sources run. No public live ingestion claim is made; refer to the configuration and verification steps below.

Companion frontend: [XShare Dashboard](https://github.com/shayantanghosh-dev/XShare-Dashboard).

## Technology stack

Python 3.12, Playwright, Requests, BeautifulSoup, feedparser, Supabase, APScheduler, Flask, Waitress and Docker. Apify integrations are optional and require authorized tasks.

## Project structure

```text
connectors/        Source-specific ingestion modules
utils/             Supabase client and synchronization helpers
main_scheduler.py  Scheduling and operational HTTP endpoints
tests/             Synchronization unit tests
Dockerfile         Container runtime and Chromium dependencies
```

## Local setup (Windows)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m pip check
.\.venv\Scripts\python.exe -m playwright install chromium
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

Copy `.env.example` to `.env`. Set the Supabase URL and server-side key (never put this key in the frontend). Use a dedicated demo database; review the dashboard repository's SQL files. Configure a long random `TRIGGER_SECRET` for operational endpoints. Optional Apify token and task IDs must belong to your authorized account; blank task IDs skip jobs. Keep `ENABLE_SCRAPING=false` until database verification is complete. To enable scheduled ingestion, set `ENABLE_SCRAPING=true` and list only verified and authorized sources in `ENABLED_SOURCES` (comma-separated: `unstop-hackathons,devfolio,devpost,hackerearth,unstop-internships,buddy4study,linkedin,indeed`). Startup runs are off unless `SCRAPE_ON_STARTUP=true`; otherwise the scheduler waits for the first six-hour interval or a server-side authenticated trigger. Never put `TRIGGER_SECRET` in the frontend. If you plan continuous scheduled ingestion, a service that sleeps on idle is not a reliable scheduler. Direct connector scripts can write independently of this scheduler flag; do not run them against production.

```powershell
.\.venv\Scripts\python.exe test_connection.py
.\.venv\Scripts\python.exe main_scheduler.py
```

GET `/` is a public health check that reports whether scraping is enabled; GET `/status` and POST `/scrape` require `X-Trigger-Secret`. With scraping disabled, authorized POST returns 503; when enabled, it returns 202 or 409 if busy. Run one scheduler instance only (the lock is process-local).

## Docker

```powershell
docker build -t xshare-scraper .
docker run --rm --env-file .env -p 127.0.0.1:8080:8080 xshare-scraper
```

In a second terminal: `Invoke-RestMethod http://localhost:8080/`. Docker installs Chromium and Linux dependencies at build time. On Render use a Docker web service, configure environment variables in the dashboard, and set health check path `/`. Enable scraping only after testing with a disposable database and confirming source permissions, terms and Apify costs.

## Data integrity

Records are deduplicated and upserted using URL (scholarships: detail_url). These columns need unique constraints. Existing rows are retained when absent from a scrape; absence is not proof of expiry. This deliberately trades automatic deletion for safety. Implement verified expiry/retention separately. Partial batches can still commit before a later batch fails; counts are not transactional. Source APIs can change, and some connectors can return incomplete or empty results. Live source behavior is not verified by offline tests.

Dependencies are bounded where appropriate but not fully locked or security-audited in this delivery. Run a Python dependency audit (e.g. pip-audit in a separate tooling environment) and record tested versions before deployment.

## Operational verification and release status

Synchronization and scheduler-configuration unit tests cover deduplication and explicit source opt-in. Python syntax checks, Docker build and health endpoint checks were reported as passing during development. Live ingestion, Chromium source interactions and Apify integrations require further verification. No active hosted deployment is claimed.

---

<p align="center"><sub>Built by <a href="https://github.com/shayantanghosh-dev">Shayantan Ghosh</a> · XShare internship engineering project</sub></p>
