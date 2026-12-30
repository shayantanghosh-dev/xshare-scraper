<h1 align="center">XShare Scraper</h1>
<p align="center"><b>Multi-source opportunity ingestion · Scheduled synchronization · Auditable data quality</b><br/>Python pipeline and operational service for the XShare career opportunity dashboard.</p>
<p align="center">
  <a href="https://xshare-dashboard.vercel.app/"><img src="https://img.shields.io/badge/Live_Pipeline_Tour-4F46E5?style=flat-square&logo=vercel&logoColor=white" alt="Live pipeline tour"/></a>
  <a href="https://github.com/shayantanghosh-dev/xshare-scraper/actions/workflows/ci.yml"><img src="https://github.com/shayantanghosh-dev/xshare-scraper/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"/></a>
  <a href="https://www.python.org/"><img src="https://img.shields.io/badge/Python_3.12-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python"/></a>
  <a href="https://playwright.dev/python/"><img src="https://img.shields.io/badge/Playwright-2EAD33?style=flat-square&logo=playwright&logoColor=white" alt="Playwright"/></a>
  <a href="https://supabase.com/"><img src="https://img.shields.io/badge/Supabase-3ECF8E?style=flat-square&logo=supabase&logoColor=black" alt="Supabase"/></a>
  <a href="https://apscheduler.readthedocs.io/"><img src="https://img.shields.io/badge/APScheduler-475569?style=flat-square" alt="APScheduler"/></a>
  <a href="https://flask.palletsprojects.com/"><img src="https://img.shields.io/badge/Flask-000000?style=flat-square&logo=flask&logoColor=white" alt="Flask"/></a>
  <a href="https://www.docker.com/"><img src="https://img.shields.io/badge/Docker-2496ED?style=flat-square&logo=docker&logoColor=white" alt="Docker"/></a>
</p>

[![Live XShare synthetic ingestion report](docs/screenshots/pipeline.jpg)](docs/screenshots/pipeline.jpg)

## Overview

Built during my Software Development Internship at XShare (Jan–Apr 2026), this service is the ingestion layer of the XShare career opportunity product. It separates source-specific acquisition, validation and deduplication, database persistence and scheduling from the React user interface. The scheduled service is configured for a six-hour refresh interval when enabled; individual connectors can use browser automation, direct HTTP or authorized Apify tasks.

**[Explore the pipeline demo](https://xshare-dashboard.vercel.app/)** · [Offline demo](#offline-demo) · [Architecture](#architecture) · [Data integrity](#data-integrity) · [Local setup](#local-development) · [API](#operational-api) · [Testing](#verification) · [Deployment](#docker-deployment) · [Release readiness](docs/RELEASE_READINESS.md) · [Dashboard](https://github.com/shayantanghosh-dev/XShare-Dashboard)

## Offline demo

Open the [live dashboard](https://xshare-dashboard.vercel.app/), select **Explore sample workspace**, then **Pipeline**. The report shows an actual execution of the synchronization helper against a synthetic in-memory database. It is reproducible without credentials, paid APIs, external websites or database writes.

```bash
git clone https://github.com/shayantanghosh-dev/xshare-scraper.git
cd xshare-scraper
python demo_pipeline.py --output pipeline-report.json
python -m unittest discover -s tests -v
```

| Category | Received | Inserted | Duplicate | Rejected | Replay inserts |
|---|---:|---:|---:|---:|---:|
| Hackathons | 5 | 3 | 1 | 1 | 0 |
| Internships | 5 | 3 | 1 | 1 | 0 |
| Jobs | 6 | 4 | 1 | 1 | 0 |
| Scholarships | 5 | 3 | 1 | 1 | 0 |
| **Total** | **21** | **13** | **4** | **4** | **0** |

The second run reports 13 updates and zero deletions, preserving stable keys. The [committed dashboard report](https://github.com/shayantanghosh-dev/XShare-Dashboard/blob/main/src/demo/pipeline-report.json) powers the fictional sample listings. GitHub Actions generates a downloadable artifact after each successful offline-pipeline run, retained seven days.

## Architecture

```mermaid
flowchart LR
  A["Authorized source / Apify task"] --> B["Source adapter"]
  T["APScheduler: every 6 hours"] --> B
  H["Flask health / protected trigger"] --> T
  B --> V["Validate URL and normalize"]
  V --> Q["Deduplicate and batch upsert"]
  Q --> D[("Supabase PostgreSQL")]
  D --> W["React dashboard"]
  F["Synthetic fixture input"] --> Q
  Q -. "Offline demo only" .-> M["In-memory sink + JSON report"]
```

### Connector scope

| Category | Existing connector coverage |
|---|---|
| Hackathons | Unstop, Devfolio, Devpost, HackerEarth |
| Internships | Unstop internships |
| Scholarships | Buddy4Study |
| Jobs | LinkedIn and Indeed through optional authorized Apify tasks |

These are implemented connector paths, not a claim of current source availability or permission. Only verified, authorized, explicitly enabled sources should run.

## Data integrity

- Validate HTTP(S) URL keys, reject malformed URLs, credentials and invalid ports, and ignore non-record inputs.
- Deduplicate by exact URL (scholarships: `detail_url`), retaining the last distinct record per key.
- Read existing keys and batch upsert with a database unique constraint; count inserts and updates.
- Retain records absent from a subsequent scrape. Absence does not prove expiry; do not automatically delete listings.
- Reject invalid batch size and propagate database failures. Batches are not transactional across the entire run; a later failure can leave earlier batches committed.
- Process-local locking prevents overlap between scheduled and manual runs within one scheduler instance.

## Local development

The offline demo requires only Python 3.12's standard library. To run the actual scheduler, install dependencies in a dedicated environment:

```bash
python -m venv .venv
source .venv/bin/activate # Windows PowerShell: .\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip check
python -m playwright install chromium
python -m unittest discover -s tests -v
```

Copy `.env.example` to `.env`. Configure privately in your runtime, never in source control:

| Variable | Purpose |
|---|---|
| `SUPABASE_URL`, `SUPABASE_KEY` | Server-side database access; dedicate a disposable database for tests |
| `TRIGGER_SECRET` | Long random secret required by operational endpoints |
| `ENABLE_SCRAPING` | Defaults to false |
| `ENABLED_SOURCES` | Explicit authorized source allowlist |
| `SCRAPE_ON_STARTUP` | Defaults to false |
| `APIFY_TOKEN`, task IDs | Optional; configure only authorized tasks with known costs |
| `ALLOWED_ORIGIN` | Optional, restricted operational caller origin |

Allowed source IDs: `unstop-hackathons,devfolio,devpost,hackerearth,unstop-internships,buddy4study,linkedin,indeed`. Keep scraping disabled until source authorization, schema and cost controls are confirmed. Direct connector scripts can write independently; do not run those against production without review.

```bash
python test_connection.py
python main_scheduler.py
```

## Operational API

| Endpoint | Access | Purpose |
|---|---|---|
| `GET /` | Public health | Service state and whether scraping is enabled |
| `GET /status` | `X-Trigger-Secret` | Last run summary and current status |
| `POST /scrape` | `X-Trigger-Secret` | Start an authorized run; 202 accepted, 409 busy or 503 disabled |

Never place the trigger secret or Supabase server-side key in frontend code. Run one scheduler instance because locking and the 30 protected requests/minute per-client limit are process-local. A 429 response includes Retry-After. Operational logs include generated correlation IDs, endpoint, status and duration, not request credentials.

## Docker deployment

```bash
docker build -t xshare-scraper .
docker run --rm --env-file .env -p 127.0.0.1:8080:8080 xshare-scraper
```

Use the root health endpoint for monitoring. An idle-sleep free web service is not a reliable continuous six-hour scheduler. The public portfolio demo is the static Vercel dashboard and generated fixture report; **no active external scraping service is claimed**. Actual continuous ingestion requires an authorized environment with reliable scheduling and credentials.

## Repository structure

```text
connectors/         Source-specific adapters
utils/              Supabase client, configuration and sync logic
fixtures/           Fictional listings used in offline validation
demo_pipeline.py    Deterministic fixture transformation and replay
main_scheduler.py   Scheduler and protected operational API
tests/              Unit and pipeline regression tests
Dockerfile          Runtime and Chromium installation
.github/            Offline CI and report artifact
```

## Verification

The companion [dashboard's public live E2E run](https://github.com/shayantanghosh-dev/XShare-Dashboard/actions/runs/52794991998) passed 72 checks with one explicit email-activation skip, including the synthetic pipeline report at four viewport sizes. The separately hosted dashboard is the recruiter-facing tour; the scraper's scheduler and external-source ingestion are intentionally not triggered against production during browser QA. See the scraper's own [CI](https://github.com/shayantanghosh-dev/xshare-scraper/actions/workflows/ci.yml) for isolated ingestion and scheduler API verification.

The CI checks scheduler opt-in and allowlists, duplicate/invalid URL handling, retention, failure propagation, deterministic report generation and idempotent replay. Python compilation covers connector and scheduler source. A separate CI job installs the runtime dependencies, checks dependency consistency and exercises the Flask health, authorization, disabled-trigger, accepted and busy response contracts with a mocked database and disabled external sources. Run the HTTP integration suite locally after installing requirements: `python -m unittest discover -s tests -p "integration_scheduler_api.py" -v`. The offline unit suite requires no third-party packages and benchmarks 11,000 synthetic records (10,000 unique plus 1,000 duplicates) across five runs with a five-second per-run regression budget. The separate weekly Python dependency audit and Dependabot configuration are intended to detect dependency advisories and compatible updates. [CI runs](https://github.com/shayantanghosh-dev/xshare-scraper/actions/workflows/ci.yml) · See the [20-control release readiness checklist](docs/RELEASE_READINESS.md) for security, testing, observability, operational limits and recovery procedures.

Live source behavior, actual browser-dependent source collection, external API usage and production database integration are not exercised by the offline test suite. Python requirements remain bounded rather than fully locked; review the scheduled dependency audit, resolve advisories and record tested versions before enabling live collection.

---

<p align="center"><sub>Built by <a href="https://github.com/shayantanghosh-dev">Shayantan Ghosh</a> · XShare internship engineering project</sub></p>
