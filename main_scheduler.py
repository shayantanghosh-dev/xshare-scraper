"""
xShare Master Scheduler  (v7)
==============================
Single entry point — runs all scrapers on a fixed schedule.

  Every 6 hours:
    Hackathons   → Unstop, Devfolio, Devpost, HackerEarth
    Internships  → Unstop
    Scholarships → Buddy4Study
    Jobs         → LinkedIn (4 role tasks merged into 1 save),
                   Indeed  (via Apify — requires APIFY_TOKEN)

v7 change: LinkedIn jobs are now deduped across the 4 role tasks
in-memory before being written. Each job stores the list of roles
it matched in the `matched_roles` text[] column, so the frontend
keeps per-role filtering while the DB stops thrashing.

Environment variables required:
  SUPABASE_URL
  SUPABASE_KEY
  APIFY_TOKEN   ← LinkedIn & Indeed jobs (skipped gracefully if absent)
"""

import asyncio
import logging
import os
import sys
from datetime import datetime, timezone

# ── Flush stdout immediately so Render streams logs in real time ──────────────
sys.stdout.reconfigure(line_buffering=True)

# ── Silence noisy third-party loggers ─────────────────────────────────────────
for _noisy in (
    "httpx", "httpcore",
    "apscheduler.scheduler", "apscheduler.executors.default",
    "supabase", "postgrest",
    "anthropic",
):
    logging.getLogger(_noisy).setLevel(logging.WARNING)

logging.basicConfig(
    stream=sys.stdout,
    level=logging.WARNING,
    format="%(levelname)s  %(name)s  %(message)s",
    force=True,
)

sys.path.insert(0, os.path.dirname(__file__))

import pandas as pd
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger

# ── Connector imports ──────────────────────────────────────────────────────────
from connectors.unstop             import fetch_hackathons  as unstop_fetch
from connectors.devfolio           import fetch_hackathons  as devfolio_fetch
from connectors.devpost            import fetch_hackathons  as devpost_fetch
from connectors.hackerearth        import fetch_hackathons  as he_fetch
from connectors.unstop_internships import fetch_internships as unstop_intern_fetch
from connectors.buddy              import main              as buddy_main
from connectors.linkedin_jobs      import fetch_jobs        as linkedin_fetch
from connectors.indeed_jobs        import fetch_jobs        as indeed_fetch

from connectors.unstop             import save_to_supabase  as unstop_hack_save
from connectors.devpost            import save_to_supabase  as devpost_save
from connectors.hackerearth        import save_to_supabase  as he_save
from connectors.unstop_internships import save_to_supabase  as unstop_intern_save
from connectors.linkedin_jobs      import save_to_supabase  as linkedin_save
from connectors.indeed_jobs        import save_to_supabase  as indeed_save

from utils.supabase_client import supabase
from utils.scheduler_config import enabled_sources

BATCH_SIZE = 500
W          = 60
_run_count = 0

# ── LinkedIn Apify task IDs ────────────────────────────────────────────────────
LINKEDIN_TASKS = {
    "Software Engineer":    os.getenv("APIFY_LINKEDIN_SOFTWARE_TASK", ""),
    "Full Stack Developer": os.getenv("APIFY_LINKEDIN_FULLSTACK_TASK", ""),
    "Data Analyst":         os.getenv("APIFY_LINKEDIN_DATA_TASK", ""),
    "Frontend Developer":   os.getenv("APIFY_LINKEDIN_FRONTEND_TASK", ""),
}

# Combined slug under which all merged LinkedIn jobs live in the DB.
# Cleanup is scoped to this slug only — won't touch Indeed or anything else.
LINKEDIN_COMBINED_SLUG = "linkedin-india-all"


# ══════════════════════════════════════════════════════════════════════════════
#  OUTPUT HELPERS
# ══════════════════════════════════════════════════════════════════════════════

def _line(char: str = "═") -> str:
    return char * W

def _banner(text: str) -> None:
    print(f"\n{_line()}")
    print(f"  {text}")
    print(_line())

def _section(n: int, total: int, source: str, category: str) -> None:
    print(f"\n{_line('-')}")
    print(f"  [{n}/{total}]  {source}  —  {category}")
    print(_line('-'))

def _ok(msg: str) -> None:
    print(f"  ✓  {msg}")

def _warn(msg: str) -> None:
    print(f"  ⚠  {msg}")

def _fail(msg: str) -> None:
    print(f"  ✗  {msg}")

def _elapsed(t0: datetime) -> str:
    secs = round((datetime.now() - t0).total_seconds(), 1)
    return f"{secs}s"


# ══════════════════════════════════════════════════════════════════════════════
#  STARTUP CHECKS
# ══════════════════════════════════════════════════════════════════════════════

def _check_env() -> dict[str, bool]:
    checks = {
        "SUPABASE_URL": bool(os.environ.get("SUPABASE_URL")),
        "SUPABASE_KEY": bool(os.environ.get("SUPABASE_KEY")),
        "APIFY_TOKEN":  bool(os.environ.get("APIFY_TOKEN")),
    }
    missing = [k for k, ok in checks.items() if not ok]
    if missing:
        print()
        for k in missing:
            _warn(f"Env var not set: {k}")
        if "APIFY_TOKEN" in missing:
            _warn("LinkedIn & Indeed job scrapers will be SKIPPED until APIFY_TOKEN is set")
        print()
    return checks


# ══════════════════════════════════════════════════════════════════════════════
#  SUPABASE CLEANUP HELPER
# ══════════════════════════════════════════════════════════════════════════════

def _cleanup(table: str, source: str, current_urls: set) -> int:
    """Retain missing records: a scrape is not authoritative evidence of expiry."""
    return 0


# ══════════════════════════════════════════════════════════════════════════════
#  DEVFOLIO SAVE  (upsert + cleanup)
# ══════════════════════════════════════════════════════════════════════════════

def _save_devfolio(records: list) -> tuple[int, int, int]:
    records = [r for r in records if r.get("url")]
    if not records:
        _warn("No valid records to save.")
        return 0, 0, 0

    from utils.sync import sync_records
    return sync_records(supabase, "hackathons", records)


# ══════════════════════════════════════════════════════════════════════════════
#  SCHOLARSHIP SAVE  (upsert + cleanup)
# ══════════════════════════════════════════════════════════════════════════════

def _save_scholarships(df: pd.DataFrame) -> tuple[int, int, int]:
    if df is None or df.empty:
        _warn("No scholarship data to save.")
        return 0, 0, 0

    df = df.copy()
    df["scraped_at"] = datetime.now(timezone.utc).isoformat()
    df = df.where(pd.notna(df), other=None)

    keep_cols = [
        "name", "amount", "eligibility", "last_date",
        "category", "provider", "logo_url", "detail_url",
        "mode", "scraped_at",
    ]
    df      = df[[c for c in keep_cols if c in df.columns]]
    records = df.to_dict(orient="records")

    cleaned = [
        {k: (None if isinstance(v, float) and v != v else v) for k, v in row.items()}
        for row in records
    ]
    cleaned = [r for r in cleaned if r.get("detail_url")]

    if not cleaned:
        _warn("All records missing detail_url — nothing to save.")
        return 0, 0, 0

    from utils.sync import sync_records
    return sync_records(supabase, "scholarships", cleaned, key="detail_url")


# ══════════════════════════════════════════════════════════════════════════════
#  INDIVIDUAL SCRAPER RUNNERS
# ══════════════════════════════════════════════════════════════════════════════

def _run_unstop_hackathons() -> tuple[int, int, int]:
    async def job():
        data = await unstop_fetch(max_pages=20)
        if not data:
            return 0, 0, 0
        return unstop_hack_save(data, return_counts=True)
    return asyncio.run(job())


def _run_devfolio() -> tuple[int, int, int]:
    async def job():
        data = await devfolio_fetch(max_scrolls=20)
        return _save_devfolio(data)
    return asyncio.run(job())


def _run_devpost() -> tuple[int, int, int]:
    data = devpost_fetch(max_pages=60)
    if not data:
        return 0, 0, 0
    return devpost_save(data, return_counts=True)


def _run_hackerearth() -> tuple[int, int, int]:
    data = he_fetch()
    if not data:
        return 0, 0, 0
    return he_save(data, return_counts=True)


def _run_unstop_internships() -> tuple[int, int, int]:
    async def job():
        data = await unstop_intern_fetch(max_pages=50)
        if not data:
            return 0, 0, 0
        return unstop_intern_save(data, return_counts=True)
    return asyncio.run(job())


def _run_buddy4study() -> tuple[int, int, int]:
    async def job():
        return await buddy_main(
            modes    = ["OPEN", "CLOSED", "ALWAYS_OPEN"],
            output   = None,
            headless = True,
            debug    = False,
        )
    df = asyncio.run(job())
    if df is not None and not df.empty and "mode" in df.columns:
        breakdown = df["mode"].value_counts().to_dict()
        print(f"  Fetched {len(df)} scholarships  {breakdown}")
    return _save_scholarships(df)


# ── LinkedIn: combined runner ─────────────────────────────────────────────────
#
# Fetches all 4 role tasks, dedupes by URL across them, and tags each surviving
# job with the list of roles it matched. The save is done once under a single
# combined task_slug so cleanup is consistent and the DB no longer thrashes the
# task_slug field for jobs that appear in multiple role searches.

def _run_linkedin_all() -> tuple[int, int, int]:
    if not os.environ.get("APIFY_TOKEN"):
        _warn("Skipped — APIFY_TOKEN not set")
        return 0, 0, 0

    combined: dict[str, tuple[dict, list[str]]] = {}   # url → (raw_item, [roles])
    fetched_total = 0

    for role, task_id in LINKEDIN_TASKS.items():
        if not task_id:
            _warn(f"No Apify task configured for {role}")
            continue
        print(f"  Task: {role}")
        try:
            raw = linkedin_fetch(task_id=task_id)
        except Exception as e:
            _warn(f"    {role} fetch failed: {e}")
            continue

        if not raw:
            _warn(f"    {role}: no data returned")
            continue

        fetched_total += len(raw)
        added = 0
        for item in raw:
            url = (
                item.get("jobUrl")
                or item.get("url")
                or item.get("applyUrl")
                or ""
            )
            url = url.strip() if isinstance(url, str) else ""
            if not url:
                continue
            if url in combined:
                # Existing job — just record that this role also matched it
                if role not in combined[url][1]:
                    combined[url][1].append(role)
            else:
                combined[url] = (item, [role])
                added += 1
        print(f"    → {len(raw)} fetched, {added} unique-after-merge")

    if not combined:
        _warn("  No LinkedIn jobs across any task")
        return 0, 0, 0

    # Attach matched_roles to each raw item — linkedin_jobs._normalise reads it
    raw_items = []
    for url, (item, roles) in combined.items():
        item["_matched_roles"] = roles
        raw_items.append(item)

    print(
        f"  Combined: {len(raw_items)} unique jobs "
        f"from {fetched_total} fetched across {len(LINKEDIN_TASKS)} tasks "
        f"({fetched_total - len(raw_items)} cross-task duplicates merged)"
    )

    new, updated, deleted = linkedin_save(raw_items, task_id=LINKEDIN_COMBINED_SLUG)
    _ok(f"{new} new  ·  {updated} updated  ·  {deleted} removed")
    return new, updated, deleted


# ── Indeed ─────────────────────────────────────────────────────────────────────

def _run_indeed_jobs() -> tuple[int, int, int]:
    if not os.environ.get("APIFY_TOKEN"):
        _warn("Skipped — APIFY_TOKEN not set")
        return 0, 0, 0
    if not os.environ.get("APIFY_INDEED_TASK"):
        _warn("No Indeed Apify task configured")
        return 0, 0, 0
    raw = indeed_fetch()
    if not raw:
        _warn("No data returned from Apify")
        return 0, 0, 0
    new, updated, deleted = indeed_save(raw)
    _ok(f"{new} new  ·  {updated} updated  ·  {deleted} removed")
    return new, updated, deleted


# ══════════════════════════════════════════════════════════════════════════════
#  SCRAPER REGISTRY  (runs every 6 hours)
# ══════════════════════════════════════════════════════════════════════════════

SCRAPERS = {
    "unstop-hackathons": ("Unstop", "Hackathons", _run_unstop_hackathons),
    "devfolio": ("Devfolio", "Hackathons", _run_devfolio),
    "devpost": ("Devpost", "Hackathons", _run_devpost),
    "hackerearth": ("HackerEarth", "Hackathons", _run_hackerearth),
    "unstop-internships": ("Unstop", "Internships", _run_unstop_internships),
    "buddy4study": ("Buddy4Study", "Scholarships", _run_buddy4study),
    "linkedin": ("LinkedIn (all)", "Jobs", _run_linkedin_all),
    "indeed": ("Indeed", "Jobs", _run_indeed_jobs),
}


# ══════════════════════════════════════════════════════════════════════════════
#  ISOLATED RUNNER  (catches exceptions so one failure doesn't abort the rest)
# ══════════════════════════════════════════════════════════════════════════════

def _run_isolated(
    index: int, total: int, name: str, category: str, fn
) -> tuple[int, int, int] | None:
    _section(index, total, name, category)
    t0 = datetime.now()
    try:
        result = fn()
        print(f"  Done in {_elapsed(t0)}")
        return result
    except Exception as exc:
        _fail(f"{name} ({category}) failed after {_elapsed(t0)}: {type(exc).__name__}")
        return None


# ══════════════════════════════════════════════════════════════════════════════
#  MASTER JOB
# ══════════════════════════════════════════════════════════════════════════════

def run_all_scrapers(trigger: str = "schedule") -> dict:
    global _run_count
    if not ENABLE_SCRAPING:
        raise RuntimeError("Scraping disabled")
    active = [SCRAPERS[source_id] for source_id in ENABLED_SOURCES]
    _run_count += 1

    ts    = datetime.now().strftime("%Y-%m-%d  %H:%M:%S")
    start = datetime.now()
    _banner(f"RUN #{_run_count}   {ts}   (trigger: {trigger})")

    category_totals: dict[str, dict] = {}
    for _, cat, _ in active:
        if cat not in category_totals:
            category_totals[cat] = {"new": 0, "updated": 0, "removed": 0}

    failed: list[str] = []

    for i, (name, category, fn) in enumerate(active, 1):
        result = _run_isolated(i, len(active), name, category, fn)
        if result is None:
            failed.append(f"{name} ({category})")
        else:
            new, updated, removed = result
            category_totals[category]["new"]     += new
            category_totals[category]["updated"] += updated
            category_totals[category]["removed"] += removed

    elapsed = round((datetime.now() - start).total_seconds())
    col_w   = max((len(c) for c in category_totals), default=0)

    _banner(f"SUMMARY   {elapsed}s total")
    for cat, t in category_totals.items():
        print(
            f"  {cat:<{col_w}}   "
            f"{t['new']:>4} new   "
            f"{t['updated']:>4} updated   "
            f"{t['removed']:>3} removed"
        )

    if failed:
        print(f"\n  Failed scrapers:")
        for s in failed:
            print(f"    ✗  {s}")

    print(f"\n  Next scheduled run in 6 hours.\n")

    return {
        "run_count": _run_count,
        "trigger":   trigger,
        "started_at":  start.isoformat(),
        "finished_at": datetime.now().isoformat(),
        "duration_s":  elapsed,
        "totals":      category_totals,
        "failed":      failed,
    }


# ══════════════════════════════════════════════════════════════════════════════
#  GUARDED RUNNER  (manual trigger + schedule share one lock so they never overlap)
# ══════════════════════════════════════════════════════════════════════════════

import threading
import hmac

_run_lock = threading.Lock()
_status = {
    "running":      False,
    "trigger":      None,      # "schedule" | "manual" | "startup"
    "started_at":   None,
    "finished_at":  None,
    "last_summary": None,      # dict returned by run_all_scrapers()
    "last_error":   None,
}


def _guarded_run(trigger: str, reserved: bool = False) -> bool:
    """Run all scrapers if not already running. Returns True if it actually ran,
    False if a run was already in progress (so it was skipped)."""
    if not reserved and not _run_lock.acquire(blocking=False):
        _warn(f"Run requested (trigger: {trigger}) but a scrape is already in progress — skipped.")
        return False
    try:
        _status.update(
            running     = True,
            trigger     = trigger,
            started_at  = datetime.now().isoformat(),
            finished_at = None,
            last_error  = None,
        )
        try:
            summary = run_all_scrapers(trigger=trigger)
            _status["last_summary"] = summary
        except Exception as exc:                       # safety net — keep the service alive
            _status["last_error"] = type(exc).__name__
            _fail(f"Run crashed (trigger: {trigger}): {type(exc).__name__}")
        return True
    finally:
        _status.update(running=False, finished_at=datetime.now().isoformat())
        _run_lock.release()


def _run_in_background(trigger: str) -> bool:
    """Kick off a guarded run in a daemon thread. Returns False if one is already
    running (so the caller can respond 409), True if a new run was started."""
    if not _run_lock.acquire(blocking=False):
        return False
    _status.update(running=True, trigger=trigger)
    try:
        t = threading.Thread(target=_guarded_run, args=(trigger, True), daemon=True)
        t.start()
    except Exception:
        _status["running"] = False
        _run_lock.release()
        raise
    return True


# ══════════════════════════════════════════════════════════════════════════════
#  WEB SERVICE  (exposes a manual trigger so you don't have to wait 6 hours)
# ══════════════════════════════════════════════════════════════════════════════
#
#   GET  /         → health check
#   GET  /status   → { running, trigger, started_at, finished_at, last_summary }
#   POST /scrape   → starts a run in the background, returns 202 immediately.
#                    Returns 409 if a run is already in progress.
#
# Set TRIGGER_SECRET to require an "X-Trigger-Secret" header on POST /scrape.
# Leave ALLOWED_ORIGIN unset for server-to-server use. Never expose the trigger secret to frontend code.

from flask import Flask, g, jsonify, request
from time import monotonic
from uuid import uuid4
from utils.request_guard import RequestLimiter

app = Flask(__name__)
_http_limiter = RequestLimiter()
_http_log = logging.getLogger("scheduler.http")
_http_log.setLevel(logging.INFO)

ALLOWED_ORIGIN = os.environ.get("ALLOWED_ORIGIN", "")
TRIGGER_SECRET = os.environ.get("TRIGGER_SECRET", "")
ENABLE_SCRAPING = os.environ.get("ENABLE_SCRAPING", "false").lower() == "true"
SCRAPE_ON_STARTUP = os.environ.get("SCRAPE_ON_STARTUP", "false").lower() == "true"
ENABLED_SOURCES = enabled_sources(os.environ.get("ENABLED_SOURCES", ""), ENABLE_SCRAPING)

def _authorized():
    supplied = request.headers.get("X-Trigger-Secret", "")
    return bool(TRIGGER_SECRET) and len(supplied) <= 4096 and hmac.compare_digest(supplied.encode(), TRIGGER_SECRET.encode())


@app.before_request
def _guard():
    g.request_id = uuid4().hex
    g.started = monotonic()
    if request.path in ("/status", "/scrape") and request.method != "OPTIONS":
        if not _http_limiter.allow((request.remote_addr, "operations")):
            response = jsonify(ok=False, error="rate_limited")
            response.status_code = 429
            response.headers["Retry-After"] = "60"
            return response


@app.after_request
def _cors(resp):
    resp.headers["X-Request-ID"] = g.request_id
    resp.headers["Cache-Control"] = "no-store"
    resp.headers["X-Content-Type-Options"] = "nosniff"
    if request.path in ("/status", "/scrape"):
        _http_log.info("request_id=%s method=%s endpoint=%s status=%s duration_ms=%.1f",
                       g.request_id, request.method, request.path, resp.status_code,
                       (monotonic() - g.started) * 1000)
    if ALLOWED_ORIGIN:
        resp.headers["Access-Control-Allow-Origin"] = ALLOWED_ORIGIN
    resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type, X-Trigger-Secret"
    return resp


@app.route("/", methods=["GET"])
def _health():
    return jsonify(ok=True, service="xShare Scheduler", run_count=_run_count, scraping_enabled=ENABLE_SCRAPING)


@app.route("/status", methods=["GET"])
def _status_route():
    if not _authorized():
        return jsonify(ok=False, error="unauthorized"), 401
    return jsonify(_status)


@app.route("/scrape", methods=["POST", "OPTIONS"])
def _scrape_route():
    if request.method == "OPTIONS":          # CORS preflight
        return ("", 204)

    if not _authorized():
        return jsonify(ok=False, error="unauthorized"), 401
    if not ENABLE_SCRAPING:
        return jsonify(ok=False, error="scraping_disabled"), 503

    started = _run_in_background(trigger="manual")
    if not started:
        return jsonify(ok=False, error="already_running", status=_status), 409
    return jsonify(ok=True, message="Scrape started", status=_status), 202


def _start_scheduler() -> None:
    """Arm the 6-hour schedule; an immediate run requires explicit opt-in."""
    _banner("xShare Scheduler  v8  (web-triggerable)")
    print()
    print("  Schedule:  every 6 hours  +  manual POST /scrape")
    print("  Enabled sources: " + (", ".join(ENABLED_SOURCES) or "none"))
    print()
    print("  Timezone:  Asia/Kolkata")

    _check_env()
    if not ENABLE_SCRAPING:
        _warn("Scraping disabled; health-only mode")
        return

    if TRIGGER_SECRET:
        _ok("Manual /scrape protected by TRIGGER_SECRET")
    else:
        _warn("TRIGGER_SECRET not set — manual /scrape is disabled")

    # First run on boot, in the background, so the web server can bind to $PORT
    # immediately (Render marks the deploy healthy as soon as the port is open).
    if SCRAPE_ON_STARTUP:
        _run_in_background(trigger="startup")

    scheduler = BackgroundScheduler(timezone="Asia/Kolkata")
    scheduler.add_job(
        lambda: _guarded_run(trigger="schedule"),
        IntervalTrigger(hours=6),
        id            = "xshare_6h",
        name          = "xShare — Every 6 Hours",
        max_instances = 1,
        coalesce      = True,
    )
    scheduler.start()
    print(f"\n  Scheduler armed.  Web service ready.\n")



if __name__ == "__main__":
    # 1) Run the first scrape (background) + arm the 6-hour schedule.
    _start_scheduler()

    # 2) Serve the web app so POST /scrape can trigger runs on demand.
    #    Render provides $PORT; default to 8080 for local testing.
    port = int(os.environ.get("PORT", 8080))

    # Prefer waitress (a small production WSGI server) if it's installed;
    # fall back to Flask's built-in server otherwise.
    try:
        from waitress import serve
        print(f"  Serving on 0.0.0.0:{port} (waitress)\n")
        serve(app, host="0.0.0.0", port=port)
    except ImportError:
        print(f"  Serving on 0.0.0.0:{port} (flask dev server)\n")
        app.run(host="0.0.0.0", port=port)
