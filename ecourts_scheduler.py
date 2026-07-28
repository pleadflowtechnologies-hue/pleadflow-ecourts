"""
ecourts_scheduler.py

PleadFlow eCourts Watchlist Scheduler
======================================
Runs the CNR watchlist monitor every 15 minutes during court hours (IST).
Deployed as a standalone long-running process on Railway.

Court hours: Monday–Saturday, 8:00 AM – 10:00 PM IST
Sunday: skip (most courts closed)

Environment variables required:
  Same as ecourts_watchlist.py — all loaded from Railway environment.
"""

import time
import logging
import schedule
from datetime import datetime, timezone, timedelta

from ecourts_watchlist import run

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("scheduler")

# ── IST helper ────────────────────────────────────────────────────────────────

IST = timezone(timedelta(hours=5, minutes=30))

def now_ist() -> datetime:
    return datetime.now(IST)

# ── Court hours check ─────────────────────────────────────────────────────────

COURT_HOUR_START = 8   # 8:00 AM IST
COURT_HOUR_END   = 22  # 10:00 PM IST

def is_court_hours() -> bool:
    """
    Returns True if current IST time is within court operating hours.
    Monday (0) through Saturday (5): 8 AM – 10 PM IST.
    Sunday (6): skip — most courts are closed.
    """
    t       = now_ist()
    weekday = t.weekday()   # 0=Monday ... 6=Sunday
    hour    = t.hour

    if weekday == 6:    # Sunday
        return False

    return COURT_HOUR_START <= hour < COURT_HOUR_END

# ── Scheduled job ─────────────────────────────────────────────────────────────

def scheduled_job():
    """Called every 15 minutes by the scheduler."""
    t = now_ist()
    log.info(f"Scheduled tick — IST: {t.strftime('%Y-%m-%d %H:%M')} ({t.strftime('%A')})")

    if not is_court_hours():
        log.info("Outside court hours — skipping this run")
        return

    try:
        stats = run()
        log.info(
            f"Run stats — total={stats.get('total', 0)}, "
            f"changed={stats.get('changed', 0)}, "
            f"notified={stats.get('notified', 0)}"
        )
    except Exception as e:
        log.error(f"Watchlist run failed: {e}", exc_info=True)


# ── Startup run ───────────────────────────────────────────────────────────────

def startup_run():
    """
    Run immediately on startup if within court hours.
    Ensures we don't wait up to 15 minutes for the first check
    after a deploy or restart.
    """
    t = now_ist()
    log.info(f"Scheduler started — IST: {t.strftime('%Y-%m-%d %H:%M %Z')}")
    log.info(f"Court hours: Mon–Sat {COURT_HOUR_START}:00–{COURT_HOUR_END}:00 IST")
    log.info("Polling interval: every 15 minutes")

    if is_court_hours():
        log.info("Within court hours — running immediately on startup")
        scheduled_job()
    else:
        t   = now_ist()
        log.info(
            f"Outside court hours — first run scheduled for "
            f"{COURT_HOUR_START}:00 IST on next working day"
        )


# ── Main loop ─────────────────────────────────────────────────────────────────

def main():
    startup_run()

    # Schedule every 15 minutes
    schedule.every(15).minutes.do(scheduled_job)

    log.info("Scheduler running — press Ctrl+C to stop")

    while True:
        schedule.run_pending()
        time.sleep(30)   # check every 30 seconds for pending jobs


if __name__ == "__main__":
    main()