"""
ecourts_watchlist.py

PleadFlow eCourts CNR Watchlist Monitor
========================================
Polls official eCourts portal for all hearing-day cases.
Detects any change and notifies PleadFlow main app via webhook.

Run via: ecourts_scheduler.py (every 15 minutes during court hours)
Or manually: python ecourts_watchlist.py

Environment variables required:
  POSTGRES_URL              — Neon PostgreSQL connection string
  PLEADFLOW_WEBHOOK_URL     — Main app webhook endpoint
  PLEADFLOW_WEBHOOK_SECRET  — HMAC signing secret
  ECOURTS_API_KEY           — ecourtsindia.com partner API key (fallback)
"""

import os
import re
import json
import time
import hmac
import hashlib
import logging
import psycopg2
import psycopg2.extras
import requests
from datetime import datetime, timedelta, timezone
from typing import Optional

# ── Logging ───────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("watchlist")

# ── Config ────────────────────────────────────────────────────────────────────

DATABASE_URL    = os.environ.get("POSTGRES_URL", "")
WEBHOOK_URL     = os.environ.get("PLEADFLOW_WEBHOOK_URL", "")
WEBHOOK_SECRET  = os.environ.get("PLEADFLOW_WEBHOOK_SECRET", "")
PARTNER_API_KEY = os.environ.get("ECOURTS_API_KEY", "")

POLL_INTERVAL_MINUTES = 15   # re-check each case every 15 minutes
MAX_CASES_PER_RUN     = 200  # max cases processed per run
REQUEST_DELAY_SEC     = 2    # seconds between scraper requests (rate limiting)
SCRAPER_TIMEOUT_SEC   = 20   # HTTP request timeout

OFFICIAL_BASE   = "https://services.ecourts.gov.in"
PARTNER_API_BASE = "https://webapi.ecourtsindia.com"

# ── IST helper ────────────────────────────────────────────────────────────────

IST = timezone(timedelta(hours=5, minutes=30))

def now_ist() -> datetime:
    return datetime.now(IST)

def today_ist_range() -> tuple[datetime, datetime]:
    """Return (start_of_today_utc, start_of_tomorrow_utc) for IST today."""
    today_ist = now_ist().replace(hour=0, minute=0, second=0, microsecond=0)
    start_utc = today_ist.astimezone(timezone.utc)
    end_utc   = start_utc + timedelta(days=1)
    return start_utc, end_utc

# ── Database ──────────────────────────────────────────────────────────────────

def get_connection():
    return psycopg2.connect(DATABASE_URL, cursor_factory=psycopg2.extras.RealDictCursor)

def get_hearing_day_cases(conn) -> list[dict]:
    """
    Get all active tracked cases with hearings today
    that have not been checked in the last POLL_INTERVAL_MINUTES.
    """
    start_utc, end_utc = today_ist_range()
    stale_before = datetime.now(timezone.utc) - timedelta(minutes=POLL_INTERVAL_MINUTES)

    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                c.id,
                c.cnr_number,
                c.title,
                c.advocate_id,
                c.next_hearing_date,
                c.last_synced_at,
                c.status
            FROM cases c
            WHERE c.status = 'active'
              AND c.cnr_number IS NOT NULL
              AND c.sync_enabled = true
              AND c.next_hearing_date >= %s
              AND c.next_hearing_date <  %s
              AND (
                c.last_synced_at IS NULL
                OR c.last_synced_at < %s
              )
            ORDER BY c.next_hearing_date ASC
            LIMIT %s
        """, (start_utc, end_utc, stale_before, MAX_CASES_PER_RUN))

        return [dict(row) for row in cur.fetchall()]

def get_cached_state(conn, cnr: str) -> Optional[dict]:
    """
    Get the last known state of a case from ECourtsCaseCache.
    Returns None if case has never been fetched.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT
                cnr,
                next_hearing_date,
                ecourts_status,
                hearing_count,
                order_count,
                raw_data,
                refreshed_at
            FROM ecourts_case_cache
            WHERE cnr = %s
        """, (cnr,))
        row = cur.fetchone()
        return dict(row) if row else None

def mark_synced(conn, case_id: str):
    """
    Update last_synced_at to now so this case is skipped
    for the next POLL_INTERVAL_MINUTES.
    """
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE cases SET last_synced_at = NOW() WHERE id = %s",
            (case_id,)
        )
    conn.commit()

# ── eCourts Scraper ───────────────────────────────────────────────────────────

class ECourtsScraper:
    """
    Fetches case data from official eCourts portal.

    Primary:  Official eCourts REST endpoint (same data as website, no CAPTCHA
              required for direct CNR POST, much faster than partner API sync).
    Fallback: ecourtsindia.com partner API (slower sync cycle but authenticated).
    """

    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/120.0.0.0 Safari/537.36"
            ),
            "Accept":         "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer":         OFFICIAL_BASE,
        })
        self._app_token: Optional[str] = None
        self._token_fetched_at: Optional[datetime] = None

    def fetch_case(self, cnr: str) -> Optional[dict]:
        """
        Fetch latest case data for a CNR.
        Returns normalised dict or None on failure.
        """
        # Primary — official portal (real-time, no sync lag)
        try:
            data = self._fetch_official(cnr)
            if data:
                log.debug(f"[{cnr}] Fetched from official portal")
                return data
        except Exception as e:
            log.warning(f"[{cnr}] Official portal failed: {e}")

        # Fallback — partner API
        try:
            data = self._fetch_partner(cnr)
            if data:
                log.debug(f"[{cnr}] Fetched from partner API")
                return data
        except Exception as e:
            log.warning(f"[{cnr}] Partner API also failed: {e}")

        return None

    # ── Official portal ───────────────────────────────────────────────────────

    def _get_app_token(self) -> str:
        """
        Fetch a fresh app_token from the official portal.
        Tokens are session-based — refresh every 30 minutes.
        """
        if (
            self._app_token
            and self._token_fetched_at
            and (datetime.utcnow() - self._token_fetched_at).seconds < 1800
        ):
            return self._app_token

        try:
            res = self.session.get(
                f"{OFFICIAL_BASE}/ecourtindia_v6/",
                timeout=SCRAPER_TIMEOUT_SEC,
            )
            match = re.search(
                r'app_token["\s]*[:=]["\s]*([a-f0-9]{64})',
                res.text,
                re.IGNORECASE
            )
            if match:
                self._app_token = match.group(1)
                self._token_fetched_at = datetime.utcnow()
                log.debug("Refreshed app_token")
                return self._app_token
        except Exception as e:
            log.warning(f"app_token fetch failed: {e}")

        return ""

    def _fetch_official(self, cnr: str) -> Optional[dict]:
        """
        POST to the official eCourts case status endpoint.
        This is the same endpoint the website uses — returns JSON directly,
        reflects CIS updates within minutes of court staff entry.
        """
        token = self._get_app_token()

        res = self.session.post(
            f"{OFFICIAL_BASE}/ecourtindia_v6/Appp/case_no_details.php",
            data={
                "cnrNumber": cnr,
                "ajax_req":  "true",
                "app_token": token,
            },
            timeout=SCRAPER_TIMEOUT_SEC,
        )

        if res.status_code != 200:
            log.warning(f"[{cnr}] Official endpoint returned {res.status_code}")
            return None

        try:
            data = res.json()
        except ValueError:
            log.warning(f"[{cnr}] Official endpoint returned non-JSON")
            return None

        return self._parse_official(cnr, data)

    def _parse_official(self, cnr: str, raw: dict) -> Optional[dict]:
        """
        Parse the official eCourts portal JSON response into
        our standard CaseDetail shape.
        """
        # The official portal may wrap data differently — handle both shapes
        case = (
            raw.get("case_details")
            or raw.get("caseDetails")
            or raw.get("data", {}).get("courtCaseData")
            or raw
        )

        if not case or not isinstance(case, dict):
            return None

        history = (
            raw.get("history_of_hearings")
            or raw.get("historyOfCaseHearings")
            or case.get("historyOfCaseHearings")
            or []
        )
        orders_interim  = (
            raw.get("order_details")
            or case.get("interimOrders")
            or []
        )
        orders_judgment = (
            raw.get("judgment_details")
            or case.get("judgmentOrders")
            or []
        )
        all_orders = orders_interim + orders_judgment

        return {
            "cnr":             cnr,
            "caseType":        case.get("case_type")        or case.get("caseType", ""),
            "caseTypeRaw":     case.get("case_type_raw")    or case.get("caseTypeRaw", ""),
            "caseStatus":      (
                case.get("case_status")
                or case.get("caseStatus")
                or "PENDING"
            ).upper(),
            "courtName":       case.get("court_name")       or case.get("courtName", ""),
            "district":        case.get("district_name")    or case.get("district", ""),
            "state":           case.get("state_name")       or case.get("state", ""),
            "filingDate":      case.get("date_of_filing")   or case.get("filingDate"),
            "filingNumber":    case.get("filing_number")    or case.get("filingNumber"),
            "registrationNumber": (
                case.get("registration_number")
                or case.get("registrationNumber")
            ),
            "nextHearingDate": (
                case.get("next_hearing_date")
                or case.get("nextHearingDate")
            ),
            "hearingCount":    len(history),
            "orderCount":      len(all_orders),
            "historyOfCaseHearings": [
                {
                    "judge":            h.get("judge_name")         or h.get("judge", ""),
                    "businessOnDate":   h.get("business_on_date")   or h.get("businessOnDate", ""),
                    "hearingDate":      h.get("next_date")          or h.get("hearingDate", ""),
                    "purposeOfListing": h.get("purpose_of_hearing") or h.get("purposeOfListing", ""),
                }
                for h in (history if isinstance(history, list) else [])
            ],
            "interimOrders": [
                {
                    "orderDate": o.get("order_date") or o.get("orderDate", ""),
                    "orderUrl":  o.get("order_url")  or o.get("orderUrl", ""),
                    "orderType": o.get("order_type") or o.get("orderType", ""),
                }
                for o in (orders_interim if isinstance(orders_interim, list) else [])
            ],
            "judgmentOrders": [
                {
                    "orderDate": o.get("order_date") or o.get("orderDate", ""),
                    "orderUrl":  o.get("order_url")  or o.get("orderUrl", ""),
                    "orderType": o.get("order_type") or o.get("orderType", ""),
                }
                for o in (orders_judgment if isinstance(orders_judgment, list) else [])
            ],
            "petitioners":           _to_list(case, "petitioners", "petitioner_names"),
            "respondents":           _to_list(case, "respondents", "respondent_names"),
            "petitionerAdvocates":   _to_list(case, "petitionerAdvocates", "petitioner_advocates"),
            "respondentAdvocates":   _to_list(case, "respondentAdvocates", "respondent_advocates"),
            "judges":                _to_list(case, "judges", "judge_names"),
            "source":               "official_portal",
        }

    # ── Partner API fallback ──────────────────────────────────────────────────

    def _fetch_partner(self, cnr: str) -> Optional[dict]:
        """
        Fallback to ecourtsindia.com partner API.
        Has a sync lag of hours to days — only used when official portal fails.
        """
        if not PARTNER_API_KEY:
            return None

        res = self.session.get(
            f"{PARTNER_API_BASE}/api/partner/case/{cnr}",
            headers={"Authorization": f"Bearer {PARTNER_API_KEY}"},
            timeout=SCRAPER_TIMEOUT_SEC,
        )

        if res.status_code != 200:
            return None

        try:
            data   = res.json()
            result = data.get("data", {}).get("courtCaseData", {})
            if result:
                result["source"] = "partner_api"
                return result
        except ValueError:
            pass

        return None


# ── Helpers ───────────────────────────────────────────────────────────────────

def _to_list(case: dict, *keys: str) -> list:
    """Try multiple key names, return first non-empty list found."""
    for k in keys:
        v = case.get(k)
        if isinstance(v, list) and v:
            return v
    return []


# ── Change Detection ──────────────────────────────────────────────────────────

def compute_state_hash(live: dict) -> str:
    """
    Hash the fields that matter for change detection.
    If hash differs from cached hash, something meaningful changed.
    """
    key_fields = {
        "nextHearingDate": str(live.get("nextHearingDate") or ""),
        "caseStatus":      live.get("caseStatus", ""),
        "hearingCount":    live.get("hearingCount", 0),
        "orderCount":      live.get("orderCount", 0),
        # Last hearing entry — captures purpose/date updates
        "lastHearing": (
            live["historyOfCaseHearings"][-1]
            if live.get("historyOfCaseHearings")
            else {}
        ),
    }
    return hashlib.sha256(
        json.dumps(key_fields, sort_keys=True, default=str).encode()
    ).hexdigest()

def detect_changes(before: Optional[dict], live: dict) -> dict:
    """
    Compare cached state with freshly scraped data.
    Returns dict of detected changes, or empty dict if nothing changed.
    """
    if not before:
        return {"isFirstFetch": True}

    changes = {}

    # ── Next hearing date changed ─────────────────────────────────────────────
    prev_date = str(before.get("next_hearing_date") or "")[:10]
    live_date = str(live.get("nextHearingDate")     or "")[:10]
    if live_date and prev_date != live_date:
        changes["nextDateChanged"] = True
        changes["prevDate"]        = prev_date or None
        changes["newDate"]         = live_date

    # ── New order uploaded ────────────────────────────────────────────────────
    prev_orders = int(before.get("order_count") or 0)
    live_orders = int(live.get("orderCount")    or 0)
    if live_orders > prev_orders:
        changes["newOrderUploaded"] = True
        changes["newOrderCount"]    = live_orders - prev_orders
        # Collect URLs of new orders only
        all_orders = (
            live.get("interimOrders",  []) +
            live.get("judgmentOrders", [])
        )
        changes["newOrderUrls"]  = [
            o["orderUrl"] for o in all_orders[prev_orders:]
            if o.get("orderUrl")
        ]
        changes["orderDates"] = [
            o.get("orderDate", "") for o in all_orders[prev_orders:]
        ]

    # ── New hearing proceedings entry ─────────────────────────────────────────
    prev_hearings = int(before.get("hearing_count") or 0)
    live_hearings = int(live.get("hearingCount")    or 0)
    if live_hearings > prev_hearings:
        changes["newHearingEntry"] = True
        history = live.get("historyOfCaseHearings", [])
        changes["latestHearing"] = history[-1] if history else {}

    # ── Case status changed ───────────────────────────────────────────────────
    prev_status = (before.get("ecourts_status") or "").upper()
    live_status = (live.get("caseStatus")       or "").upper()
    if live_status and prev_status != live_status:
        changes["statusChanged"] = True
        changes["prevStatus"]    = prev_status
        changes["newStatus"]     = live_status
        if live_status in ("DISPOSED", "DISMISSED"):
            changes["caseDisposed"] = True

    return changes


# ── Webhook Delivery ──────────────────────────────────────────────────────────

def send_webhook(case: dict, live_data: dict, changes: dict) -> bool:
    """
    Push change notification to PleadFlow main app via signed webhook.
    Main app handles DB update + in-app notification + WhatsApp delivery.
    Returns True on success.
    """
    if not WEBHOOK_URL or not WEBHOOK_SECRET:
        log.warning("Webhook URL or secret not configured — skipping delivery")
        return False

    payload = {
        "event":      "case_changed",
        "timestamp":  datetime.utcnow().isoformat() + "Z",
        "caseId":     str(case["id"]),
        "cnr":        case["cnr_number"],
        "title":      case["title"],
        "advocateId": str(case["advocate_id"]),
        "changes":    changes,
        "liveData":   live_data,
    }

    body = json.dumps(payload, default=str)
    sig  = hmac.new(
        WEBHOOK_SECRET.encode(),
        body.encode(),
        hashlib.sha256,
    ).hexdigest()

    try:
        res = requests.post(
            WEBHOOK_URL,
            data=body,
            headers={
                "Content-Type":      "application/json",
                "X-PleadFlow-Sig":   sig,
                "X-PleadFlow-Event": "case_changed",
            },
            timeout=15,
        )
        if res.ok:
            log.info(f"[{case['cnr_number']}] Webhook delivered — changes: {list(changes.keys())}")
            return True
        else:
            log.error(f"[{case['cnr_number']}] Webhook failed {res.status_code}: {res.text[:200]}")
            return False

    except Exception as e:
        log.error(f"[{case['cnr_number']}] Webhook error: {e}")
        return False


# ── Main Run ──────────────────────────────────────────────────────────────────

def run() -> dict:
    """
    Main entry point — called by scheduler every 15 minutes.
    Returns summary stats.
    """
    run_start = datetime.utcnow()
    log.info(f"=== Watchlist run started at {run_start.isoformat()}Z ===")

    if not DATABASE_URL:
        log.error("POSTGRES_URL not set — aborting")
        return {"error": "POSTGRES_URL not configured"}

    conn    = get_connection()
    scraper = ECourtsScraper()

    cases = get_hearing_day_cases(conn)
    log.info(f"Found {len(cases)} hearing-day cases to check")

    stats = {
        "total":    len(cases),
        "checked":  0,
        "changed":  0,
        "notified": 0,
        "failed":   0,
    }

    for case in cases:
        cnr   = case["cnr_number"]
        title = (case["title"] or "")[:60]

        log.info(f"Checking {cnr} — {title}")

        try:
            # Fetch fresh data from official portal
            live_data = scraper.fetch_case(cnr)

            if not live_data:
                log.warning(f"[{cnr}] Could not fetch — skipping")
                mark_synced(conn, str(case["id"]))
                stats["failed"] += 1
                time.sleep(REQUEST_DELAY_SEC)
                continue

            stats["checked"] += 1

            # Get last known state
            before = get_cached_state(conn, cnr)

            # Detect changes
            changes = detect_changes(before, live_data)

            if not changes:
                log.debug(f"[{cnr}] No change detected")
                mark_synced(conn, str(case["id"]))
                time.sleep(REQUEST_DELAY_SEC)
                continue

            stats["changed"] += 1
            log.info(f"[{cnr}] CHANGE DETECTED: {list(changes.keys())}")

            # Notify main app — it handles all DB writes + notifications
            success = send_webhook(case, live_data, changes)
            if success:
                stats["notified"] += 1

            mark_synced(conn, str(case["id"]))

        except Exception as e:
            log.error(f"[{cnr}] Unexpected error: {e}", exc_info=True)
            stats["failed"] += 1
            try:
                mark_synced(conn, str(case["id"]))
            except Exception:
                pass

        time.sleep(REQUEST_DELAY_SEC)

    conn.close()

    duration = (datetime.utcnow() - run_start).total_seconds()
    log.info(
        f"=== Run complete in {duration:.1f}s — "
        f"total={stats['total']}, checked={stats['checked']}, "
        f"changed={stats['changed']}, notified={stats['notified']}, "
        f"failed={stats['failed']} ==="
    )

    return stats


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    run()