#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
============================================================================
FamPay UPI Payment Gateway API — QUEUE + ARCHIVE + ANALYTICS + OPTIONAL DB
============================================================================
Zero required dependencies. Optional:
  - SUPABASE_URL + SUPABASE_SERVICE_KEY  -> Supabase REST persistence
  - DATABASE_URL (Neon/Postgres HTTP)    -> Neon HTTP persistence
Falls back to JSON files when unset.

Local:  python3 fampay_api.py
Vercel: exports WSGI `app(environ, start_response)`
============================================================================
"""

import os
import re
import io
import csv
import json
import time
import hmac
import random
import string
import hashlib
import imaplib
import email
import threading
import queue as _queue
from email.header import decode_header
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone
from urllib.parse import quote, urlparse, parse_qs
from urllib.request import Request, urlopen

# ============================================================================
# 1. CONFIG
# ============================================================================
_DEFAULT_DIR = os.path.dirname(os.path.abspath(__file__))
_STORAGE_DIR = "/tmp" if os.environ.get("VERCEL") else (
    _DEFAULT_DIR if os.access(_DEFAULT_DIR, os.W_OK) else "/tmp"
)
_CONFIG_FILE = os.path.join(_STORAGE_DIR, ".fampay_config.json")
_SESSION_FILE = os.path.join(_STORAGE_DIR, ".fampay_sessions.json")
_KEYS_FILE = os.path.join(_STORAGE_DIR, ".fampay_keys.json")
_STATE_FILE = os.path.join(_STORAGE_DIR, ".fampay_autostate.json")
_ARCHIVE_FILE = os.path.join(_STORAGE_DIR, ".fampay_archive.json")

CONFIG = {
    "fampay_upi": os.environ.get("FAMPAY_UPI_ID", "yrrkumar@fam"),
    "gmail_email": os.environ.get("GMAIL_EMAIL", "kishunthakur470@gmail.com"),
    "gmail_app_password": re.sub(r"\s+", "", os.environ.get("GMAIL_APP_PASSWORD", "mkxqtqfousxbjlno")),
    "merchant_name": os.environ.get("MERCHANT_NAME", "roshan Thakur"),
    "api_brand": os.environ.get("API_BRAND", "roshan Thakur"),
    "api_key": os.environ.get("FAMPAY_API_KEY", "fp_live_60bf6ac3e8e639a6e5dc7f41b2ce5059"),
    "webhook_url": os.environ.get("WEBHOOK_URL", ""),
    "webhook_secret": os.environ.get("WEBHOOK_SECRET", "whsec_1bf13b34f7d1efc3024b1e71baff7838"),
    "expiry_minutes": int(os.environ.get("EXPIRY_MINUTES", "15")),
    "port": int(os.environ.get("PORT", "8080")),
    "storage_file": os.path.join(_STORAGE_DIR, ".fampay_orders.json"),
    "log_file": os.path.join(_STORAGE_DIR, ".fampay_activity.json"),
    "qr_dir": os.path.join(_STORAGE_DIR, ".fampay_qr"),
    "admin_user": os.environ.get("ADMIN_USER", "admin"),
    "admin_pass": os.environ.get("ADMIN_PASS", "fampay123"),
    "auto_verify_seconds": max(1, min(5, int(os.environ.get("AUTO_VERIFY_SECONDS", "1")))),
    "public_base_url": os.environ.get("PUBLIC_BASE_URL", ""),
    "accent_color": os.environ.get("ACCENT_COLOR", "#ff5a1f"),
    "unique_paise": os.environ.get("UNIQUE_PAISE", "1") == "1",
    "amount_tolerance": float(os.environ.get("AMOUNT_TOLERANCE", "0.0")),
    "qr_size": int(os.environ.get("QR_SIZE", "300")),
    "rate_limit": int(os.environ.get("RATE_LIMIT", "120")),
    "rate_window": int(os.environ.get("RATE_WINDOW", "60")),
    "session_ttl": int(os.environ.get("SESSION_TTL", "2592000")),
    "archive_days": int(os.environ.get("ARCHIVE_DAYS", "30")),
    "archive_interval": int(os.environ.get("ARCHIVE_INTERVAL", "3600")),
    "blocked_ips": [],
}

FAMPAY_SENDER_HINTS = [
    "fampay", "famapp", "fam pay", "fam app", "yesfam", "yes bank",
    "idfc", "upi", "received", "credited", "payment", "credit alert",
    "ord_", "money received", "paid to you",
]

_SESSIONS = {}
_IP_HITS = {}
_USED_UTRS = set()
_QR_LOCK = threading.Lock()
_VERIFY_LOCK = threading.Lock()
_AUTO_STOP = threading.Event()
_BACKUP_STOP = threading.Event()
_ARCHIVE_STOP = threading.Event()
_AUTO_STATS = {"last_run_ts": 0, "last_checked": 0, "last_paid": 0, "cycles": 0, "running": False}
_LAST_VERIFY_TS = {"ts": 0}

# Webhook background queue
_WH_QUEUE = _queue.Queue()
_WH_WORKER_STOP = threading.Event()
_WH_LOG_FILE = os.path.join(_STORAGE_DIR, ".fampay_webhooks.json")
_WH_LOCK = threading.Lock()


# ============================================================================
# 1B. OPTIONAL SUPABASE / NEON STORAGE LAYER
# ============================================================================
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").rstrip("/")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")
NEON_URL = os.environ.get("DATABASE_URL", "")


def _db_enabled():
    return bool((SUPABASE_URL and SUPABASE_KEY) or NEON_URL)


def _supabase_get(table, key):
    if not (SUPABASE_URL and SUPABASE_KEY):
        return None
    try:
        url = f"{SUPABASE_URL}/rest/v1/{table}?id=eq.{quote(str(key))}&select=data"
        req = Request(url, headers={"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"})
        with urlopen(req, timeout=8) as r:
            rows = json.loads(r.read().decode("utf-8"))
        if isinstance(rows, list) and rows:
            return rows[0].get("data")
    except Exception:
        pass
    return None


def _supabase_put(table, key, data):
    if not (SUPABASE_URL and SUPABASE_KEY):
        return False
    try:
        payload = json.dumps({"id": str(key), "data": data, "updated_at": datetime.now(timezone.utc).isoformat()}).encode("utf-8")
        req = Request(
            f"{SUPABASE_URL}/rest/v1/{table}",
            data=payload,
            headers={
                "apikey": SUPABASE_KEY,
                "Authorization": f"Bearer {SUPABASE_KEY}",
                "Content-Type": "application/json",
                "Prefer": "resolution=merge-duplicates",
            },
            method="POST",
        )
        urlopen(req, timeout=8)
        return True
    except Exception:
        return False


def _neon_query(sql, params=None):
    """Neon HTTP SQL endpoint (requires Neon's serverless driver HTTP URL)."""
    if not NEON_URL:
        return None
    try:
        # Neon HTTP SQL endpoint: POST {NEON_URL}/sql
        body = json.dumps({"query": sql, "params": params or []}).encode("utf-8")
        req = Request(
            NEON_URL.rstrip("/") + "/sql",
            data=body,
            headers={"Content-Type": "application/json", "Neon-Connection-String": NEON_URL},
            method="POST",
        )
        with urlopen(req, timeout=8) as r:
            return json.loads(r.read().decode("utf-8"))
    except Exception:
        return None


def db_load_json(name, fallback):
    """Load a JSON blob from Supabase/Neon if configured, else from local file."""
    if SUPABASE_URL and SUPABASE_KEY:
        remote = _supabase_get("fampay_store", name)
        if remote is not None:
            return remote
    if NEON_URL:
        res = _neon_query("SELECT data FROM fampay_store WHERE id = $1", [name])
        if res and isinstance(res, dict) and res.get("rows"):
            try:
                return res["rows"][0]["data"]
            except Exception:
                pass
    return fallback


def db_save_json(name, data):
    """Persist a JSON blob to Supabase/Neon if configured, else local file."""
    if SUPABASE_URL and SUPABASE_KEY:
        if _supabase_put("fampay_store", name, data):
            return True
    if NEON_URL:
        res = _neon_query(
            "INSERT INTO fampay_store (id, data, updated_at) VALUES ($1, $2::jsonb, now()) "
            "ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()",
            [name, json.dumps(data)],
        )
        if res is not None:
            return True
    return False


# ============================================================================
# 1C. PERSISTENT CONFIG / SESSIONS / KEYS / AUTO-STATE
# ============================================================================
def load_persisted_config():
    if not os.path.isfile(_CONFIG_FILE):
        return
    try:
        with open(_CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            for k in ("fampay_upi", "merchant_name", "api_brand", "accent_color",
                      "qr_size", "amount_tolerance", "unique_paise",
                      "gmail_email", "gmail_app_password",
                      "webhook_url", "webhook_secret",
                      "admin_user", "admin_pass", "public_base_url"):
                if k in data and data[k] not in (None, ""):
                    CONFIG[k] = data[k]
            if isinstance(data.get("blocked_ips"), list):
                CONFIG["blocked_ips"] = data["blocked_ips"]
    except Exception:
        pass


def save_persisted_config():
    try:
        with open(_CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump({
                "fampay_upi": CONFIG["fampay_upi"],
                "merchant_name": CONFIG["merchant_name"],
                "api_brand": CONFIG["api_brand"],
                "accent_color": CONFIG["accent_color"],
                "qr_size": CONFIG["qr_size"],
                "amount_tolerance": CONFIG["amount_tolerance"],
                "unique_paise": CONFIG["unique_paise"],
                "gmail_email": CONFIG["gmail_email"],
                "gmail_app_password": CONFIG["gmail_app_password"],
                "webhook_url": CONFIG["webhook_url"],
                "webhook_secret": CONFIG["webhook_secret"],
                "admin_user": CONFIG["admin_user"],
                "admin_pass": CONFIG["admin_pass"],
                "public_base_url": CONFIG["public_base_url"],
                "blocked_ips": CONFIG["blocked_ips"],
            }, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def load_sessions():
    if not os.path.isfile(_SESSION_FILE):
        return
    try:
        with open(_SESSION_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            now = time.time()
            for tok, exp in data.items():
                try:
                    if float(exp) > now:
                        _SESSIONS[tok] = float(exp)
                except Exception:
                    pass
    except Exception:
        pass


def save_sessions():
    try:
        now = time.time()
        clean = {tok: exp for tok, exp in _SESSIONS.items() if exp > now}
        with open(_SESSION_FILE, "w", encoding="utf-8") as f:
            json.dump(clean, f, indent=2)
    except Exception:
        pass


def load_keys():
    keys = {}
    if os.path.isfile(_KEYS_FILE):
        try:
            with open(_KEYS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                keys = data
        except Exception:
            pass
    default_key = CONFIG.get("api_key")
    if default_key and default_key not in keys:
        keys[default_key] = {
            "name": "default",
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "revoked": False,
            "calls": 0,
        }
    return keys


def save_keys(keys):
    try:
        with open(_KEYS_FILE, "w", encoding="utf-8") as f:
            json.dump(keys, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def generate_api_key(name="key"):
    body = "".join(random.choice("0123456789abcdef") for _ in range(32))
    return "fp_live_" + body


def is_valid_api_key(key):
    if not key:
        return False
    if key == CONFIG.get("api_key"):
        return True
    keys = load_keys()
    info = keys.get(key)
    if not info:
        return False
    return not info.get("revoked", False)


def load_autostate():
    if not os.path.isfile(_STATE_FILE):
        return
    try:
        with open(_STATE_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
        if isinstance(d, dict):
            _LAST_VERIFY_TS["ts"] = int(d.get("last_verify_ts") or 0)
    except Exception:
        pass


def save_autostate():
    try:
        with open(_STATE_FILE, "w", encoding="utf-8") as f:
            json.dump({"last_verify_ts": _LAST_VERIFY_TS["ts"]}, f)
    except Exception:
        pass


load_persisted_config()
load_sessions()
load_keys()
load_autostate()


# ============================================================================
# 2. STORAGE, LOGS, ARCHIVE, HELPERS
# ============================================================================
def load_orders():
    data = db_load_json("orders", None)
    if isinstance(data, dict):
        return data
    if not os.path.isfile(CONFIG["storage_file"]):
        return {}
    try:
        with open(CONFIG["storage_file"], "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_orders(orders):
    if db_save_json("orders", orders):
        # Mirror locally as well
        try:
            with open(CONFIG["storage_file"], "w", encoding="utf-8") as f:
                json.dump(orders, f, indent=2, ensure_ascii=False)
        except Exception:
            pass
        return
    try:
        with open(CONFIG["storage_file"], "w", encoding="utf-8") as f:
            json.dump(orders, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def load_archive():
    data = db_load_json("archive", None)
    if isinstance(data, dict):
        return data
    if not os.path.isfile(_ARCHIVE_FILE):
        return {}
    try:
        with open(_ARCHIVE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_archive(archive):
    if db_save_json("archive", archive):
        try:
            with open(_ARCHIVE_FILE, "w", encoding="utf-8") as f:
                json.dump(archive, f, indent=2, ensure_ascii=False)
        except Exception:
            pass
        return
    try:
        with open(_ARCHIVE_FILE, "w", encoding="utf-8") as f:
            json.dump(archive, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def load_logs():
    data = db_load_json("logs", None)
    if isinstance(data, list):
        return data
    if not os.path.isfile(CONFIG["log_file"]):
        return []
    try:
        with open(CONFIG["log_file"], "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


def append_log(level, message, extra=None):
    logs = load_logs()
    logs.append({
        "ts": int(time.time()),
        "time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "level": level,
        "message": message,
        "extra": extra or {},
    })
    logs = logs[-400:]
    db_save_json("logs", logs)
    try:
        with open(CONFIG["log_file"], "w", encoding="utf-8") as f:
            json.dump(logs, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def allow_ip(ip):
    if ip in CONFIG["blocked_ips"]:
        return False
    limit = int(CONFIG.get("rate_limit", 120))
    window = int(CONFIG.get("rate_window", 60))
    now = time.time()
    hits = [t for t in _IP_HITS.get(ip, []) if now - t < window]
    if len(hits) >= limit:
        _IP_HITS[ip] = hits
        return False
    hits.append(now)
    _IP_HITS[ip] = hits
    return True


def make_session():
    tok = "".join(random.choice(string.ascii_letters + string.digits) for _ in range(48))
    _SESSIONS[tok] = time.time() + CONFIG["session_ttl"]
    save_sessions()
    return tok


def check_session(token):
    if not token:
        return False
    exp = _SESSIONS.get(token)
    if not exp:
        return False
    if exp < time.time():
        _SESSIONS.pop(token, None)
        save_sessions()
        return False
    return True


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def append_event(order, event, extra=None):
    ev = {"t": now_iso(), "e": event}
    if extra:
        ev.update(extra)
    order.setdefault("events", []).append(ev)
    if len(order["events"]) > 50:
        order["events"] = order["events"][-50:]


# ============================================================================
# 3. UPI LINK + QR
# ============================================================================
def build_upi_link(upi_id, amount, merchant_name, order_id, reference):
    note = order_id or reference or "Payment"
    tr = reference or order_id or ""
    return (
        f"upi://pay?pa={quote(upi_id)}"
        f"&pn={quote(merchant_name or 'Merchant')}"
        f"&am={amount:.2f}"
        f"&cu=INR"
        f"&tn={quote(note)}"
        f"&tr={quote(tr)}"
    )


def qr_local_path(order_id):
    os.makedirs(CONFIG["qr_dir"], exist_ok=True)
    safe = re.sub(r"[^a-zA-Z0-9_.-]", "_", str(order_id or "order"))
    return os.path.join(CONFIG["qr_dir"], f"{safe}.png")


def ensure_local_qr(order_id, upi_link):
    path = qr_local_path(order_id)
    if os.path.isfile(path) and os.path.getsize(path) > 200:
        return f"/qr/{quote(order_id)}.png"
    with _QR_LOCK:
        if os.path.isfile(path) and os.path.getsize(path) > 200:
            return f"/qr/{quote(order_id)}.png"
        try:
            size = int(CONFIG.get("qr_size", 300))
            url = f"https://quickchart.io/qr?text={quote(upi_link)}&size={size}&format=png"
            req = Request(url, headers={"User-Agent": "fampay-api/8.0"})
            data = urlopen(req, timeout=6).read()
            if data and len(data) > 200:
                with open(path, "wb") as f:
                    f.write(data)
                return f"/qr/{quote(order_id)}.png"
        except Exception:
            pass
    size = int(CONFIG.get("qr_size", 300))
    return f"https://quickchart.io/qr?text={quote(upi_link)}&size={size}"


def qr_url_for(order):
    cached = qr_local_path(order["id"])
    if os.path.isfile(cached):
        return f"/qr/{quote(order['id'])}.png"
    upi = order.get("upi_link") or build_upi_link(
        order.get("upi_id") or CONFIG["fampay_upi"], float(order["amount"]),
        CONFIG["merchant_name"], order["id"], order.get("reference"))
    return ensure_local_qr(order["id"], upi)


# ============================================================================
# 4. EMAIL PARSING & MATCHING
# ============================================================================
def looks_like_fampay(sender, subject, body_preview):
    haystack = f"{sender} {subject} {body_preview[:800]}".lower()
    return any(hint in haystack for hint in FAMPAY_SENDER_HINTS)


def extract_fampay_txn_id(text):
    if not text:
        return None
    m = re.search(r"\b(FMP[A-Z0-9]{8,24})\b", text, re.IGNORECASE)
    return m.group(1) if m else None


def extract_utr(text):
    if not text:
        return None
    explicit = re.search(
        r"\b(?:UTR|RRN|UPI\s*Ref(?:erence)?(?:\s*No)?|Ref(?:erence)?\s*(?:No|Id|Number|#)?|Txn\s*(?:Id|Ref|Number)?)\s*[:\s#]*([0-9]{12})\b",
        text,
        re.IGNORECASE)
    if explicit:
        return explicit.group(1)
    fmp = extract_fampay_txn_id(text)
    if fmp:
        return fmp
    bare = re.search(r"(?:^|[^A-Za-z0-9])([0-9]{12})(?:[^A-Za-z0-9]|$)", text)
    return bare.group(1) if bare else None


def extract_purpose(text):
    if not text:
        return None
    direct = re.search(r"\b((?:test_)?ord_?[a-zA-Z0-9]{6,32})\b", text, re.IGNORECASE)
    if direct:
        return direct.group(1)
    m = re.search(r"(?:Purpose|Note|Remark|Remarks|Description|Message)[:\s]+([A-Za-z0-9_\-]{6,40})", text, re.IGNORECASE)
    return m.group(1) if m else None


def extract_amount(text):
    if not text:
        return None
    patterns = [
        r"(?:Rs\.?|INR|₹)\s*([\d,]+(?:\.\d{1,2})?)",
        r"received\s*(?:Rs\.?|INR|₹)?\s*([\d,]+(?:\.\d{1,2})?)",
        r"credited\s*(?:with|by|for)?\s*(?:Rs\.?|INR|₹)?\s*([\d,]+(?:\.\d{1,2})?)",
        r"paid\s*(?:Rs\.?|INR|₹)?\s*([\d,]+(?:\.\d{1,2})?)",
        r"amount\s*[:\-]?\s*(?:Rs\.?|INR|₹)?\s*([\d,]+(?:\.\d{1,2})?)",
    ]
    for pat in patterns:
        m = re.search(pat, text, re.IGNORECASE)
        if m and m.group(1):
            try:
                val = float(m.group(1).replace(",", ""))
                if val > 0:
                    return val
            except ValueError:
                pass
    return None


def decode_mime_header_str(value):
    if not value:
        return ""
    parts = decode_header(value)
    decoded = []
    for content, enc in parts:
        if isinstance(content, bytes):
            decoded.append(content.decode(enc or "utf-8", errors="replace"))
        else:
            decoded.append(str(content))
    return "".join(decoded)


def extract_message_body(msg):
    collected = []
    if msg.is_multipart():
        for part in msg.walk():
            ctype = (part.get_content_type() or "").lower()
            if ctype in ("text/plain", "text/html"):
                payload = part.get_payload(decode=True)
                if payload:
                    charset = part.get_content_charset() or "utf-8"
                    collected.append(payload.decode(charset, errors="replace"))
    else:
        payload = msg.get_payload(decode=True)
        if payload:
            charset = msg.get_content_charset() or "utf-8"
            collected.append(payload.decode(charset, errors="replace"))
    raw_text = "\n".join(collected)
    raw_text = re.sub(r"<style[^>]*>[\s\S]*?</style>", " ", raw_text, flags=re.IGNORECASE)
    raw_text = re.sub(r"<script[^>]*>[\s\S]*?</script>", " ", raw_text, flags=re.IGNORECASE)
    raw_text = re.sub(r"<[^>]+>", " ", raw_text)
    raw_text = raw_text.replace("&#8377;", "₹").replace("&₹;", "₹")
    return re.sub(r"\s+", " ", raw_text).strip()


def normalize_ref(val):
    return re.sub(r"[^a-z0-9]", "", str(val or "").lower())


def amount_in_paise(val):
    try:
        return int(round(float(val) * 100))
    except Exception:
        return None


def is_eligible_mail(mail, order):
    email_paise = amount_in_paise(mail.get("amount"))
    order_paise = amount_in_paise(order.get("payable_amount") or order.get("amount"))
    if email_paise is None or order_paise is None:
        return False
    tol = amount_in_paise(CONFIG.get("amount_tolerance") or 0) or 0
    unique = bool(order.get("unique_paise"))
    base_paise = amount_in_paise(order.get("base_amount")) if unique else order_paise
    ok = (email_paise == order_paise)
    if not ok and unique and base_paise and email_paise == base_paise:
        ok = True
    if not ok and tol > 0 and abs(email_paise - order_paise) <= tol:
        ok = True
    if not ok:
        return False
    rec_ts = int(mail.get("received_ts") or 0)
    cre_ts = int(order.get("created_ts") or 0)
    exp_ts = int(order.get("expires_ts") or (cre_ts + 900))
    if not rec_ts or not cre_ts:
        return False
    return (cre_ts - 300) <= rec_ts <= (exp_ts + 300)


def matches_explicit_reference(mail, order):
    if not is_eligible_mail(mail, order):
        return False
    order_id = normalize_ref(order.get("id"))
    pay_ref = normalize_ref(order.get("reference") or order.get("utr"))
    m_ref = normalize_ref(order.get("merchant_ref"))
    m_oid = normalize_ref(mail.get("orderId"))
    m_raw = normalize_ref(mail.get("raw"))
    m_sub = normalize_ref(mail.get("subject"))
    if order_id and (m_oid == order_id or order_id in m_raw or order_id in m_sub):
        return True
    if pay_ref and len(pay_ref) >= 6 and (pay_ref in m_raw or pay_ref in m_sub):
        return True
    if m_ref and len(m_ref) >= 4 and (m_ref in m_raw or m_ref in m_sub):
        return True
    return False


def fetch_fampay_emails():
    user = CONFIG["gmail_email"].strip().lower()
    pw = re.sub(r"\s+", "", CONFIG["gmail_app_password"])
    debug = {"connected": False, "totalScanned": 0, "famMatched": 0, "error": None}
    results = []
    if not user or not pw:
        debug["error"] = "Missing Gmail address or 16-char App Password"
        return {"emails": results, "debug": debug}
    try:
        imap = imaplib.IMAP4_SSL("imap.gmail.com", 993, timeout=8)
        imap.login(user, pw)
        debug["connected"] = True
        imap.select("INBOX", readonly=True)
        typ, data = imap.search(None, "ALL")
        msg_ids = data[0].split() if (typ == "OK" and data and data[0]) else []
        newest_ids = list(reversed(msg_ids[-15:]))
        debug["totalScanned"] = len(newest_ids)
        for mid in newest_ids:
            typ, msg_data = imap.fetch(mid, "(BODY.PEEK[])")
            if typ != "OK" or not msg_data or not msg_data[0]:
                continue
            raw_bytes = msg_data[0][1]
            msg = email.message_from_bytes(raw_bytes)
            subj = decode_mime_header_str(msg.get("Subject", ""))
            sender = decode_mime_header_str(msg.get("From", ""))
            date_hdr = msg.get("Date", "")
            try:
                dt = parsedate_to_datetime(date_hdr)
                rec_ts = int(dt.timestamp())
            except Exception:
                rec_ts = int(time.time())
            body_text = extract_message_body(msg)
            if looks_like_fampay(sender, subj, body_text):
                debug["famMatched"] += 1
                full_text = f"{subj}\n{body_text}"
                amt = extract_amount(full_text)
                utr = extract_utr(full_text)
                fmp = extract_fampay_txn_id(full_text)
                oid = extract_purpose(full_text)
                if amt is not None or utr is not None or fmp is not None or oid is not None:
                    results.append({
                        "utr": utr or fmp,
                        "fampayTxnId": fmp,
                        "orderId": oid,
                        "amount": amt,
                        "subject": subj,
                        "from": sender.lower(),
                        "received_ts": rec_ts,
                        "receivedAt": datetime.fromtimestamp(rec_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "raw": body_text[:600],
                    })
            if len(results) >= 5:
                break
        imap.logout()
    except Exception as exc:
        debug["error"] = str(exc)
    return {"emails": results, "debug": debug}


# ============================================================================
# 5. WEBHOOK BACKGROUND QUEUE + RETRY WORKER
# ============================================================================
def load_webhooks():
    if not os.path.isfile(_WH_LOG_FILE):
        return []
    try:
        with open(_WH_LOG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


def save_webhooks(items):
    try:
        with open(_WH_LOG_FILE, "w", encoding="utf-8") as f:
            json.dump(items[-200:], f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def _wh_add_entry(entry):
    with _WH_LOCK:
        items = load_webhooks()
        items.append(entry)
        save_webhooks(items)


def enqueue_webhook(payload_dict):
    """Queue a webhook for async delivery. Never blocks caller."""
    if not CONFIG["webhook_url"]:
        return False
    entry_id = "wh_" + "".join(random.choice("0123456789abcdef") for _ in range(12))
    entry = {
        "id": entry_id,
        "ts": int(time.time()),
        "time": now_iso(),
        "event": payload_dict.get("event"),
        "order_id": payload_dict.get("order_id"),
        "payload": payload_dict,
        "status": "pending",
        "attempts": 0,
        "last_error": None,
    }
    _wh_add_entry(entry)
    _WH_QUEUE.put(entry_id)
    return True


def _wh_deliver(entry_id, retry=False):
    with _WH_LOCK:
        items = load_webhooks()
        entry = next((x for x in items if x.get("id") == entry_id), None)
        if not entry:
            return False
        payload = json.dumps(entry["payload"]).encode("utf-8")
        entry["status"] = "pending"
        entry["attempts"] = int(entry.get("attempts") or 0) + 1
        save_webhooks(items)

    sig = hmac.new(CONFIG["webhook_secret"].encode("utf-8"), payload, hashlib.sha256).hexdigest()
    max_attempts = 3
    ok = False
    last_err = None
    for attempt in range(max_attempts):
        try:
            req = Request(
                CONFIG["webhook_url"],
                data=payload,
                headers={"Content-Type": "application/json", "X-PayZapy-Signature": sig},
                method="POST",
            )
            urlopen(req, timeout=6)
            ok = True
            last_err = None
            break
        except Exception as exc:
            last_err = str(exc)
            if attempt < max_attempts - 1:
                time.sleep(2 ** attempt)

    with _WH_LOCK:
        items = load_webhooks()
        for x in items:
            if x.get("id") == entry_id:
                x["status"] = "delivered" if ok else "failed"
                x["last_error"] = last_err
                x["attempts"] = int(x.get("attempts") or 0)
                x["last_try"] = now_iso()
                break
        save_webhooks(items)

    append_log("webhook" if ok else "webhook_error",
               "Webhook delivered" if ok else f"Webhook failed: {last_err}",
               {"order_id": entry.get("order_id"), "event": entry.get("event")})
    return ok


def webhook_worker():
    while not _WH_WORKER_STOP.is_set():
        try:
            entry_id = _WH_QUEUE.get(timeout=1.0)
        except _queue.Empty:
            continue
        try:
            _wh_deliver(entry_id)
        except Exception:
            pass
        finally:
            try:
                _WH_QUEUE.task_done()
            except Exception:
                pass


def start_webhook_worker():
    if os.environ.get("VERCEL"):
        return None
    t = threading.Thread(target=webhook_worker, daemon=True)
    t.start()
    return t


def fire_webhook(payload_dict):
    """Backwards-compatible: enqueue async (non-blocking)."""
    return enqueue_webhook(payload_dict)


# ============================================================================
# 6. UTR GUARD + PAID MARKING
# ============================================================================
def mark_order_paid(order, all_orders, mail):
    utr = mail.get("utr") or mail.get("fampayTxnId") or order.get("reference")
    if utr and utr in _USED_UTRS:
        append_log("duplicate_utr", f"Duplicate UTR blocked: {utr}", {"order_id": order["id"]})
        return
    if utr:
        _USED_UTRS.add(utr)
    order["status"] = "paid"
    order["utr"] = utr
    order["paid_at"] = now_iso()
    append_event(order, "paid", {"utr": utr})
    all_orders[order["id"]] = order
    save_orders(all_orders)
    append_log("paid", f"Order paid: {order['id']}", {"utr": utr, "amount": order["amount"]})
    if CONFIG["webhook_url"]:
        enqueue_webhook({
            "event": "payment.Success", "status": "paid",
            "order_id": order["id"], "merchant_ref": order.get("merchant_ref"),
            "amount": order["amount"], "utr": utr,
            "paid_at": order["paid_at"], "metadata": order.get("metadata") or {},
        })


def verify_order_against_mailbox(order, all_orders):
    scan = fetch_fampay_emails()
    emails = scan["emails"]
    debug = scan["debug"]
    target_paise = amount_in_paise(order.get("payable_amount") or order.get("amount"))
    pending_same = [
        o for o in all_orders.values()
        if o.get("status") == "pending"
        and amount_in_paise(o.get("payable_amount") or o.get("amount")) == target_paise
    ]
    append_event(order, "verify_attempt", {"connected": debug.get("connected")})
    for mail in emails:
        matched = matches_explicit_reference(mail, order)
        if not matched and len(pending_same) == 1 and pending_same[0].get("id") == order.get("id"):
            matched = is_eligible_mail(mail, order)
        if matched:
            mark_order_paid(order, all_orders, mail)
            return {"paid": True, "debug": debug}
    return {"paid": False, "debug": debug}


# ============================================================================
# 7. AUTO-VERIFY + ARCHIVE WORKERS
# ============================================================================
def _auto_verify_cycle(force=False):
    with _VERIFY_LOCK:
        now_ts = int(time.time())
        min_gap = 1 if force else int(CONFIG.get("auto_verify_seconds", 1))
        if not force and (now_ts - int(_LAST_VERIFY_TS.get("ts") or 0)) < min_gap:
            return
        orders = load_orders()
        pending = [o for o in orders.values() if o.get("status") == "pending" and now_ts <= int(o.get("expires_ts", 0))]
        paid_now = 0
        if pending:
            scan = fetch_fampay_emails()
            emails = scan.get("emails", [])
            for order in pending:
                target_paise = amount_in_paise(order.get("payable_amount") or order.get("amount"))
                pending_same = [o for o in orders.values() if o.get("status") == "pending"
                                and amount_in_paise(o.get("payable_amount") or o.get("amount")) == target_paise]
                matched = None
                for mail in emails:
                    if matches_explicit_reference(mail, order):
                        matched = mail; break
                    if (len(pending_same) == 1 and pending_same[0].get("id") == order.get("id")
                            and is_eligible_mail(mail, order)):
                        matched = mail; break
                if matched:
                    mark_order_paid(order, orders, matched)
                    paid_now += 1
        changed = False
        for oid, o in list(orders.items()):
            if o.get("status") == "pending" and now_ts > int(o.get("expires_ts", 0)):
                o["status"] = "expired"
                o["expired_at"] = now_iso()
                append_event(o, "expired")
                orders[oid] = o
                changed = True
                append_log("expired", f"Order expired: {oid}", {"amount": o.get("amount")})
                if CONFIG["webhook_url"]:
                    enqueue_webhook({
                        "event": "payment.Expired", "status": "expired",
                        "order_id": oid, "merchant_ref": o.get("merchant_ref"),
                        "amount": o.get("amount"), "expired_at": now_iso(),
                        "metadata": o.get("metadata") or {},
                    })
        if changed:
            save_orders(orders)
        _LAST_VERIFY_TS["ts"] = now_ts
        save_autostate()
        _AUTO_STATS["last_run_ts"] = now_ts
        _AUTO_STATS["last_checked"] = len(pending)
        _AUTO_STATS["last_paid"] = paid_now
        _AUTO_STATS["cycles"] += 1


def maybe_auto_verify():
    try:
        _auto_verify_cycle(force=False)
    except Exception:
        pass


def auto_verify_loop():
    _AUTO_STATS["running"] = True
    while not _AUTO_STOP.is_set():
        try:
            _auto_verify_cycle(force=True)
        except Exception:
            pass
        _AUTO_STOP.wait(CONFIG["auto_verify_seconds"])
    _AUTO_STATS["running"] = False


def archive_old_orders(force=False):
    days = int(CONFIG.get("archive_days", 30))
    if days <= 0 and not force:
        return 0
    cutoff = time.time() - days * 86400
    orders = load_orders()
    archive = load_archive()
    moved = 0
    for oid, o in list(orders.items()):
        created = int(o.get("created_ts") or 0)
        status = o.get("status")
        if status in ("paid", "expired") and created and created < cutoff:
            archive[oid] = o
            orders.pop(oid, None)
            moved += 1
    if moved:
        save_archive(archive)
        save_orders(orders)
        append_log("archive", f"Archived {moved} orders older than {days} days")
    return moved


def archive_loop():
    interval = max(300, int(CONFIG.get("archive_interval", 3600)))
    while not _ARCHIVE_STOP.is_set():
        _ARCHIVE_STOP.wait(interval)
        if not _ARCHIVE_STOP.is_set():
            try:
                archive_old_orders()
            except Exception:
                pass


def start_workers():
    if os.environ.get("VERCEL"):
        _AUTO_STATS["running"] = True
        return None
    start_webhook_worker()
    t = threading.Thread(target=auto_verify_loop, daemon=True)
    t.start()
    t2 = threading.Thread(target=archive_loop, daemon=True)
    t2.start()
    return t


# ============================================================================
# 8. SHARED CSS (unchanged visuals + banner style)
# ============================================================================
SITE_CSS = r"""
  *{box-sizing:border-box;margin:0;padding:0;-webkit-tap-highlight-color:transparent}
  html{-webkit-text-size-adjust:100%;text-size-adjust:100%}
  :root{--bg:#f6f6f4;--ink:#111;--muted:#6b7280;--line:#e5e7eb;--orange:#ff5a1f;--green:#16a34a;--red:#dc2626;--blue:#2563eb;--card:#fff;--shadow:6px 6px 0 #111;--input:#fff}
  body.dark{--bg:#0b1220;--ink:#e6edf7;--muted:#8a9bb8;--line:#1f2a44;--card:#121b2e;--shadow:6px 6px 0 #000;--input:#0b1220}
  body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;background:var(--bg);color:var(--ink);min-height:100vh;line-height:1.45;overflow-x:hidden;width:100%}
  .hidden{display:none!important}
  .mono{font-family:ui-monospace,Menlo,Consolas,monospace}
  .muted{color:var(--muted);font-size:12px}
  .topbar{background:var(--orange);color:#fff;padding:10px 12px;display:flex;align-items:center;justify-content:space-between;gap:8px;position:sticky;top:0;z-index:40;box-shadow:0 2px 0 #111;flex-wrap:nowrap;min-height:52px;width:100%}
  .top-left{display:flex;align-items:center;gap:8px;min-width:0;flex:1 1 auto;overflow:hidden}
  .brand{display:flex;align-items:center;gap:8px;font-weight:900;font-size:16px;white-space:nowrap;min-width:0;overflow:hidden}
  .brand .logo{width:28px;height:28px;border-radius:8px;background:#fff;color:var(--orange);display:flex;align-items:center;justify-content:center;font-weight:900;flex:0 0 auto}
  .brand-name{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0;display:block}
  .hamburger{background:rgba(255,255,255,.22);color:#fff;border:none;width:38px;height:38px;border-radius:9px;font-size:18px;font-weight:900;display:flex;align-items:center;justify-content:center;cursor:pointer;flex:0 0 auto}
  .top-right{display:flex;gap:6px;align-items:center;flex:0 0 auto}
  .top-right button,.top-right a{background:rgba(255,255,255,.2);color:#fff;padding:7px 10px;border-radius:999px;font-size:12px;font-weight:800;text-decoration:none;border:none;cursor:pointer;white-space:nowrap}
  .top-right .icon-btn{padding:7px 9px;font-size:13px}
  .top-right .logout-btn{padding:7px 10px;font-size:12px}
  .sidebar{position:fixed;top:0;left:0;bottom:0;width:min(250px,82vw);background:var(--card);border-right:2px solid #111;z-index:60;transform:translateX(-100%);transition:transform .22s ease;display:flex;flex-direction:column;padding:18px 14px;overflow-y:auto;-webkit-overflow-scrolling:touch}
  .sidebar.open{transform:translateX(0)}
  .sidebar-overlay{position:fixed;inset:0;background:rgba(0,0,0,.45);z-index:55;display:none}
  .sidebar-overlay.open{display:block}
  .sidebar-brand{display:flex;align-items:center;gap:8px;font-weight:900;font-size:17px;margin-bottom:18px}
  .sidebar-brand .logo{width:30px;height:30px;border-radius:8px;background:var(--orange);color:#fff;display:flex;align-items:center;justify-content:center;font-weight:900}
  .side-item{display:flex;align-items:center;gap:10px;width:100%;padding:12px;border-radius:10px;border:2px solid transparent;background:transparent;color:var(--ink);font-weight:800;font-size:14px;text-align:left;margin-bottom:4px;text-decoration:none;cursor:pointer}
  .side-item:hover{background:var(--bg)}
  .side-item.active{background:#111;color:#fff;border-color:#111}
  .side-sep{height:2px;background:var(--line);margin:10px 0}
  .side-foot{margin-top:auto;font-size:11px;color:var(--muted);padding-top:10px;border-top:2px solid var(--line)}
  .wrap{max-width:1120px;margin:0 auto;padding:18px 14px 80px;width:100%}
  @media(min-width:960px){
    body.has-sidebar .sidebar{transform:translateX(0)}
    body.has-sidebar .sidebar-overlay{display:none!important}
    body.has-sidebar .wrap{margin-left:250px;max-width:none;padding-left:26px}
    body.has-sidebar .topbar{margin-left:250px;width:calc(100% - 250px)}
    .hamburger{display:none}
  }
  @media(max-width:480px){
    .topbar{padding:8px 10px;gap:6px}
    .brand{font-size:14px}
    .brand .logo{width:26px;height:26px;font-size:15px}
    .top-right{gap:4px}
    .top-right button,.top-right a{padding:6px 8px;font-size:11px}
    .top-right .icon-btn{padding:6px 7px;font-size:12px}
    .top-right .logout-btn{padding:6px 8px;font-size:11px}
  }
  .hero-strip{display:flex;align-items:flex-end;justify-content:space-between;gap:12px;margin-bottom:16px;flex-wrap:wrap}
  .hero-strip h1{font-size:24px;font-weight:900;letter-spacing:-.6px;line-height:1.15}
  .hero-strip p{font-size:12px;color:var(--muted);margin-top:4px}
  .pill{display:inline-flex;align-items:center;gap:6px;background:var(--card);border:2px solid #111;border-radius:999px;padding:6px 11px;font-size:11px;font-weight:800;box-shadow:3px 3px 0 #111;white-space:nowrap}
  .dot{width:8px;height:8px;border-radius:50%;background:var(--green);flex:0 0 auto}
  .card{background:var(--card);border:2px solid #111;border-radius:16px;padding:18px;box-shadow:var(--shadow);margin-bottom:16px}
  .card h2{font-size:17px;font-weight:900;margin-bottom:6px}
  .card .sub{font-size:12px;color:var(--muted);margin-bottom:12px}
  .btn-primary{background:var(--orange);color:#fff;border:none;border-radius:10px;padding:12px 16px;font-weight:900;box-shadow:4px 4px 0 #111;white-space:nowrap;cursor:pointer;min-height:44px;font-size:14px}
  .btn-primary:active{transform:translate(2px,2px);box-shadow:2px 2px 0 #111}
  .btn-primary:disabled{opacity:.55;cursor:not-allowed}
  .btn-dark{background:#111;color:#fff;border:none;border-radius:10px;padding:11px 15px;font-weight:800;white-space:nowrap;cursor:pointer;min-height:42px;font-size:13px}
  .btn-ghost{background:var(--card);color:var(--ink);border:2px solid #111;border-radius:10px;padding:10px 14px;font-weight:800;white-space:nowrap;cursor:pointer;min-height:42px;font-size:13px}
  .btn-sm{padding:9px 12px;font-size:12px;border-radius:8px;min-height:38px}
  label{display:block;font-size:11px;font-weight:900;letter-spacing:.6px;color:var(--muted);text-transform:uppercase;margin:12px 0 6px}
  input,select,textarea{width:100%;padding:12px;background:var(--input);border:2px solid #111;border-radius:10px;color:var(--ink);outline:none;font-weight:700;font-size:16px;font-family:inherit;min-height:46px}
  @media(min-width:768px){input,select,textarea{font-size:14px}}
  input:focus,select:focus,textarea:focus{border-color:var(--orange);box-shadow:0 0 0 3px rgba(255,90,31,.16)}
  .row{display:flex;gap:12px;flex-wrap:wrap;align-items:flex-end}
  .row > div{flex:1 1 150px;min-width:0}
  .actions{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
  .badge{padding:4px 10px;border-radius:999px;font-size:11px;font-weight:900;white-space:nowrap;display:inline-block}
  .badge.paid{background:#dcfce7;color:#166534;border:1px solid #86efac}
  .badge.pending{background:#ffedd5;color:#9a3412;border:1px solid #fdba74}
  .badge.expired{background:#fee2e2;color:#991b1b;border:1px solid #fca5a5}
  .badge.failed{background:#fee2e2;color:#991b1b;border:1px solid #fca5a5}
  .badge.delivered{background:#dcfce7;color:#166534;border:1px solid #86efac}
  .linkbox{background:var(--input);border:2px dashed #94a3b8;border-radius:10px;padding:12px;margin-top:12px;word-break:break-all;font-size:11.5px}
  .toast{position:fixed;bottom:20px;right:14px;left:14px;max-width:380px;margin-left:auto;background:#111;color:#fff;padding:13px 18px;border-radius:12px;font-size:13px;font-weight:800;z-index:99;opacity:0;transform:translateY(12px);transition:opacity .2s,transform .2s;pointer-events:none;box-shadow:0 12px 30px rgba(0,0,0,.35)}
  .toast.show{opacity:1;transform:translateY(0)}
  .toast.err{background:var(--red)}
  .stats{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:16px}
  @media(max-width:820px){.stats{grid-template-columns:repeat(2,1fr)}}
  .stat{background:var(--card);border:2px solid #111;border-radius:14px;padding:13px;box-shadow:4px 4px 0 #111;min-width:0}
  .stat .k{font-size:10px;font-weight:900;color:var(--muted);text-transform:uppercase}
  .stat .v{font-size:20px;font-weight:900;margin-top:5px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  @media(max-width:480px){.stat .v{font-size:18px}}
  .grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px}
  @media(max-width:760px){.grid{grid-template-columns:1fr}}
  .tcard{background:var(--card);border:2px solid #111;border-radius:16px;overflow:hidden;box-shadow:var(--shadow);display:flex;flex-direction:column;min-width:0}
  .tcard .top{padding:11px 13px;border-bottom:2px solid #111;display:flex;align-items:center;justify-content:space-between;gap:8px}
  .tcard .idx{background:var(--orange);color:#fff;font-weight:900;font-size:12px;padding:4px 9px;border-radius:7px;flex:0 0 auto}
  .tcard .body{padding:13px}
  .tcard .amt{font-size:24px;font-weight:900}
  .tcard .oid{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:11px;color:var(--muted);word-break:break-all;margin-top:3px}
  .kv{display:flex;justify-content:space-between;gap:10px;font-size:12px;margin-top:8px;color:var(--muted)}
  .kv b{color:var(--ink);text-align:right;word-break:break-word}
  .tcard .foot{display:flex;gap:8px;padding:0 13px 13px;flex-wrap:wrap}
  .empty{background:var(--card);border:2px dashed #cbd5e1;border-radius:14px;padding:26px 16px;text-align:center;color:var(--muted);font-size:13px}
  .tabs{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:14px}
  .tab{background:var(--card);border:2px solid #111;border-radius:999px;padding:8px 13px;font-size:12px;font-weight:900;color:var(--ink);cursor:pointer}
  .tab.active{background:#111;color:#fff}
  .filter-row{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:14px}
  .filter-row input{flex:1 1 200px;min-width:0;max-width:300px}
  .log-item{display:flex;gap:10px;padding:9px 0;border-bottom:1px solid var(--line);font-size:12px;flex-wrap:wrap}
  .log-time{color:var(--muted);min-width:78px;flex:0 0 auto}
  .log-level{font-weight:900;min-width:70px;text-transform:uppercase;font-size:10px;flex:0 0 auto}
  .modal-overlay{position:fixed;inset:0;background:rgba(17,17,17,.55);display:none;align-items:center;justify-content:center;z-index:80;padding:12px;overflow:auto}
  .modal-overlay.show{display:flex}
  .modal{background:var(--card);border:2px solid #111;border-radius:18px;padding:16px;width:100%;max-width:660px;max-height:92vh;overflow:auto;box-shadow:8px 8px 0 #111;-webkit-overflow-scrolling:touch}
  .modal pre{background:#111;color:#f9fafb;border-radius:10px;padding:12px;font-size:11px;overflow:auto;max-height:200px;margin-top:10px;white-space:pre-wrap;word-break:break-all}
  .qr-preview{width:160px;height:160px;border:2px solid #111;border-radius:12px;padding:6px;background:#fff;display:flex;align-items:center;justify-content:center;margin:8px auto}
  .qr-preview img{width:100%;height:100%;object-fit:contain}
  .bars{display:flex;align-items:flex-end;gap:8px;height:110px;padding:8px 4px 0}
  .bar-wrap{flex:1;display:flex;flex-direction:column;align-items:center;gap:4px;min-width:0}
  .bar{width:100%;background:var(--orange);border:2px solid #111;border-radius:6px 6px 0 0}
  .bar-label{font-size:10px;color:var(--muted);font-weight:800;text-align:center;overflow:hidden;text-overflow:ellipsis;max-width:100%}
  .banner{background:#fff7ed;border:2px solid #111;border-radius:14px;padding:12px 14px;margin-bottom:14px;box-shadow:4px 4px 0 #111;display:flex;align-items:flex-start;justify-content:space-between;gap:10px;flex-wrap:wrap}
  body.dark .banner{background:#2a1d12}
  .banner .b-title{font-weight:900;font-size:13px;color:#9a3412}
  .banner .b-list{font-size:12px;color:var(--muted);margin-top:4px}
  .banner button{background:transparent;border:2px solid #111;border-radius:8px;padding:5px 9px;font-weight:800;cursor:pointer;font-size:12px}
  @media(max-width:480px){
    .wrap{padding:14px 10px 76px}
    .hero-strip h1{font-size:21px}
    .card{padding:14px}
    .btn-primary,.btn-dark,.btn-ghost{padding:11px 13px;font-size:13px}
  }
"""


# ============================================================================
# 9. PAYMENT PAGE (unchanged clean design)
# ============================================================================
PAY_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no, viewport-fit=cover">
<meta name="theme-color" content="#ff5a1f">
<title>Secure UPI Payment — FamPay</title>
<style>
""" + SITE_CSS + r"""
  .pay-wrap{max-width:860px;margin:0 auto;padding:18px 12px 60px;width:100%}
  .pay-hero{background:linear-gradient(135deg,var(--orange) 0%,#ff7a2f 55%,#ff9f43 100%);color:#fff;border:2px solid #111;border-radius:20px;padding:20px;margin-bottom:16px;box-shadow:var(--shadow);position:relative;overflow:hidden}
  .pay-hero:after{content:"₹";position:absolute;right:16px;top:-18px;font-size:110px;font-weight:900;opacity:.14;line-height:1;pointer-events:none}
  .pay-hero .merchant{font-size:13px;font-weight:800;opacity:.95;word-break:break-word}
  .pay-hero .amount{font-size:clamp(32px,8vw,42px);font-weight:900;margin-top:4px;letter-spacing:-1px}
  .pay-hero .ref{font-size:11px;font-family:ui-monospace,Menlo,Consolas,monospace;opacity:.9;margin-top:6px;word-break:break-all}
  .pay-grid{display:grid;grid-template-columns:1.05fr .95fr;gap:16px;align-items:start}
  @media(max-width:700px){.pay-grid{grid-template-columns:1fr}}
  .qr-card{text-align:center}
  .qr-frame{width:min(236px,78vw);aspect-ratio:1/1;height:auto;margin:8px auto 12px;padding:12px;border-radius:18px;border:3px solid #111;background:#fff;box-shadow:6px 6px 0 var(--orange);position:relative;display:flex;align-items:center;justify-content:center}
  .qr-frame img{width:100%;height:100%;object-fit:contain;border-radius:10px;display:block}
  .qr-frame.expired img{filter:grayscale(1);opacity:.3}
  .qr-watermark{position:absolute;inset:0;display:none;align-items:center;justify-content:center;font-size:15px;font-weight:900;letter-spacing:1px;color:#b91c1c;background:rgba(255,255,255,.75);border-radius:14px}
  .qr-frame.expired .qr-watermark{display:flex}
  .qr-logo{position:absolute;width:44px;height:44px;border-radius:12px;background:#fff;border:2px solid #111;display:flex;align-items:center;justify-content:center;font-weight:900;color:var(--orange);font-size:19px;box-shadow:0 4px 12px rgba(0,0,0,.15)}
  .qr-tools{display:flex;gap:8px;justify-content:center;flex-wrap:wrap;margin-top:12px}
  .upi-box{background:#111;color:#fff;border-radius:12px;padding:11px 12px;margin:12px 0 0;word-break:break-all;font-size:11px;font-family:ui-monospace,Menlo,Consolas,monospace;text-align:left}
  .pay-status{display:flex;align-items:center;justify-content:center;gap:9px;padding:14px;border-radius:12px;font-size:13px;font-weight:900;border:2px solid #111;margin-top:10px;text-align:center}
  .pay-status.pending{background:#ffedd5;color:#9a3412}
  .pay-status.paid{background:#dcfce7;color:#166534}
  .pay-status.expired{background:#fee2e2;color:#991b1b}
  .spinner{width:14px;height:14px;border:2px solid #9a3412;border-top-color:transparent;border-radius:50%;animation:spin .7s linear infinite;flex:0 0 auto}
  @keyframes spin{to{transform:rotate(360deg)}}
  .timer-row{display:flex;align-items:center;justify-content:space-between;background:var(--card);border:2px solid #111;border-radius:12px;padding:11px 13px;margin-top:10px}
  .timer-val{font-weight:900;font-size:14px;color:var(--orange);font-family:ui-monospace,Menlo,Consolas,monospace}
  .progress{height:8px;background:var(--line);border-radius:99px;overflow:hidden;margin-top:8px;border:1px solid #111}
  .progress > i{display:block;height:100%;background:var(--orange);width:100%;transition:width 1s linear}
  .timeline{margin-top:14px}
  .tl-item{display:flex;gap:10px;font-size:12px;padding:8px 0;border-bottom:1px dashed var(--line);align-items:flex-start}
  .tl-dot{width:10px;height:10px;border-radius:50%;background:var(--orange);margin-top:4px;flex:0 0 auto}
  .tl-dot.done{background:var(--green)}
  .paid-overlay{position:fixed;inset:0;background:rgba(17,17,17,.55);display:none;align-items:center;justify-content:center;z-index:60;padding:14px}
  .paid-overlay.show{display:flex}
  .paid-card{background:var(--card);border:2px solid #111;border-radius:18px;padding:24px;text-align:center;max-width:320px;width:100%;box-shadow:8px 8px 0 #111}
  .paid-icon{width:70px;height:70px;border-radius:50%;background:var(--green);color:#fff;display:flex;align-items:center;justify-content:center;font-size:34px;margin:0 auto 12px}
  .device-hint{background:var(--card);border:2px dashed #94a3b8;border-radius:10px;padding:10px 12px;font-size:12px;color:var(--muted);margin-top:12px}
  .secure-note{font-size:11px;color:var(--muted);text-align:center;margin-top:14px}
</style>
</head>
<body>
<div class="topbar">
  <div class="top-left">
    <div class="brand"><span class="logo">₹</span> <span class="brand-name" id="brandLabel">FamPay Secure Pay</span></div>
  </div>
</div>

<div class="pay-wrap">
  <div class="pay-hero">
    <div class="merchant" id="merchantName">Merchant</div>
    <div class="amount" id="amountBig">₹0.00</div>
    <div class="ref" id="orderRef">Order …</div>
  </div>

  <div class="pay-grid">
    <div class="card qr-card">
      <h2>Scan QR to Pay</h2>
      <p class="sub">Works with GPay, PhonePe, Paytm &amp; any UPI app</p>
      <div class="qr-frame" id="qrFrame">
        <img id="qrImg" alt="UPI QR" loading="lazy">
        <div class="qr-logo">₹</div>
        <div class="qr-watermark">EXPIRED</div>
      </div>
      <div class="qr-tools">
        <button class="btn-ghost btn-sm" type="button" onclick="copyPayPage()">Copy Payment Link</button>
        <button class="btn-primary btn-sm" type="button" onclick="downloadQr()">Download QR</button>
      </div>
      <div class="upi-box" id="upiLinkBox">…</div>
    </div>

    <div class="card">
      <h2>Payment Status</h2>
      <p class="sub">Auto-verified in ~1 second</p>

      <div class="pay-status pending" id="statusBox">
        <span class="spinner"></span><span id="statusText">Waiting for payment…</span>
      </div>

      <div class="timer-row">
        <span class="muted">Time remaining</span>
        <span class="timer-val" id="timerVal">--:--</span>
      </div>
      <div class="progress"><i id="timerBar" style="width:100%"></i></div>

      <div class="timeline">
        <div class="tl-item"><span class="tl-dot done"></span><span>Order created</span></div>
        <div class="tl-item"><span class="tl-dot"></span><span>Waiting for UPI payment</span></div>
        <div class="tl-item"><span class="tl-dot"></span><span>Payment verified</span></div>
      </div>

      <div class="actions" id="paidActions" style="display:none">
        <a class="btn-dark btn-sm" id="receiptBtn" target="_blank" rel="noopener" style="text-decoration:none;display:inline-flex;align-items:center">View Receipt ↗</a>
        <button class="btn-ghost btn-sm" type="button" onclick="copyReceipt()">Copy Receipt Text</button>
      </div>
      <div class="actions" id="pendingActions">
        <button class="btn-ghost btn-sm" type="button" id="extendBtn" onclick="requestExtend()">Request more time (+15m)</button>
      </div>

      <div class="device-hint" id="deviceHint">Detecting device…</div>
      <div class="secure-note">🔒 Secured by FamPay UPI • Automatic verification</div>
    </div>
  </div>
</div>

<div class="paid-overlay" id="paidOverlay">
  <div class="paid-card">
    <div class="paid-icon">✓</div>
    <h2>Payment Successful</h2>
    <p id="paidDetail">Your payment has been confirmed.</p>
  </div>
</div>

<div class="toast" id="toast"></div>

<script>
(function(){
  "use strict";
  var ORDER_ID = new URLSearchParams(location.search).get("order_id") || "";
  var REDIRECT = new URLSearchParams(location.search).get("redirect") || "";
  var order = null, pollTimer = null, tickTimer = null, overlayShown = false, busy = false;

  window.toast = function(msg, err){
    var t = document.getElementById("toast");
    t.textContent = msg;
    t.className = "toast show" + (err ? " err" : "");
    clearTimeout(toast._t);
    toast._t = setTimeout(function(){ t.classList.remove("show"); }, 2400);
  };
  function playPaidSound(){
    try{ if(navigator.vibrate) navigator.vibrate([120,60,120]); }catch(e){}
    try{
      var Ctx = window.AudioContext || window.webkitAudioContext;
      if(!Ctx) return;
      var ctx = new Ctx(), o = ctx.createOscillator(), g = ctx.createGain();
      o.connect(g); g.connect(ctx.destination);
      o.type = "sine"; o.frequency.value = 880;
      o.start(); o.stop(ctx.currentTime + 0.25);
    }catch(e){}
  }
  function detectDeviceHint(){
    var ua = navigator.userAgent || "";
    var hint = "Scan this QR with your phone's UPI app.";
    if(/Android/i.test(ua) || /iPhone|iPad|iPod/i.test(ua))
      hint = "Open your UPI app and scan, or copy this payment link to another device.";
    document.getElementById("deviceHint").textContent = hint;
  }
  async function safeJson(res){
    try{ return await res.json(); }catch(e){ return { status:"error", message:"Invalid server response (HTTP " + res.status + ")" }; }
  }
  async function loadOrder(){
    if(!ORDER_ID){
      document.getElementById("statusBox").className = "pay-status expired";
      document.getElementById("statusText").textContent = "Missing order_id";
      return;
    }
    try{
      var res = await fetch("/v1/public/order?order_id=" + encodeURIComponent(ORDER_ID), {cache:"no-store"});
      var d = await safeJson(res);
      if(!res.ok){
        document.getElementById("statusBox").className = "pay-status expired";
        document.getElementById("statusText").textContent = d.message || "Order not found";
        return;
      }
      applyOrder(d);
      renderStatus(d.status);
      if(d.status === "pending"){ startTick(); startPolling(); }
    }catch(e){
      document.getElementById("statusBox").className = "pay-status expired";
      document.getElementById("statusText").textContent = "Network error — please refresh";
    }
  }
  function applyOrder(d){
    order = d;
    document.getElementById("merchantName").textContent = d.merchant_name || "Merchant";
    if(d.api_brand) document.getElementById("brandLabel").textContent = d.api_brand + " Secure Pay";
    document.getElementById("orderRef").textContent = "Order " + d.order_id;
    document.getElementById("amountBig").textContent = "₹" + Number(d.amount || 0).toFixed(2);
    var img = document.getElementById("qrImg");
    img.onerror = function(){ this.onerror = null; this.src = "https://quickchart.io/qr?text=" + encodeURIComponent(d.upi_link || "") + "&size=300"; };
    img.src = d.qr_url || "";
    document.getElementById("upiLinkBox").textContent = d.upi_link || "";
    document.getElementById("receiptBtn").href = "/receipt?order_id=" + encodeURIComponent(d.order_id);
  }
  function renderStatus(status){
    var box = document.getElementById("statusBox");
    var dots = document.querySelectorAll(".tl-dot");
    var qrf = document.getElementById("qrFrame");
    var pa = document.getElementById("paidActions"), pe = document.getElementById("pendingActions");
    if(status === "paid"){
      box.className = "pay-status paid";
      box.innerHTML = '<span>✅ Payment successful!</span>';
      stopPolling(); stopTick();
      if(dots[1]) dots[1].classList.add("done");
      if(dots[2]) dots[2].classList.add("done");
      pa.style.display = "flex"; pe.style.display = "none";
      if(!overlayShown){
        overlayShown = true;
        playPaidSound();
        document.getElementById("paidDetail").textContent =
          "₹" + Number(order.amount).toFixed(2) + (order.utr ? " • UTR " + order.utr : "");
        document.getElementById("paidOverlay").classList.add("show");
        setTimeout(function(){ document.getElementById("paidOverlay").classList.remove("show"); }, 2600);
        if(REDIRECT){
          setTimeout(function(){
            var sep = REDIRECT.indexOf("?") >= 0 ? "&" : "?";
            location.href = REDIRECT + sep + "order_id=" + encodeURIComponent(ORDER_ID) + "&status=paid";
          }, 1900);
        }
      }
    } else if(status === "expired"){
      box.className = "pay-status expired";
      box.innerHTML = '<span>⏱ Payment window expired</span>';
      qrf.classList.add("expired");
      stopPolling(); stopTick();
      pa.style.display = "none"; pe.style.display = "flex";
    } else {
      box.className = "pay-status pending";
      box.innerHTML = '<span class="spinner"></span><span>Waiting for payment…</span>';
      qrf.classList.remove("expired");
      pa.style.display = "none"; pe.style.display = "flex";
    }
  }
  function startPolling(){
    stopPolling();
    pollTimer = setInterval(async function(){
      try{
        var res = await fetch("/v1/public/order?order_id=" + encodeURIComponent(ORDER_ID), {cache:"no-store"});
        if(!res.ok) return;
        var d = await safeJson(res);
        if(d && d.status && d.status !== "pending"){ applyOrder(d); renderStatus(d.status); }
      }catch(e){}
    }, 1200);
  }
  function stopPolling(){ if(pollTimer){ clearInterval(pollTimer); pollTimer = null; } }
  function startTick(){
    stopTick();
    var expires = order.expires_ts || (Math.floor(Date.now()/1000) + 900);
    var total = Math.max(1, expires - (order.created_ts || (expires - 900)));
    var update = function(){
      var left = Math.max(0, expires - Math.floor(Date.now()/1000));
      var m = Math.floor(left/60), s = left%60;
      document.getElementById("timerVal").textContent = String(m).padStart(2,"0") + ":" + String(s).padStart(2,"0");
      document.getElementById("timerBar").style.width = Math.max(0, Math.min(100, (left/total)*100)) + "%";
      if(left <= 0) renderStatus("expired");
    };
    update(); tickTimer = setInterval(update, 1000);
  }
  function stopTick(){ if(tickTimer){ clearInterval(tickTimer); tickTimer = null; } }
  window.copyPayPage = function(){
    var url = location.origin + "/pay?order_id=" + encodeURIComponent(ORDER_ID);
    navigator.clipboard.writeText(url).then(function(){ toast("Payment link copied"); })
      .catch(function(){ toast("Copy failed — long-press to copy", true); });
  };
  window.copyReceipt = function(){
    if(!order) return;
    var txt = "Payment Receipt\nOrder: " + order.order_id + "\nAmount: ₹" + Number(order.amount).toFixed(2) +
      "\nUTR: " + (order.utr || "-") + "\nPaid At: " + (order.paid_at || "-");
    navigator.clipboard.writeText(txt).then(function(){ toast("Receipt copied"); })
      .catch(function(){ toast("Copy failed", true); });
  };
  window.requestExtend = async function(){
    if(!order || busy) return;
    busy = true;
    var btn = document.getElementById("extendBtn");
    btn.disabled = true; btn.textContent = "Extending…";
    try{
      var res = await fetch("/v1/extend", {
        method:"POST", headers:{"Content-Type":"application/json"},
        body: JSON.stringify({ order_id: ORDER_ID, minutes: 15 })
      });
      var d = await safeJson(res);
      if(!res.ok) throw new Error(d.message || "Failed");
      toast("Extended by 15 minutes");
      order.expires_ts = d.expires_ts;
      renderStatus("pending");
      startTick();
    }catch(e){ toast("Extend failed: " + e.message, true); }
    finally{ busy = false; btn.disabled = false; btn.textContent = "Request more time (+15m)"; }
  };
  window.downloadQr = async function(){
    if(!order || !order.qr_url){ toast("QR not available", true); return; }
    var url = order.qr_url;
    try{
      var res = await fetch(url, {mode:"cors"});
      if(!res.ok) throw new Error("Fetch failed");
      var blob = await res.blob();
      var blobUrl = URL.createObjectURL(blob);
      var a = document.createElement("a");
      a.href = blobUrl; a.download = "upi-qr-" + (ORDER_ID || "order") + ".png";
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(function(){ URL.revokeObjectURL(blobUrl); }, 1500);
      toast("QR downloaded");
    }catch(e){
      var a2 = document.createElement("a");
      a2.href = url; a2.download = "upi-qr-" + (ORDER_ID || "order") + ".png"; a2.target = "_blank";
      document.body.appendChild(a2); a2.click(); a2.remove();
      toast("QR download started");
    }
  };

  detectDeviceHint();
  loadOrder();
})();
</script>
</body>
</html>"""


# ============================================================================
# 10. ADMIN CONSOLE (banner + webhook queue + archive + analytics funnel)
# ============================================================================
ADMIN_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no, viewport-fit=cover">
<meta name="theme-color" content="#ff5a1f">
<title>FamPay UPI — Admin Console</title>
<style>
""" + SITE_CSS + r"""
  #loginScreen{min-height:100vh;display:flex;align-items:center;justify-content:center;padding:18px}
  .login-card{background:var(--card);border:2px solid #111;border-radius:18px;padding:26px;width:100%;max-width:390px;box-shadow:var(--shadow)}
  .login-card .kicker{display:inline-block;background:var(--orange);color:#fff;font-size:11px;font-weight:900;padding:4px 9px;border-radius:6px;margin-bottom:12px}
  .login-card h1{font-size:23px;font-weight:900}
  .login-card p{font-size:13px;color:var(--muted);margin:6px 0 16px}
  #appShell{display:none}
  .log-box{max-height:340px;overflow:auto;-webkit-overflow-scrolling:touch}
  .brand-swatches{display:flex;gap:8px;margin-top:8px;flex-wrap:wrap}
  .swatch{width:30px;height:30px;border-radius:8px;border:2px solid #111;cursor:pointer}
  .preset-row{display:flex;gap:8px;margin-top:10px;flex-wrap:wrap}
  .create-submit-row{margin-top:16px;display:flex;gap:10px;flex-wrap:wrap}
  .create-submit-row .btn-primary{flex:1 1 180px}
  .key-row{display:flex;align-items:center;justify-content:space-between;gap:8px;padding:10px 0;border-bottom:1px solid var(--line);flex-wrap:wrap}
  .wh-row{display:flex;justify-content:space-between;gap:10px;padding:10px 0;border-bottom:1px solid var(--line);flex-wrap:wrap;font-size:12px}
</style>
</head>
<body>

<div id="loginScreen">
  <div class="login-card">
    <span class="kicker">FamPay • Admin</span>
    <h1>Sign in to console</h1>
    <p>Manage payment links, transactions, settings, API keys and logs.</p>
    <label for="loginUser">Username</label>
    <input id="loginUser" placeholder="admin" autocomplete="username" autocapitalize="none">
    <label for="loginPass">Password</label>
    <input id="loginPass" type="password" placeholder="••••••••" autocomplete="current-password">
    <button class="btn-primary" id="loginBtn" style="width:100%;margin-top:16px" type="button" onclick="doLogin()">Sign In →</button>
    <p style="margin-top:14px;font-size:12px;text-align:center;color:var(--muted)">
      Default: <b>admin</b> / <b>fampay123</b>
    </p>
  </div>
</div>

<div id="appShell">
  <div class="topbar">
    <div class="top-left">
      <button class="hamburger" type="button" aria-label="Menu" onclick="toggleSidebar()">☰</button>
      <div class="brand"><span class="logo">₹</span> <span class="brand-name" id="brandTitle">FamPay Console</span></div>
    </div>
    <div class="top-right">
      <a href="/setup" title="Setup">⚙</a>
      <button class="icon-btn" type="button" aria-label="Toggle theme" title="Theme" onclick="toggleDark()">◐</button>
      <button class="logout-btn" type="button" onclick="doLogout()">Logout</button>
    </div>
  </div>

  <div class="sidebar-overlay" id="sidebarOverlay" onclick="toggleSidebar(false)"></div>
  <aside class="sidebar" id="sidebar">
    <div class="sidebar-brand"><span class="logo">₹</span> <span id="sideBrand">FamPay</span></div>

    <button class="side-item active" type="button" data-tab="dashboard" onclick="showTab('dashboard',this)">📊 Dashboard</button>
    <button class="side-item" type="button" data-tab="create" onclick="showTab('create',this)">＋ Create Link</button>
    <button class="side-item" type="button" data-tab="analytics" onclick="showTab('analytics',this)">📈 Analytics</button>
    <div class="side-sep"></div>
    <button class="side-item" type="button" data-tab="settings" onclick="showTab('settings',this)">⚙️ Settings</button>
    <button class="side-item" type="button" data-tab="security" onclick="showTab('security',this)">🛡️ Security</button>
    <button class="side-item" type="button" data-tab="logs" onclick="showTab('logs',this)">📝 Logs</button>
    <div class="side-sep"></div>
    <a class="side-item" href="/setup">🛠 Setup</a>
    <a class="side-item" href="/docs" target="_blank" rel="noopener">📘 API Docs ↗</a>

    <div class="side-foot">
      Auto-verify: <b id="sideAuto">1s</b><br>
      UPI: <b id="sideUpi">—</b>
    </div>
  </aside>

  <div class="wrap">
    <!-- DASHBOARD -->
    <section id="tab-dashboard">
      <div id="expiredBanner" class="banner hidden">
        <div>
          <div class="b-title">⏱ Recently expired orders</div>
          <div class="b-list" id="expiredBannerList"></div>
        </div>
        <button type="button" onclick="dismissExpiredBanner()">Dismiss</button>
      </div>

      <div class="hero-strip">
        <div><h1>Transactions</h1><p>Live payment feed • auto-verified every second</p></div>
        <div class="pill"><span class="dot"></span><span id="autoPill">Auto-verify active</span></div>
      </div>
      <div class="stats">
        <div class="stat"><div class="k">Total Orders</div><div class="v" id="statTotal">0</div></div>
        <div class="stat"><div class="k">Paid Amount</div><div class="v" id="statPaid">₹0</div></div>
        <div class="stat"><div class="k">Pending</div><div class="v" id="statPending">0</div></div>
        <div class="stat"><div class="k">Paid Count</div><div class="v" id="statPaidCount">0</div></div>
      </div>
      <div class="filter-row">
        <button class="tab active" type="button" data-filter="all" onclick="setFilter('all',this)">All</button>
        <button class="tab" type="button" data-filter="pending" onclick="setFilter('pending',this)">Pending</button>
        <button class="tab" type="button" data-filter="paid" onclick="setFilter('paid',this)">Paid</button>
        <button class="tab" type="button" data-filter="expired" onclick="setFilter('expired',this)">Expired</button>
        <input id="searchBox" placeholder="Search order ID, UTR, note…" oninput="renderOrders()" autocapitalize="none">
        <button class="btn-ghost btn-sm" type="button" id="refreshBtn" onclick="loadOrders(true)">↻ Refresh</button>
        <button class="btn-ghost btn-sm" type="button" id="verifyAllBtn" onclick="verifyAll()">Verify All Pending</button>
        <button class="btn-ghost btn-sm" type="button" onclick="exportData('csv')">Export CSV</button>
        <button class="btn-ghost btn-sm" type="button" onclick="exportData('json')">Export JSON</button>
        <button class="btn-ghost btn-sm" type="button" id="archiveBtn" onclick="archiveNow()">Archive Old</button>
      </div>
      <div id="ordersGrid" class="grid"><div class="empty">Loading transactions…</div></div>
    </section>

    <!-- CREATE -->
    <section id="tab-create" class="hidden">
      <div class="hero-strip"><div><h1>Create payment link</h1><p>Generates UPI QR and hosted payment page</p></div></div>
      <div class="card">
        <label for="createAmount">Amount (₹)</label>
        <input id="createAmount" type="number" inputmode="decimal" min="1" step="0.01" placeholder="100.00">
        <div class="preset-row">
          <button class="btn-ghost btn-sm" type="button" onclick="setAmount(10)">₹10</button>
          <button class="btn-ghost btn-sm" type="button" onclick="setAmount(50)">₹50</button>
          <button class="btn-ghost btn-sm" type="button" onclick="setAmount(100)">₹100</button>
          <button class="btn-ghost btn-sm" type="button" onclick="setAmount(500)">₹500</button>
          <button class="btn-ghost btn-sm" type="button" onclick="setAmount(1000)">₹1,000</button>
        </div>
        <div class="row" style="margin-top:12px">
          <div><label for="createEmail">Customer email (optional)</label><input id="createEmail" type="email" inputmode="email" placeholder="customer@example.com" autocapitalize="none"></div>
          <div><label for="createMerchantRef">Merchant reference (optional)</label><input id="createMerchantRef" placeholder="INV-2026-001" autocapitalize="none"></div>
        </div>
        <div class="row" style="margin-top:6px">
          <div><label for="createDiscount">Discount (₹)</label><input id="createDiscount" type="number" inputmode="decimal" min="0" step="0.01" placeholder="0"></div>
          <div><label for="createFee">Fee (₹)</label><input id="createFee" type="number" inputmode="decimal" min="0" step="0.01" placeholder="0"></div>
        </div>
        <label for="createNote">Customer name / note (optional)</label>
        <input id="createNote" placeholder="Order #123 / Name">
        <label for="createRedirect">Redirect URL after payment (optional)</label>
        <input id="createRedirect" type="url" inputmode="url" placeholder="https://yoursite.com/thanks" autocapitalize="none">
        <div class="create-submit-row">
          <button class="btn-primary" id="createBtn" type="button" onclick="createOrder()">Create Payment Link →</button>
        </div>
        <div id="createResult" class="hidden">
          <div class="linkbox mono" id="upiLinkOut"></div>
          <div class="actions">
            <button class="btn-ghost btn-sm" type="button" onclick="copyLink()">Copy UPI Link</button>
            <button class="btn-ghost btn-sm" type="button" onclick="copyPayPage()">Copy Pay Page</button>
            <a class="btn-dark btn-sm" id="openPayPage" target="_blank" rel="noopener" style="text-decoration:none;display:inline-flex;align-items:center">Open Pay Page ↗</a>
          </div>
          <div style="margin-top:10px;font-size:12px;color:var(--muted)" id="createMeta"></div>
        </div>
      </div>
    </section>

    <!-- ANALYTICS -->
    <section id="tab-analytics" class="hidden">
      <div class="hero-strip">
        <div><h1>Analytics</h1><p>Funnel, collections and success rate</p></div>
        <button class="btn-ghost btn-sm" type="button" onclick="loadStats()">↻ Refresh</button>
      </div>
      <div class="stats">
        <div class="stat"><div class="k">Today</div><div class="v" id="anToday">₹0</div></div>
        <div class="stat"><div class="k">This Week</div><div class="v" id="anWeek">₹0</div></div>
        <div class="stat"><div class="k">This Month</div><div class="v" id="anMonth">₹0</div></div>
        <div class="stat"><div class="k">Success Rate</div><div class="v" id="anRate">0%</div></div>
      </div>
      <div class="card">
        <h2>Funnel</h2>
        <div id="funnelBox" class="muted">Loading…</div>
      </div>
      <div class="card">
        <h2>Top merchant references</h2>
        <div id="topRefsBox" class="muted">Loading…</div>
      </div>
      <div class="card"><h2>Daily collections (last 7 days)</h2><div class="bars" id="barsBox"></div></div>
      <div class="card"><h2>Average payment time</h2><div style="font-size:26px;font-weight:900" id="anAvgTime">—</div></div>
    </section>

    <!-- SETTINGS -->
    <section id="tab-settings" class="hidden">
      <div class="hero-strip"><div><h1>Settings</h1><p>Gmail IMAP, branding, API keys and webhook queue</p></div></div>
      <div class="card">
        <h2>Gmail IMAP</h2>
        <label for="setEmail">Gmail Address</label><input id="setEmail" type="email" inputmode="email" autocapitalize="none" placeholder="you@gmail.com">
        <label for="setAppPass">App Password (16 chars, no spaces)</label><input id="setAppPass" autocapitalize="none" placeholder="xxxxxxxxxxxxxxxx">
        <div class="actions"><button class="btn-primary" id="saveSettingsBtn" type="button" onclick="saveSettings()">Save &amp; Apply</button></div>
      </div>

      <div class="card">
        <h2>Branding &amp; UPI</h2>
        <div class="row">
          <div><label for="setMerchant">Merchant Name</label><input id="setMerchant" placeholder="roshan Thakur"></div>
          <div><label for="setBrand">API Brand</label><input id="setBrand" placeholder="roshan Thakur"></div>
        </div>
        <div class="row" style="margin-top:6px">
          <div><label for="setUpi">UPI ID</label><input id="setUpi" autocapitalize="none" placeholder="yrrkumar@fam"></div>
          <div>
            <label for="setAccent">Accent Color</label><input id="setAccent" placeholder="#ff5a1f">
            <div class="brand-swatches">
              <span class="swatch" style="background:#ff5a1f" onclick="pickAccent('#ff5a1f')"></span>
              <span class="swatch" style="background:#2563eb" onclick="pickAccent('#2563eb')"></span>
              <span class="swatch" style="background:#16a34a" onclick="pickAccent('#16a34a')"></span>
              <span class="swatch" style="background:#7c3aed" onclick="pickAccent('#7c3aed')"></span>
              <span class="swatch" style="background:#dc2626" onclick="pickAccent('#dc2626')"></span>
            </div>
          </div>
        </div>
        <div class="row" style="margin-top:6px">
          <div><label for="setQrSize">QR Size</label><input id="setQrSize" type="number" inputmode="numeric" placeholder="300"></div>
          <div><label for="setTolerance">Amount tolerance (₹)</label><input id="setTolerance" type="number" inputmode="decimal" step="0.01" placeholder="0"></div>
          <div><label for="setUniquePaise">Unique paise</label><select id="setUniquePaise"><option value="1">On</option><option value="0">Off</option></select></div>
        </div>
        <div class="actions"><button class="btn-primary" id="saveBrandingBtn" type="button" onclick="saveBranding()">Save Branding</button></div>
      </div>

      <div class="card">
        <h2>API Keys</h2>
        <div class="row">
          <div><label for="newKeyName">Key name</label><input id="newKeyName" placeholder="mobile-app" autocapitalize="none"></div>
          <div style="flex:0 0 auto"><button class="btn-primary" id="createKeyBtn" type="button" onclick="createApiKey()">Generate API Key</button></div>
        </div>
        <div id="keysBox" style="margin-top:12px"></div>
      </div>

      <div class="card">
        <h2>Webhook queue</h2>
        <p class="muted">Deliveries run in the background with retries, so slow endpoints never block verification.</p>
        <div class="actions">
          <button class="btn-ghost" type="button" id="testWebhookBtn" onclick="testWebhook()">Send Test Webhook</button>
          <button class="btn-ghost btn-sm" type="button" onclick="loadWebhooks()">↻ Refresh queue</button>
        </div>
        <div class="muted" id="webhookMsg" style="margin-top:10px"></div>
        <div id="whQueueBox" style="margin-top:12px"><div class="muted">Loading queue…</div></div>
      </div>

      <div class="card">
        <h2>Verify webhook signature</h2>
        <label for="vwBody">Raw body</label>
        <textarea id="vwBody" placeholder='{"event":"payment.Success"}' rows="3"></textarea>
        <label for="vwSig">Signature</label>
        <input id="vwSig" autocapitalize="none" placeholder="X-PayZapy-Signature">
        <div class="actions"><button class="btn-ghost btn-sm" type="button" onclick="verifyWebhook()">Verify Signature</button></div>
        <div class="muted" id="vwResult" style="margin-top:8px"></div>
      </div>
    </section>

    <!-- SECURITY -->
    <section id="tab-security" class="hidden">
      <div class="hero-strip">
        <div><h1>Security</h1><p>Sessions, IP blocklist and health checks</p></div>
        <button class="btn-ghost btn-sm" type="button" onclick="loadSecurity()">↻ Refresh</button>
      </div>
      <div class="card">
        <h2>Active Sessions</h2>
        <div id="sessionsBox"></div>
        <div class="actions"><button class="btn-ghost btn-sm" type="button" id="logoutAllBtn" onclick="logoutAll()">Logout All Sessions</button></div>
      </div>
      <div class="card">
        <h2>Blocked IPs</h2>
        <div id="blockedBox"></div>
        <div class="row" style="margin-top:10px">
          <div><label for="blockIpInput">IP address</label><input id="blockIpInput" inputmode="decimal" autocapitalize="none" placeholder="1.2.3.4"></div>
          <div style="flex:0 0 auto">
            <button class="btn-ghost btn-sm" type="button" onclick="blockIp(true)">Block</button>
            <button class="btn-ghost btn-sm" type="button" onclick="blockIp(false)">Unblock</button>
          </div>
        </div>
      </div>
      <div class="card">
        <h2>Deep Health Check</h2>
        <div id="healthBox" class="muted">Run a check…</div>
        <div class="actions"><button class="btn-ghost btn-sm" type="button" id="healthBtn" onclick="deepHealth()">Run Deep Check</button></div>
      </div>
      <div class="card">
        <h2>Archive</h2>
        <div class="muted" id="archiveBox">Loading…</div>
        <div class="actions"><button class="btn-ghost btn-sm" type="button" id="archiveBtn2" onclick="archiveNow()">Archive now</button></div>
      </div>
    </section>

    <!-- LOGS -->
    <section id="tab-logs" class="hidden">
      <div class="hero-strip">
        <div><h1>Activity Logs</h1><p>Recent events from auto-verification, webhooks and expiry</p></div>
        <button class="btn-ghost btn-sm" type="button" id="logsBtn" onclick="loadLogs()">↻ Refresh</button>
      </div>
      <div class="card log-box" id="logsBox"><div class="empty">Loading logs…</div></div>
    </section>
  </div>
</div>

<!-- ORDER MODAL -->
<div class="modal-overlay" id="orderModal">
  <div class="modal">
    <button class="close" type="button" onclick="closeModal()" style="float:right;background:var(--card);border:2px solid #111;border-radius:8px;padding:6px 10px;font-weight:900;cursor:pointer">✕</button>
    <h3 id="mOrderId">Order</h3>
    <div class="muted" id="mMeta"></div>
    <div style="display:flex;gap:14px;flex-wrap:wrap;align-items:flex-start">
      <div class="qr-preview"><img id="mQr" alt="QR" loading="lazy"></div>
      <div style="flex:1 1 200px;min-width:0">
        <div class="kv"><span>Amount</span><b id="mAmount">—</b></div>
        <div class="kv"><span>Status</span><b id="mStatus">—</b></div>
        <div class="kv"><span>UTR</span><b id="mUtr">—</b></div>
        <div class="kv"><span>Merchant ref</span><b id="mMerchantRef">—</b></div>
        <div class="kv"><span>Email</span><b id="mEmail">—</b></div>
        <div class="kv"><span>Created</span><b id="mCreated">—</b></div>
        <div class="kv"><span>Expires</span><b id="mExpires">—</b></div>
        <div class="kv"><span>Paid at</span><b id="mPaid">—</b></div>
        <div class="kv"><span>Note</span><b id="mNote">—</b></div>
      </div>
    </div>
    <label style="margin-top:10px" for="mEditNote">Edit note</label>
    <input id="mEditNote" placeholder="Update note…">
    <div class="actions">
      <button class="btn-ghost btn-sm" type="button" onclick="mSaveNote()">Save Note</button>
      <button class="btn-ghost btn-sm" type="button" onclick="mCopyId()">Copy Order ID</button>
      <button class="btn-ghost btn-sm" type="button" onclick="mCopyPay()">Copy Pay URL</button>
      <a class="btn-dark btn-sm" id="mOpenPay" target="_blank" rel="noopener" style="text-decoration:none;display:inline-flex;align-items:center">Open Pay Page ↗</a>
      <a class="btn-ghost btn-sm" id="mOpenReceipt" target="_blank" rel="noopener" style="text-decoration:none;display:inline-flex;align-items:center">Receipt ↗</a>
      <button class="btn-ghost btn-sm" type="button" onclick="mExtend()">Extend +15m</button>
      <button class="btn-ghost btn-sm" type="button" onclick="mReplay()">Replay Webhook</button>
      <button class="btn-ghost btn-sm" type="button" onclick="mRegenQr()">Regenerate QR</button>
      <button class="btn-primary btn-sm" type="button" onclick="mMarkPaid()">Mark Paid Manually</button>
    </div>
    <div class="tl" id="mTimeline" style="display:flex;flex-direction:column;gap:4px;margin-top:8px;font-size:11px"></div>
    <pre id="mJson">{}</pre>
  </div>
</div>

<div class="toast" id="toast"></div>

<script>
(function(){
  "use strict";
  var API_BASE = "";
  var ordersCache = [], lastCreated = null, activeFilter = "all", modalOrder = null;
  var sessionToken = localStorage.getItem("fp_token") || "";
  var inFlight = {};
  var lastExpiredIds = [];

  if(localStorage.getItem("fp_theme") === "dark") document.body.classList.add("dark");

  function toast(msg, err){
    var t = document.getElementById("toast");
    t.textContent = msg;
    t.className = "toast show" + (err ? " err" : "");
    clearTimeout(toast._t);
    toast._t = setTimeout(function(){ t.classList.remove("show"); }, 2400);
  }
  window.toast = toast;

  window.toggleDark = function(){
    document.body.classList.toggle("dark");
    localStorage.setItem("fp_theme", document.body.classList.contains("dark") ? "dark" : "light");
  };
  window.toggleSidebar = function(force){
    var sb = document.getElementById("sidebar");
    var ov = document.getElementById("sidebarOverlay");
    if(force === false){ sb.classList.remove("open"); ov.classList.remove("open"); return; }
    sb.classList.toggle("open"); ov.classList.toggle("open");
  };

  async function safeJson(res){
    try{ return await res.json(); }
    catch(e){ return { status:"error", message:"Invalid server response (HTTP " + res.status + ")" }; }
  }
  async function api(path, opts){
    opts = opts || {};
    var h = Object.assign({}, opts.headers || {});
    if(sessionToken) h["X-Session-Token"] = sessionToken;
    if(opts.body && !h["Content-Type"]) h["Content-Type"] = "application/json";
    opts.headers = h;
    var res;
    try{ res = await fetch(API_BASE + path, opts); }
    catch(e){ throw new Error("Network error — check your connection"); }
    var data = await safeJson(res);
    if(res.status === 401){ showLogin(); throw new Error("Session expired — please sign in again"); }
    if(!res.ok) throw new Error(data.message || ("Request failed (HTTP " + res.status + ")"));
    return data;
  }

  window.doLogin = async function(){
    var btn = document.getElementById("loginBtn");
    var u = document.getElementById("loginUser").value.trim();
    var p = document.getElementById("loginPass").value;
    if(!u || !p){ toast("Enter username and password", true); return; }
    if(inFlight.login) return;
    inFlight.login = true;
    btn.disabled = true; btn.textContent = "Signing in…";
    try{
      var d = await api("/v1/login", {method:"POST", body: JSON.stringify({username:u, password:p})});
      if(d && d.ok){
        sessionToken = d.session_token || "";
        localStorage.setItem("fp_token", sessionToken);
        enterApp();
      } else toast("Invalid credentials", true);
    }catch(e){ toast(e.message, true); }
    finally{ inFlight.login = false; btn.disabled = false; btn.textContent = "Sign In →"; }
  };
  window.doLogout = function(){
    localStorage.removeItem("fp_token");
    sessionToken = "";
    document.getElementById("appShell").style.display = "none";
    document.getElementById("loginScreen").style.display = "flex";
  };
  function showLogin(){ window.doLogout(); }
  function enterApp(){
    sessionToken = localStorage.getItem("fp_token") || sessionToken;
    document.getElementById("loginScreen").style.display = "none";
    document.getElementById("appShell").style.display = "block";
    document.body.classList.add("has-sidebar");
    loadOrders(); loadSettings(); loadBranding(); loadKeys(); loadWebhooks(); loadArchiveInfo();
  }
  (function autoRestore(){
    var tok = localStorage.getItem("fp_token") || "";
    if(tok){
      sessionToken = tok;
      fetch(API_BASE + "/v1/sessions", {headers:{"X-Session-Token": tok}})
        .then(function(r){ if(r.ok) enterApp(); else window.doLogout(); })
        .catch(function(){ window.doLogout(); });
    } else {
      document.getElementById("loginScreen").style.display = "flex";
    }
  })();

  window.showTab = function(name, btn){
    document.querySelectorAll('[id^="tab-"]').forEach(function(el){ el.classList.add("hidden"); });
    document.getElementById("tab-"+name).classList.remove("hidden");
    document.querySelectorAll(".side-item[data-tab]").forEach(function(b){ b.classList.remove("active"); });
    if(btn) btn.classList.add("active");
    if(window.innerWidth < 960) window.toggleSidebar(false);
    if(name === "dashboard") loadOrders();
    if(name === "settings"){ loadSettings(); loadBranding(); loadKeys(); loadWebhooks(); }
    if(name === "logs") loadLogs();
    if(name === "analytics") loadStats();
    if(name === "security"){ loadSecurity(); loadArchiveInfo(); }
  };
  window.setFilter = function(f, btn){
    activeFilter = f;
    document.querySelectorAll(".tab[data-filter]").forEach(function(b){ b.classList.remove("active"); });
    btn.classList.add("active");
    renderOrders();
  };

  function esc(s){ return String(s==null?"":s).replace(/[&<>"']/g, function(c){ return {"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]; }); }
  function fmtTime(iso){
    if(!iso) return "—";
    try{ var d = new Date(iso); return d.toLocaleString("en-IN",{month:"short",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit"}); }
    catch(e){ return iso; }
  }

  window.loadOrders = async function(manual){
    var btn = document.getElementById("refreshBtn");
    if(manual && btn){ btn.disabled = true; btn.textContent = "Loading…"; }
    try{
      var data = await api("/v1/list");
      ordersCache = data.orders || [];
      var auto = data.auto || {};
      document.getElementById("autoPill").textContent = auto.running
        ? ("Auto-verify • every " + auto.seconds + "s") : "Auto-verify off";
      document.getElementById("sideAuto").textContent = (auto.seconds || 1) + "s";
      renderOrders();
      renderExpiredBanner();
    }catch(e){
      document.getElementById("ordersGrid").innerHTML = '<div class="empty">Failed to load: '+esc(e.message)+'</div>';
    }finally{
      if(manual && btn){ btn.disabled = false; btn.textContent = "↻ Refresh"; }
    }
  };

  function renderExpiredBanner(){
    var dismissed = localStorage.getItem("fp_banner_dismissed") || "";
    var expired = ordersCache.filter(function(o){ return o.status === "expired"; })
      .sort(function(a,b){ return (b.expires_ts||0)-(a.expires_ts||0); });
    var recent = expired.slice(0, 3).filter(function(o){ return (o.id !== dismissed); });
    var banner = document.getElementById("expiredBanner");
    if(!recent.length){ banner.classList.add("hidden"); return; }
    banner.classList.remove("hidden");
    document.getElementById("expiredBannerList").innerHTML = recent.map(function(o){
      return '<div style="margin-top:4px">• <b>' + esc(o.id) + '</b> — ₹' + Number(o.amount||0).toFixed(2) +
        ' <button style="margin-left:6px" type="button" onclick="openOrder(\'' + esc(o.id) + '\')">Details</button></div>';
    }).join("");
    lastExpiredIds = recent.map(function(o){ return o.id; });
  }
  window.dismissExpiredBanner = function(){
    if(lastExpiredIds.length){
      localStorage.setItem("fp_banner_dismissed", lastExpiredIds[0]);
    }
    document.getElementById("expiredBanner").classList.add("hidden");
  };

  function renderOrders(){
    var grid = document.getElementById("ordersGrid");
    var q = (document.getElementById("searchBox").value || "").trim().toLowerCase();
    var list = ordersCache.slice().sort(function(a,b){ return (b.created_ts||0)-(a.created_ts||0); });
    if(activeFilter !== "all") list = list.filter(function(o){ return (o.status||"pending") === activeFilter; });
    if(q) list = list.filter(function(o){
      return String(o.id||"").toLowerCase().indexOf(q) >= 0 ||
        String(o.utr||"").toLowerCase().indexOf(q) >= 0 ||
        String(o.merchant_ref||"").toLowerCase().indexOf(q) >= 0 ||
        String((o.metadata && o.metadata.note) || "").toLowerCase().indexOf(q) >= 0;
    });
    var paidSum = 0, paidCnt = 0, pendingCnt = 0;
    ordersCache.forEach(function(o){
      if(o.status === "paid"){ paidSum += Number(o.amount||0); paidCnt++; }
      if(o.status === "pending") pendingCnt++;
    });
    document.getElementById("statTotal").textContent = ordersCache.length;
    document.getElementById("statPaid").textContent = "₹" + paidSum.toLocaleString("en-IN");
    document.getElementById("statPending").textContent = pendingCnt;
    document.getElementById("statPaidCount").textContent = paidCnt;
    if(!list.length){ grid.innerHTML = '<div class="empty">No matching transactions.</div>'; return; }
    grid.innerHTML = list.map(function(o, i){
      var st = (o.status || "pending");
      var payUrl = API_BASE + "/pay?order_id=" + encodeURIComponent(o.id);
      var note = (o.metadata && o.metadata.note) ? o.metadata.note : "";
      return '<div class="tcard">' +
        '<div class="top"><span class="idx">#' + (list.length - i) + '</span><span class="badge ' + st + '">' + st.toUpperCase() + '</span></div>' +
        '<div class="body">' +
          '<div class="amt">₹' + Number(o.amount||0).toFixed(2) + '</div>' +
          '<div class="oid">' + esc(o.id) + '</div>' +
          (o.merchant_ref ? '<div class="kv"><span>Ref</span><b>' + esc(o.merchant_ref) + '</b></div>' : '') +
          (note ? '<div class="kv"><span>Note</span><b>' + esc(note) + '</b></div>' : '') +
          '<div class="kv"><span>UTR</span><b>' + esc(o.utr || "—") + '</b></div>' +
          '<div class="kv"><span>Created</span><b>' + esc(fmtTime(o.created_at)) + '</b></div>' +
          '<div class="kv"><span>Paid at</span><b>' + esc(fmtTime(o.paid_at)) + '</b></div>' +
        '</div>' +
        '<div class="foot">' +
          '<button class="btn-primary btn-sm" type="button" onclick="openOrder(\'' + esc(o.id) + '\')">Details</button>' +
          '<a class="btn-dark btn-sm" target="_blank" rel="noopener" href="' + payUrl + '" style="text-decoration:none;display:inline-flex;align-items:center">Pay Page ↗</a>' +
          '<button class="btn-ghost btn-sm" type="button" onclick="copyOrderId(\'' + esc(o.id) + '\')">Copy ID</button>' +
          (st === "pending" ? '<button class="btn-ghost btn-sm" type="button" onclick="checkOrder(\'' + esc(o.id) + '\')">Verify</button>' : '') +
        '</div>' +
      '</div>';
    }).join("");
  }
  window.copyOrderId = function(id){ navigator.clipboard.writeText(id).then(function(){ toast("Order ID copied"); }); };
  window.checkOrder = async function(orderId){
    try{
      var data = await api("/v1/check?order_id=" + encodeURIComponent(orderId));
      toast("Order → " + String(data.status || "").toUpperCase());
      loadOrders();
    }catch(e){ toast("Check failed: " + e.message, true); }
  };
  window.verifyAll = async function(){
    var btn = document.getElementById("verifyAllBtn");
    if(inFlight.verifyAll) return;
    inFlight.verifyAll = true;
    btn.disabled = true; btn.textContent = "Verifying…";
    try{
      var d = await api("/v1/verify-all", {method:"POST"});
      toast("Verified: " + (d.paid || 0) + " paid / " + (d.checked || 0) + " checked");
      loadOrders();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.verifyAll = false; btn.disabled = false; btn.textContent = "Verify All Pending"; }
  };
  window.archiveNow = async function(){
    if(inFlight.archive) return;
    inFlight.archive = true;
    var btn = document.getElementById("archiveBtn");
    if(btn){ btn.disabled = true; btn.textContent = "Archiving…"; }
    try{
      var d = await api("/v1/archive", {method:"POST"});
      toast("Archived " + (d.moved || 0) + " orders");
      loadOrders(); loadArchiveInfo();
    }catch(e){ toast("Archive failed: " + e.message, true); }
    finally{ inFlight.archive = false; if(btn){ btn.disabled = false; btn.textContent = "Archive Old"; } }
  };
  async function loadArchiveInfo(){
    try{
      var d = await api("/v1/archive");
      document.getElementById("archiveBox").innerHTML =
        "Archived orders: <b>" + (d.count || 0) + "</b> • Older than <b>" +
        (d.archive_days || 30) + "</b> days are auto-archived.";
    }catch(e){}
  }
  window.setAmount = function(v){ document.getElementById("createAmount").value = v; };

  window.createOrder = async function(){
    var btn = document.getElementById("createBtn");
    if(inFlight.create) return;
    var amt = parseFloat(document.getElementById("createAmount").value);
    if(!amt || amt < 1){ toast("Enter valid amount (min ₹1)", true); return; }
    inFlight.create = true;
    btn.disabled = true; btn.textContent = "Creating…";
    var payload = { amount: amt };
    var emailVal = document.getElementById("createEmail").value.trim();
    var noteVal = document.getElementById("createNote").value.trim();
    var redirectVal = document.getElementById("createRedirect").value.trim();
    var mref = document.getElementById("createMerchantRef").value.trim();
    var disc = parseFloat(document.getElementById("createDiscount").value || "0");
    var fee = parseFloat(document.getElementById("createFee").value || "0");
    if(emailVal) payload.email = emailVal;
    if(mref) payload.merchant_ref = mref;
    if(disc > 0) payload.discount = disc;
    if(fee > 0) payload.fee = fee;
    if(noteVal || redirectVal){
      payload.metadata = { note: noteVal };
      if(redirectVal) payload.metadata.redirect = redirectVal;
    }
    try{
      var data = await api("/v1/create", {method:"POST", body: JSON.stringify(payload)});
      lastCreated = data;
      document.getElementById("createResult").classList.remove("hidden");
      document.getElementById("upiLinkOut").textContent = data.upi_link || "";
      var payUrl = API_BASE + "/pay?order_id=" + encodeURIComponent(data.order_id)
        + (redirectVal ? "&redirect=" + encodeURIComponent(redirectVal) : "");
      document.getElementById("openPayPage").href = payUrl;
      document.getElementById("createMeta").textContent =
        "Order " + data.order_id + " • Pay Page: " + payUrl;
      toast("Payment link created");
      loadOrders();
    }catch(e){ toast("Create failed: " + e.message, true); }
    finally{ inFlight.create = false; btn.disabled = false; btn.textContent = "Create Payment Link →"; }
  };
  window.copyLink = function(){
    if(!lastCreated) return;
    navigator.clipboard.writeText(lastCreated.upi_link).then(function(){ toast("UPI link copied"); });
  };
  window.copyPayPage = function(){
    if(!lastCreated) return;
    var payUrl = location.origin + "/pay?order_id=" + encodeURIComponent(lastCreated.order_id);
    navigator.clipboard.writeText(payUrl).then(function(){ toast("Pay page URL copied"); });
  };
  window.exportData = async function(fmt){
    try{
      var res = await fetch(API_BASE + "/v1/export?format=" + fmt, {headers:{"X-Session-Token": sessionToken}});
      if(!res.ok) throw new Error("Export failed (HTTP " + res.status + ")");
      var blob = await res.blob();
      var url = URL.createObjectURL(blob);
      var a = document.createElement("a");
      a.href = url; a.download = "orders." + fmt;
      document.body.appendChild(a); a.click(); a.remove();
      setTimeout(function(){ URL.revokeObjectURL(url); }, 1500);
      toast("Exported " + fmt.toUpperCase());
    }catch(e){ toast("Export failed: " + e.message, true); }
  };
  window.loadStats = async function(){
    try{
      var d = await api("/v1/stats");
      document.getElementById("anToday").textContent = "₹" + Number(d.today || 0).toLocaleString("en-IN");
      document.getElementById("anWeek").textContent = "₹" + Number(d.week || 0).toLocaleString("en-IN");
      document.getElementById("anMonth").textContent = "₹" + Number(d.month || 0).toLocaleString("en-IN");
      document.getElementById("anRate").textContent = Number(d.success_rate || 0).toFixed(1) + "%";
      document.getElementById("anAvgTime").textContent = (d.avg_payment_seconds != null)
        ? (Number(d.avg_payment_seconds).toFixed(1) + "s") : "—";
      var f = d.funnel || {};
      document.getElementById("funnelBox").innerHTML =
        '<div class="kv"><span>Created</span><b>' + (f.created || 0) + '</b></div>' +
        '<div class="kv"><span>Paid</span><b>' + (f.paid || 0) + ' (' + Number(f.paid_rate || 0).toFixed(1) + '%)</b></div>' +
        '<div class="kv"><span>Expired</span><b>' + (f.expired || 0) + ' (' + Number(f.expired_rate || 0).toFixed(1) + '%)</b></div>' +
        '<div class="kv"><span>Pending</span><b>' + (f.pending || 0) + '</b></div>' +
        '<div class="kv"><span>Avg time to pay</span><b>' + (f.avg_seconds != null ? Number(f.avg_seconds).toFixed(1) + 's' : '—') + '</b></div>';
      var refs = d.top_refs || [];
      document.getElementById("topRefsBox").innerHTML = refs.length
        ? refs.map(function(r){ return '<div class="kv"><span>' + esc(r.ref) + '</span><b>' + r.count + '</b></div>'; }).join("")
        : '<div class="muted">No merchant references yet.</div>';
    }catch(e){ toast("Stats failed: " + e.message, true); }
  };
  async function loadSettings(){
    try{
      var d = await api("/v1/settings");
      document.getElementById("setEmail").value = d.gmail_email || "";
      document.getElementById("setAppPass").value = d.gmail_app_password_masked || "";
    }catch(e){}
  }
  window.saveSettings = async function(){
    var btn = document.getElementById("saveSettingsBtn");
    if(inFlight.saveSettings) return;
    var email = document.getElementById("setEmail").value.trim();
    var pass = document.getElementById("setAppPass").value.replace(/\s+/g,"");
    if(!email || !pass){ toast("Email and app password are required", true); return; }
    inFlight.saveSettings = true;
    btn.disabled = true; btn.textContent = "Saving…";
    try{
      await api("/v1/settings", {method:"POST", body:JSON.stringify({ gmail_email: email, gmail_app_password: pass })});
      toast("Settings saved");
    }catch(e){ toast("Save failed: " + e.message, true); }
    finally{ inFlight.saveSettings = false; btn.disabled = false; btn.textContent = "Save & Apply"; }
  };
  async function loadBranding(){
    try{
      var d = await api("/v1/settings");
      document.getElementById("setMerchant").value = d.merchant_name || "";
      document.getElementById("setBrand").value = d.api_brand || "";
      document.getElementById("setUpi").value = d.fampay_upi || "";
      document.getElementById("setAccent").value = d.accent_color || "#ff5a1f";
      document.getElementById("brandTitle").textContent = (d.api_brand || "FamPay") + " Console";
      document.getElementById("sideBrand").textContent = (d.api_brand || "FamPay");
      document.getElementById("sideUpi").textContent = d.fampay_upi || "—";
      document.getElementById("setQrSize").value = d.qr_size || 300;
      document.getElementById("setTolerance").value = d.amount_tolerance || 0;
      document.getElementById("setUniquePaise").value = d.unique_paise ? "1" : "0";
      if(d.accent_color) document.documentElement.style.setProperty("--orange", d.accent_color);
    }catch(e){}
  }
  window.pickAccent = function(c){ document.getElementById("setAccent").value = c; };
  window.saveBranding = async function(){
    var btn = document.getElementById("saveBrandingBtn");
    if(inFlight.saveBranding) return;
    inFlight.saveBranding = true;
    btn.disabled = true; btn.textContent = "Saving…";
    try{
      await api("/v1/settings", {method:"POST", body:JSON.stringify({
        merchant_name: document.getElementById("setMerchant").value.trim(),
        api_brand: document.getElementById("setBrand").value.trim(),
        fampay_upi: document.getElementById("setUpi").value.trim(),
        accent_color: document.getElementById("setAccent").value.trim(),
        qr_size: parseInt(document.getElementById("setQrSize").value || "300", 10),
        amount_tolerance: parseFloat(document.getElementById("setTolerance").value || "0"),
        unique_paise: document.getElementById("setUniquePaise").value === "1"
      })});
      toast("Branding saved"); loadBranding();
    }catch(e){ toast("Save failed: " + e.message, true); }
    finally{ inFlight.saveBranding = false; btn.disabled = false; btn.textContent = "Save Branding"; }
  };
  async function loadKeys(){
    try{
      var d = await api("/v1/keys");
      var keys = d.keys || {};
      var entries = Object.keys(keys);
      document.getElementById("keysBox").innerHTML = entries.map(function(k){
        var info = keys[k] || {};
        return '<div class="key-row">' +
          '<div><b>' + esc(info.name || "key") + '</b> ' + (info.revoked ? '<span class="badge expired">REVOKED</span>' : '<span class="badge paid">ACTIVE</span>') +
            '<div class="mono muted">' + esc(k.slice(0, 12)) + '…' + esc(k.slice(-6)) + '</div></div>' +
          '<div class="actions" style="margin-top:0">' +
            '<button class="btn-ghost btn-sm" type="button" onclick="copyKey(\'' + esc(k) + '\')">Copy</button>' +
            (info.revoked ? '' : '<button class="btn-ghost btn-sm" type="button" onclick="revokeKey(\'' + esc(k) + '\')">Revoke</button>') +
          '</div></div>';
      }).join("") || '<div class="empty">No API keys yet.</div>';
    }catch(e){}
  }
  window.createApiKey = async function(){
    var btn = document.getElementById("createKeyBtn");
    if(inFlight.createKey) return;
    var name = document.getElementById("newKeyName").value.trim() || "key";
    inFlight.createKey = true;
    btn.disabled = true; btn.textContent = "Generating…";
    try{
      await api("/v1/keys", {method:"POST", body:JSON.stringify({name})});
      toast("API key created");
      document.getElementById("newKeyName").value = "";
      loadKeys();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.createKey = false; btn.disabled = false; btn.textContent = "Generate API Key"; }
  };
  window.copyKey = function(k){ navigator.clipboard.writeText(k).then(function(){ toast("API key copied"); }); };
  window.revokeKey = async function(k){
    try{
      await api("/v1/keys/revoke", {method:"POST", body:JSON.stringify({key:k})});
      toast("API key revoked"); loadKeys();
    }catch(e){ toast("Failed: " + e.message, true); }
  };
  window.testWebhook = async function(){
    var box = document.getElementById("webhookMsg");
    var btn = document.getElementById("testWebhookBtn");
    if(inFlight.testWebhook) return;
    inFlight.testWebhook = true;
    btn.disabled = true; btn.textContent = "Sending…"; box.textContent = "Queued…";
    try{
      var d = await api("/v1/webhook-test", {method:"POST"});
      box.textContent = d.sent ? "Test webhook queued." : (d.message || "No webhook URL configured.");
      loadWebhooks();
    }catch(e){ box.textContent = "Failed: " + e.message; }
    finally{ inFlight.testWebhook = false; btn.disabled = false; btn.textContent = "Send Test Webhook"; }
  };
  window.verifyWebhook = async function(){
    var bodyTxt = document.getElementById("vwBody").value;
    var sig = document.getElementById("vwSig").value.trim();
    try{
      var d = await api("/v1/verify-webhook", {method:"POST", body:JSON.stringify({ raw_body: bodyTxt, signature: sig })});
      document.getElementById("vwResult").textContent = d.valid ? "✅ Signature valid" : "❌ Invalid signature";
    }catch(e){ document.getElementById("vwResult").textContent = "Failed: " + e.message; }
  };
  window.loadWebhooks = async function(){
    var box = document.getElementById("whQueueBox");
    try{
      var d = await api("/v1/webhooks");
      var items = (d.webhooks || []).slice().reverse();
      if(!items.length){ box.innerHTML = '<div class="empty">No webhook events yet.</div>'; return; }
      box.innerHTML = items.map(function(w){
        var st = w.status || "pending";
        return '<div class="wh-row">' +
          '<div style="min-width:0"><b>' + esc(w.event || "") + '</b> ' +
            '<span class="badge ' + (st === "delivered" ? "delivered" : (st === "failed" ? "failed" : "pending")) + '">' + st.toUpperCase() + '</span>' +
            '<div class="mono muted">' + esc(w.order_id || "") + ' • attempts: ' + (w.attempts || 0) +
            (w.last_error ? ' • ' + esc(w.last_error.slice(0, 80)) : '') + '</div></div>' +
          '<div class="actions" style="margin-top:0">' +
          (st === "failed" ? '<button class="btn-primary btn-sm" type="button" onclick="retryWebhook(\'' + esc(w.id) + '\')">Retry</button>' : '') +
          '</div></div>';
      }).join("");
    }catch(e){ box.innerHTML = '<div class="muted">Failed: ' + esc(e.message) + '</div>'; }
  };
  window.retryWebhook = async function(id){
    try{
      await api("/v1/webhooks/retry", {method:"POST", body:JSON.stringify({id:id})});
      toast("Retry queued");
      loadWebhooks();
    }catch(e){ toast("Retry failed: " + e.message, true); }
  };
  window.loadSecurity = async function(){
    try{
      var s = await api("/v1/sessions");
      document.getElementById("sessionsBox").innerHTML = (s.sessions || []).map(function(x){
        return '<div class="kv"><span class="mono">' + esc(x.token_prefix) + '…</span><b>' + esc(fmtTime(x.expires_at)) + '</b></div>';
      }).join("") || '<div class="empty">No active sessions.</div>';
    }catch(e){}
    try{
      var b = await api("/v1/blocked");
      document.getElementById("blockedBox").innerHTML = (b.blocked_ips || []).map(function(ip){
        return '<div class="kv"><span class="mono">' + esc(ip) + '</span><b>BLOCKED</b></div>';
      }).join("") || '<div class="empty">No blocked IPs.</div>';
    }catch(e){}
  };
  window.logoutAll = async function(){
    var btn = document.getElementById("logoutAllBtn");
    if(inFlight.logoutAll) return;
    inFlight.logoutAll = true; btn.disabled = true; btn.textContent = "Logging out…";
    try{ await api("/v1/logout-all", {method:"POST"}); toast("All sessions logged out"); window.doLogout(); }
    catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.logoutAll = false; btn.disabled = false; btn.textContent = "Logout All Sessions"; }
  };
  window.blockIp = async function(block){
    var ip = document.getElementById("blockIpInput").value.trim();
    if(!ip){ toast("Enter IP", true); return; }
    try{
      await api("/v1/block-ip", {method:"POST", body:JSON.stringify({ip:ip, block:block})});
      toast(block ? "IP blocked" : "IP unblocked"); loadSecurity();
    }catch(e){ toast("Failed: " + e.message, true); }
  };
  window.deepHealth = async function(){
    var btn = document.getElementById("healthBtn");
    if(inFlight.health) return;
    inFlight.health = true; btn.disabled = true; btn.textContent = "Checking…";
    document.getElementById("healthBox").textContent = "Running deep check…";
    try{
      var d = await api("/health?deep=1");
      var checks = d.checks || {};
      document.getElementById("healthBox").innerHTML = Object.keys(checks).map(function(k){
        return '<div class="kv"><span>' + esc(k) + '</span><b>' + (checks[k] ? "✅" : "❌") + '</b></div>';
      }).join("") || '<div class="muted">No checks returned.</div>';
    }catch(e){ document.getElementById("healthBox").textContent = "Failed: " + e.message; }
    finally{ inFlight.health = false; btn.disabled = false; btn.textContent = "Run Deep Check"; }
  };
  window.loadLogs = async function(){
    var btn = document.getElementById("logsBtn");
    if(btn){ btn.disabled = true; btn.textContent = "Loading…"; }
    try{
      var d = await api("/v1/logs");
      var logs = (d.logs || []).slice().reverse();
      var box = document.getElementById("logsBox");
      if(!logs.length){ box.innerHTML = '<div class="empty">No activity yet.</div>'; return; }
      box.innerHTML = logs.map(function(l){
        return '<div class="log-item"><span class="log-time">' + esc(fmtTime(l.time)) + '</span>' +
          '<span class="log-level">' + esc(l.level) + '</span><span>' + esc(l.message) + '</span></div>';
      }).join("");
    }catch(e){ document.getElementById("logsBox").innerHTML = '<div class="empty">Failed: '+esc(e.message)+'</div>'; }
    finally{ if(btn){ btn.disabled = false; btn.textContent = "↻ Refresh"; } }
  };

  window.openOrder = function(id){
    var o = ordersCache.find(function(x){ return x.id === id; });
    if(!o){ toast("Order not found", true); return; }
    modalOrder = o;
    document.getElementById("mOrderId").textContent = o.id;
    document.getElementById("mMeta").textContent = "Created " + fmtTime(o.created_at);
    document.getElementById("mAmount").textContent = "₹" + Number(o.amount||0).toFixed(2);
    document.getElementById("mStatus").textContent = (o.status || "pending").toUpperCase();
    document.getElementById("mUtr").textContent = o.utr || "—";
    document.getElementById("mMerchantRef").textContent = o.merchant_ref || "—";
    document.getElementById("mEmail").textContent = o.email || "—";
    document.getElementById("mCreated").textContent = fmtTime(o.created_at);
    document.getElementById("mExpires").textContent = fmtTime(o.expires_at);
    document.getElementById("mPaid").textContent = fmtTime(o.paid_at);
    document.getElementById("mNote").textContent = (o.metadata && o.metadata.note) || "—";
    document.getElementById("mEditNote").value = (o.metadata && o.metadata.note) || "";
    document.getElementById("mQr").src = o.qr_url || "";
    document.getElementById("mOpenPay").href = location.origin + "/pay?order_id=" + encodeURIComponent(o.id);
    document.getElementById("mOpenReceipt").href = location.origin + "/receipt?order_id=" + encodeURIComponent(o.id);
    document.getElementById("mTimeline").innerHTML = (o.events || []).map(function(ev){
      return '<div style="display:flex;gap:8px;border-bottom:1px dashed var(--line);padding:4px 0">' +
        '<b>' + esc(ev.e) + '</b><span class="muted">' + esc(fmtTime(ev.t)) + '</span></div>';
    }).join("");
    document.getElementById("mJson").textContent = JSON.stringify(o, null, 2);
    document.getElementById("orderModal").classList.add("show");
  };
  window.closeModal = function(){ document.getElementById("orderModal").classList.remove("show"); modalOrder = null; };
  window.mCopyId = function(){ if(modalOrder) navigator.clipboard.writeText(modalOrder.id).then(function(){ toast("Order ID copied"); }); };
  window.mCopyPay = function(){
    if(!modalOrder) return;
    var url = location.origin + "/pay?order_id=" + encodeURIComponent(modalOrder.id);
    navigator.clipboard.writeText(url).then(function(){ toast("Pay URL copied"); });
  };
  window.mSaveNote = async function(){
    if(!modalOrder || inFlight.mSaveNote) return;
    inFlight.mSaveNote = true;
    try{
      await api("/v1/order-note", {method:"POST", body:JSON.stringify({ order_id: modalOrder.id, note: document.getElementById("mEditNote").value })});
      toast("Note saved"); window.closeModal(); loadOrders();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.mSaveNote = false; }
  };
  window.mExtend = async function(){
    if(!modalOrder || inFlight.mExtend) return;
    inFlight.mExtend = true;
    try{
      await api("/v1/extend", {method:"POST", body:JSON.stringify({ order_id: modalOrder.id, minutes: 15 })});
      toast("Extended +15m"); window.closeModal(); loadOrders();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.mExtend = false; }
  };
  window.mReplay = async function(){
    if(!modalOrder || inFlight.mReplay) return;
    inFlight.mReplay = true;
    try{
      var d = await api("/v1/webhook-replay", {method:"POST", body:JSON.stringify({ order_id: modalOrder.id })});
      toast(d.sent ? "Webhook queued" : "Replay failed", !d.sent);
      loadWebhooks();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.mReplay = false; }
  };
  window.mRegenQr = async function(){
    if(!modalOrder || inFlight.mRegenQr) return;
    inFlight.mRegenQr = true;
    try{
      await api("/v1/order-note", {method:"POST", body:JSON.stringify({ order_id: modalOrder.id, regenerate_qr: true })});
      toast("QR regenerated"); window.closeModal(); loadOrders();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.mRegenQr = false; }
  };
  window.mMarkPaid = async function(){
    if(!modalOrder || inFlight.mMarkPaid) return;
    inFlight.mMarkPaid = true;
    try{
      await api("/v1/mark-paid", {method:"POST", body:JSON.stringify({ order_id: modalOrder.id })});
      toast("Marked as paid"); window.closeModal(); loadOrders();
    }catch(e){ toast("Failed: " + e.message, true); }
    finally{ inFlight.mMarkPaid = false; }
  };

  setInterval(function(){ if(sessionToken) loadOrders(); }, 3000);
})();
</script>
</body>
</html>"""


# ============================================================================
# 11. SETUP PAGE (unchanged)
# ============================================================================
SETUP_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no, viewport-fit=cover">
<meta name="theme-color" content="#ff5a1f">
<title>FamPay Setup</title>
<style>
""" + SITE_CSS + r"""
  .setup-wrap{max-width:860px;margin:0 auto;padding:18px 14px 80px;width:100%}
  .status-row{display:flex;gap:8px;flex-wrap:wrap;margin-top:10px}
  .pill-s{padding:6px 11px;border-radius:999px;border:2px solid #111;background:var(--card);font-size:12px;font-weight:800}
</style>
</head>
<body>
<div class="topbar">
  <div class="top-left"><div class="brand"><span class="logo">₹</span> <span class="brand-name">Setup &amp; Configuration</span></div></div>
  <div class="top-right">
    <a href="/">← Admin</a>
    <button class="icon-btn" type="button" onclick="toggleDark()">◐</button>
  </div>
</div>

<div class="setup-wrap">
  <div class="card">
    <h2>1. Gmail IMAP (Auto Verification)</h2>
    <p class="muted">Auto-verification scans this inbox for FamPay payment emails.</p>
    <label for="gmailEmail">Gmail Address</label>
    <input id="gmailEmail" type="email" inputmode="email" autocapitalize="none" placeholder="you@gmail.com">
    <label for="gmailPass">App Password (16 chars, no spaces)</label>
    <input id="gmailPass" autocapitalize="none" placeholder="xxxxxxxxxxxxxxxx">
    <div class="actions">
      <button class="btn-primary" id="saveGmailBtn" type="button" onclick="saveGmail()">Save Gmail</button>
      <button class="btn-ghost" id="testImapBtn" type="button" onclick="testImap()">Test IMAP Connection</button>
    </div>
    <div id="imapMsg" class="muted" style="margin-top:8px"></div>
  </div>

  <div class="card">
    <h2>2. UPI &amp; Branding</h2>
    <div class="row">
      <div><label for="upiId">UPI ID</label><input id="upiId" autocapitalize="none" placeholder="yourname@fam"></div>
      <div><label for="merchantName">Merchant Name</label><input id="merchantName" placeholder="Merchant"></div>
    </div>
    <div class="row" style="margin-top:6px">
      <div><label for="apiBrand">API Brand</label><input id="apiBrand" placeholder="Brand"></div>
      <div><label for="accentColor">Accent Color</label><input id="accentColor" placeholder="#ff5a1f"></div>
    </div>
    <div class="row" style="margin-top:6px">
      <div><label for="qrSize">QR Size</label><input id="qrSize" type="number" inputmode="numeric" placeholder="300"></div>
      <div><label for="tolerance">Amount Tolerance (₹)</label><input id="tolerance" type="number" inputmode="decimal" step="0.01" placeholder="0"></div>
      <div><label for="uniquePaise">Unique Paise</label><select id="uniquePaise"><option value="1">On</option><option value="0">Off</option></select></div>
    </div>
    <div class="actions"><button class="btn-primary" id="saveBrandingBtn" type="button" onclick="saveBranding()">Save Branding</button></div>
  </div>

  <div class="card">
    <h2>3. Webhook</h2>
    <label for="webhookUrl">Webhook URL</label>
    <input id="webhookUrl" type="url" inputmode="url" autocapitalize="none" placeholder="https://example.com/webhook">
    <label for="webhookSecret">Webhook Secret</label>
    <input id="webhookSecret" autocapitalize="none" placeholder="whsec_...">
    <div class="actions">
      <button class="btn-primary" id="saveWebhookBtn" type="button" onclick="saveWebhook()">Save Webhook</button>
      <button class="btn-ghost" id="testWebhookBtn" type="button" onclick="testWebhook()">Send Test Webhook</button>
    </div>
    <div id="webhookMsg" class="muted" style="margin-top:8px"></div>
  </div>

  <div class="card">
    <h2>4. Admin Credentials</h2>
    <div class="row">
      <div><label for="adminUser">Admin Username</label><input id="adminUser" autocapitalize="none" placeholder="admin"></div>
      <div><label for="adminPass">Admin Password</label><input id="adminPass" type="password" placeholder="new password"></div>
    </div>
    <div class="actions"><button class="btn-primary" id="saveAdminBtn" type="button" onclick="saveAdmin()">Save Credentials</button></div>
  </div>

  <div class="card">
    <h2>5. API Keys</h2>
    <div class="row">
      <div><label for="newKeyName">Key name</label><input id="newKeyName" placeholder="mobile-app" autocapitalize="none"></div>
      <div style="flex:0 0 auto"><button class="btn-primary" id="createKeyBtn" type="button" onclick="createApiKey()">Generate Key</button></div>
    </div>
    <div id="keysBox" style="margin-top:12px"></div>
  </div>

  <div class="card">
    <h2>6. Health &amp; Status</h2>
    <div class="actions"><button class="btn-ghost" id="healthBtn" type="button" onclick="checkHealth()">Run Health Check</button></div>
    <div id="healthBox" class="status-row"></div>
  </div>
</div>

<div class="toast" id="toast"></div>

<script>
(function(){
  "use strict";
  var sessionToken = localStorage.getItem("fp_token") || "";
  var inFlight = {};
  function toast(msg, err){
    var t = document.getElementById("toast");
    t.textContent = msg; t.className = "toast show" + (err ? " err" : "");
    clearTimeout(toast._t);
    toast._t = setTimeout(function(){ t.classList.remove("show"); }, 2400);
  }
  window.toggleDark = function(){
    document.body.classList.toggle("dark");
    localStorage.setItem("fp_theme", document.body.classList.contains("dark") ? "dark" : "light");
  };
  if(localStorage.getItem("fp_theme") === "dark") document.body.classList.add("dark");

  async function safeJson(res){
    try{ return await res.json(); } catch(e){ return { status:"error", message:"Invalid server response (HTTP " + res.status + ")" }; }
  }
  async function api(path, opts){
    opts = opts || {};
    opts.headers = Object.assign({"X-Session-Token": sessionToken, "Content-Type":"application/json"}, opts.headers || {});
    var res;
    try{ res = await fetch(path, opts); } catch(e){ throw new Error("Network error — check connection"); }
    var data = await safeJson(res);
    if(!res.ok) throw new Error(data.message || ("Request failed (HTTP " + res.status + ")"));
    return data;
  }

  async function loadSetup(){
    try{
      var d = await api("/v1/settings");
      document.getElementById("gmailEmail").value = d.gmail_email || "";
      document.getElementById("gmailPass").value = d.gmail_app_password_masked || "";
      document.getElementById("upiId").value = d.fampay_upi || "";
      document.getElementById("merchantName").value = d.merchant_name || "";
      document.getElementById("apiBrand").value = d.api_brand || "";
      document.getElementById("accentColor").value = d.accent_color || "#ff5a1f";
      document.getElementById("qrSize").value = d.qr_size || 300;
      document.getElementById("tolerance").value = d.amount_tolerance || 0;
      document.getElementById("uniquePaise").value = d.unique_paise ? "1" : "0";
      document.getElementById("webhookUrl").value = d.webhook_url || "";
      document.getElementById("webhookSecret").value = d.webhook_secret_masked || "";
      document.getElementById("adminUser").value = d.admin_user || "admin";
    }catch(e){ toast("Load failed: " + e.message, true); }
    loadKeys();
  }
  async function withBusy(btnId, label, fn){
    var btn = document.getElementById(btnId);
    if(inFlight[btnId]) return;
    inFlight[btnId] = true;
    var old = btn ? btn.textContent : "";
    if(btn){ btn.disabled = true; btn.textContent = label; }
    try{ await fn(); }
    catch(e){ toast(e.message, true); }
    finally{ inFlight[btnId] = false; if(btn){ btn.disabled = false; btn.textContent = old; } }
  }
  window.saveGmail = function(){
    return withBusy("saveGmailBtn", "Saving…", async function(){
      var email = document.getElementById("gmailEmail").value.trim();
      var pass = document.getElementById("gmailPass").value.replace(/\s+/g, "");
      if(!email || !pass) throw new Error("Email and app password required");
      await api("/v1/settings", {method:"POST", body: JSON.stringify({gmail_email:email, gmail_app_password:pass})});
      toast("Gmail saved");
    });
  };
  window.testImap = function(){
    return withBusy("testImapBtn", "Testing…", async function(){
      var box = document.getElementById("imapMsg");
      box.textContent = "Testing…";
      var d = await api("/health?deep=1");
      var ok = d.checks && d.checks.imap_connected;
      box.textContent = ok ? "✅ IMAP connected" : "❌ IMAP failed";
      box.style.color = ok ? "green" : "red";
    });
  };
  window.saveBranding = function(){
    return withBusy("saveBrandingBtn", "Saving…", async function(){
      await api("/v1/settings", {method:"POST", body: JSON.stringify({
        fampay_upi: document.getElementById("upiId").value.trim(),
        merchant_name: document.getElementById("merchantName").value.trim(),
        api_brand: document.getElementById("apiBrand").value.trim(),
        accent_color: document.getElementById("accentColor").value.trim(),
        qr_size: parseInt(document.getElementById("qrSize").value || "300", 10),
        amount_tolerance: parseFloat(document.getElementById("tolerance").value || "0"),
        unique_paise: document.getElementById("uniquePaise").value === "1"
      })});
      toast("Branding saved");
    });
  };
  window.saveWebhook = function(){
    return withBusy("saveWebhookBtn", "Saving…", async function(){
      await api("/v1/settings", {method:"POST", body: JSON.stringify({
        webhook_url: document.getElementById("webhookUrl").value.trim(),
        webhook_secret: document.getElementById("webhookSecret").value.trim()
      })});
      toast("Webhook saved");
    });
  };
  window.testWebhook = function(){
    return withBusy("testWebhookBtn", "Sending…", async function(){
      var box = document.getElementById("webhookMsg");
      box.textContent = "Queued…";
      var d = await api("/v1/webhook-test", {method:"POST"});
      box.textContent = d.sent ? "✅ Test webhook queued" : (d.message || "Failed");
    });
  };
  window.saveAdmin = function(){
    return withBusy("saveAdminBtn", "Saving…", async function(){
      await api("/v1/settings", {method:"POST", body: JSON.stringify({
        admin_user: document.getElementById("adminUser").value.trim(),
        admin_pass: document.getElementById("adminPass").value
      })});
      toast("Admin credentials saved");
    });
  };
  async function loadKeys(){
    try{
      var d = await api("/v1/keys");
      var keys = d.keys || {};
      document.getElementById("keysBox").innerHTML = Object.keys(keys).map(function(k){
        var info = keys[k] || {};
        return '<div style="padding:9px 0;border-bottom:1px solid var(--line);display:flex;justify-content:space-between;gap:8px;flex-wrap:wrap">' +
          '<div><b>' + String(info.name || "key").replace(/</g,"&lt;") + '</b> ' +
          '<span class="badge ' + (info.revoked ? "expired" : "paid") + '">' + (info.revoked ? "REVOKED" : "ACTIVE") + '</span>' +
          '<div class="mono muted">' + k.slice(0,12) + '…' + k.slice(-6) + '</div></div>' +
          '<div class="actions" style="margin-top:0">' +
          '<button class="btn-ghost btn-sm" type="button" onclick="copyKey(\'' + k + '\')">Copy</button>' +
          (info.revoked ? '' : '<button class="btn-ghost btn-sm" type="button" onclick="revokeKey(\'' + k + '\')">Revoke</button>') +
          '</div></div>';
      }).join("") || '<div class="muted">No keys yet.</div>';
    }catch(e){}
  }
  window.createApiKey = function(){
    return withBusy("createKeyBtn", "Generating…", async function(){
      var name = document.getElementById("newKeyName").value.trim() || "key";
      await api("/v1/keys", {method:"POST", body: JSON.stringify({name:name})});
      toast("API key created");
      document.getElementById("newKeyName").value = "";
      loadKeys();
    });
  };
  window.copyKey = function(k){ navigator.clipboard.writeText(k).then(function(){ toast("API key copied"); }); };
  window.revokeKey = async function(k){
    try{ await api("/v1/keys/revoke", {method:"POST", body: JSON.stringify({key:k})}); toast("Key revoked"); loadKeys(); }
    catch(e){ toast("Failed: " + e.message, true); }
  };
  window.checkHealth = function(){
    return withBusy("healthBtn", "Checking…", async function(){
      var d = await api("/health?deep=1");
      var box = document.getElementById("healthBox");
      var checks = d.checks || {};
      box.innerHTML = Object.keys(checks).map(function(k){
        return '<span class="pill-s" style="border-color:' + (checks[k] ? "green" : "red") + ';color:' + (checks[k] ? "green" : "red") + '">' +
          (checks[k] ? "✅" : "❌") + ' ' + k + '</span>';
      }).join("") || '<div class="muted">No checks returned.</div>';
    });
  };
  loadSetup();
})();
</script>
</body>
</html>"""


# ============================================================================
# 12. API DOCS
# ============================================================================
DOCS_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no, viewport-fit=cover">
<meta name="theme-color" content="#ff5a1f">
<title>FamPay UPI API — Documentation</title>
<style>
""" + SITE_CSS + r"""
  .docs-wrap{max-width:1040px;margin:0 auto;padding:18px 14px 80px;width:100%}
  .doc-hero{background:linear-gradient(135deg,var(--orange) 0%,#ff7a2f 60%,#ff9f43 100%);color:#fff;border:2px solid #111;border-radius:20px;padding:22px;margin-bottom:18px;box-shadow:var(--shadow)}
  .doc-hero h1{font-size:clamp(24px,5vw,32px);font-weight:900;letter-spacing:-.7px}
  .doc-hero p{font-size:13px;opacity:.95;margin-top:6px}
  .doc-hero .meta{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
  .doc-hero .chip{background:rgba(255,255,255,.2);border:1px solid rgba(255,255,255,.35);color:#fff;padding:5px 10px;border-radius:999px;font-size:11px;font-weight:800}
  .doc-layout{display:grid;grid-template-columns:220px minmax(0,1fr);gap:18px;align-items:start}
  @media(max-width:860px){.doc-layout{grid-template-columns:1fr}}
  .doc-nav{background:var(--card);border:2px solid #111;border-radius:14px;padding:12px;box-shadow:4px 4px 0 #111;position:sticky;top:64px}
  @media(max-width:860px){.doc-nav{position:static}}
  .doc-nav a{display:block;padding:8px 10px;border-radius:8px;font-size:12px;font-weight:800;color:var(--ink);text-decoration:none}
  .doc-nav a:hover{background:var(--bg)}
  .doc-nav .grp{font-size:10px;font-weight:900;text-transform:uppercase;color:var(--muted);margin:10px 10px 4px;letter-spacing:.6px}
  .doc-section{background:var(--card);border:2px solid #111;border-radius:16px;padding:18px;box-shadow:var(--shadow);margin-bottom:16px}
  .doc-section h2{font-size:18px;font-weight:900;margin-bottom:6px}
  .doc-section h3{font-size:14px;font-weight:900;margin:14px 0 6px}
  .doc-section p{font-size:13px;color:var(--muted);margin-bottom:8px}
  .ep{display:flex;align-items:center;gap:10px;margin:12px 0 6px;flex-wrap:wrap}
  .m{font-size:11px;font-weight:900;padding:4px 9px;border-radius:7px;letter-spacing:.4px}
  .get{background:#dcfce7;color:#166534;border:1px solid #86efac}
  .post{background:#dbeafe;color:#1d4ed8;border:1px solid #93c5fd}
  .path{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:13px;font-weight:800;word-break:break-all}
  pre{background:#111;color:#f9fafb;border-radius:12px;padding:13px 14px;overflow-x:auto;font-size:12px;margin:8px 0;line-height:1.5;white-space:pre-wrap;word-break:break-word}
  code{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px;background:var(--bg);border:1px solid var(--line);padding:1px 6px;border-radius:5px}
  table{width:100%;border-collapse:collapse;font-size:12px;margin:8px 0;background:var(--card);border:2px solid #111;border-radius:12px;overflow:hidden}
  th{text-align:left;background:#111;color:#fff;padding:8px 10px;font-size:10px;text-transform:uppercase;letter-spacing:.4px}
  td{padding:8px 10px;border-top:1px solid var(--line);color:var(--muted)}
  .try-box{background:var(--bg);border:2px dashed #94a3b8;border-radius:12px;padding:12px;margin-top:10px}
  .try-box .row{display:flex;gap:8px;flex-wrap:wrap;align-items:flex-end;margin-top:8px}
  .try-box input{min-height:40px;padding:9px 10px;font-size:13px}
  .try-box button{min-height:40px}
  .try-out{background:#111;color:#86efac;border-radius:10px;padding:10px;font-size:11px;font-family:ui-monospace,Menlo,Consolas,monospace;margin-top:8px;max-height:180px;overflow:auto;white-space:pre-wrap;word-break:break-word}
</style>
</head>
<body>
<div class="topbar">
  <div class="top-left"><div class="brand"><span class="logo">₹</span> <span class="brand-name">FamPay API Docs</span></div></div>
  <div class="top-right">
    <a href="/">Admin</a>
    <a href="/setup">Setup</a>
    <button class="icon-btn" type="button" onclick="toggleDark()">◐</button>
  </div>
</div>

<div class="docs-wrap">
  <div class="doc-hero">
    <h1>FamPay UPI Payment API</h1>
    <p>Automatic Gmail IMAP verification + hosted UPI checkout + admin APIs</p>
    <div class="meta">
      <span class="chip">v8.0</span>
      <span class="chip">JSON API</span>
      <span class="chip">HMAC Webhooks</span>
      <span class="chip">Webhook Queue</span>
      <span class="chip">Optional DB</span>
    </div>
  </div>

  <div class="doc-layout">
    <nav class="doc-nav">
      <div class="grp">Getting Started</div>
      <a href="#auth">Authentication</a>
      <a href="#create">Create Order</a>
      <a href="#check">Check / Verify</a>
      <a href="#public">Public Order</a>
      <div class="grp">Payments</div>
      <a href="#extend">Extend Order</a>
      <a href="#receipt">Receipt</a>
      <div class="grp">Admin</div>
      <a href="#login">Login / Sessions</a>
      <a href="#list">List Orders</a>
      <a href="#stats">Stats / Funnel</a>
      <a href="#keys">API Keys</a>
      <a href="#settings">Settings</a>
      <a href="#webhooks">Webhook Queue</a>
      <a href="#archive">Archive</a>
      <div class="grp">Reference</div>
      <a href="#db">Optional Database</a>
      <a href="#errors">Error Codes</a>
    </nav>

    <main>
      <section class="doc-section" id="auth">
        <h2>Authentication</h2>
        <p>Send your API key in any of these ways:</p>
        <table>
          <tr><th>Method</th><th>Example</th></tr>
          <tr><td>Header</td><td><code>X-API-Key: fp_live_...</code></td></tr>
          <tr><td>Bearer</td><td><code>Authorization: Bearer fp_live_...</code></td></tr>
          <tr><td>Query</td><td><code>?api_key=fp_live_...</code></td></tr>
          <tr><td>Session</td><td><code>X-Session-Token: ...</code></td></tr>
        </table>
      </section>

      <section class="doc-section" id="create">
        <h2>Create Order</h2>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/create</span></div>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/create?amount=100</span></div>
        <h3>Body parameters</h3>
        <table>
          <tr><th>Field</th><th>Type</th><th>Required</th><th>Description</th></tr>
          <tr><td>amount</td><td>number</td><td>yes</td><td>Amount in INR (min 1.00)</td></tr>
          <tr><td>email</td><td>string</td><td>no</td><td>Customer email</td></tr>
          <tr><td>merchant_ref</td><td>string</td><td>no</td><td>Your reference ID</td></tr>
          <tr><td>discount</td><td>number</td><td>no</td><td>Discount in ₹</td></tr>
          <tr><td>fee</td><td>number</td><td>no</td><td>Fee in ₹</td></tr>
          <tr><td>metadata</td><td>object</td><td>no</td><td>Any JSON (note, redirect)</td></tr>
        </table>
        <pre>curl -X POST "http://localhost:8080/v1/create" \
  -H "X-API-Key: fp_live_..." \
  -H "Content-Type: application/json" \
  -d '{"amount":100,"merchant_ref":"INV-001"}'</pre>
        <div class="try-box">
          <b style="font-size:12px">Try it live</b>
          <div class="row">
            <input id="tryAmount" type="number" value="100" min="1" step="0.01" placeholder="Amount">
            <button class="btn-primary" type="button" onclick="tryCreate()">Send Request</button>
          </div>
          <div class="try-out" id="tryOut">Response will appear here…</div>
        </div>
      </section>

      <section class="doc-section" id="check">
        <h2>Check / Verify Order</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/check?order_id=ord_...</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/verify</span></div>
      </section>

      <section class="doc-section" id="public">
        <h2>Public Order</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/public/order?order_id=ord_...</span></div>
      </section>

      <section class="doc-section" id="extend">
        <h2>Extend Order</h2>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/extend</span></div>
        <pre>{"order_id":"ord_...","minutes":15}</pre>
      </section>

      <section class="doc-section" id="receipt">
        <h2>Receipt</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/receipt?order_id=ord_...</span></div>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/receipt?order_id=ord_...</span></div>
      </section>

      <section class="doc-section" id="login">
        <h2>Login / Sessions</h2>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/login</span></div>
        <pre>{"username":"admin","password":"fampay123"}</pre>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/sessions</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/logout-all</span></div>
      </section>

      <section class="doc-section" id="list">
        <h2>List Orders</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/list</span></div>
      </section>

      <section class="doc-section" id="stats">
        <h2>Stats / Funnel</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/stats</span></div>
        <p>Returns today/week/month totals, success rate, funnel (created/paid/expired/pending), average time to pay, and top merchant references.</p>
      </section>

      <section class="doc-section" id="keys">
        <h2>API Keys</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/keys</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/keys</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/keys/revoke</span></div>
      </section>

      <section class="doc-section" id="settings">
        <h2>Settings</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/settings</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/settings</span></div>
      </section>

      <section class="doc-section" id="webhooks">
        <h2>Webhook Queue</h2>
        <p>Webhooks are delivered asynchronously by a background worker with retries (3 attempts, exponential backoff). Slow endpoints never block payment verification.</p>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/webhooks</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/webhooks/retry</span></div>
        <pre>{"id":"wh_1234567890ab"}</pre>
        <h3>Payload</h3>
        <pre>{
  "event": "payment.Success",
  "status": "paid",
  "order_id": "ord_...",
  "merchant_ref": "INV-001",
  "amount": 100.0,
  "utr": "123456789012",
  "paid_at": "2026-12-27T02:18:30Z"
}</pre>
        <p>Signature header: <code>X-PayZapy-Signature</code> = HMAC-SHA256 of raw body using your webhook secret.</p>
      </section>

      <section class="doc-section" id="archive">
        <h2>Archive</h2>
        <div class="ep"><span class="m get">GET</span><span class="path">/v1/archive</span></div>
        <div class="ep"><span class="m post">POST</span><span class="path">/v1/archive</span></div>
        <p>Orders older than <code>ARCHIVE_DAYS</code> (default 30) are automatically archived by a background worker or manually via the Archive button in Admin.</p>
      </section>

      <section class="doc-section" id="db">
        <h2>Optional Database (Supabase / Neon)</h2>
        <p>By default orders/logs/sessions/keys/archive are stored in JSON files. To persist across serverless instances, set one of:</p>
        <table>
          <tr><th>Provider</th><th>Env vars</th><th>Notes</th></tr>
          <tr><td>Supabase</td><td><code>SUPABASE_URL</code> + <code>SUPABASE_SERVICE_KEY</code></td><td>Uses REST API table <code>fampay_store</code></td></tr>
          <tr><td>Neon</td><td><code>DATABASE_URL</code></td><td>Uses Neon HTTP SQL endpoint</td></tr>
        </table>
        <pre>-- Supabase SQL setup
create table if not exists fampay_store (
  id text primary key,
  data jsonb not null,
  updated_at timestamptz default now()
);</pre>
      </section>

      <section class="doc-section" id="errors">
        <h2>Error Codes</h2>
        <table>
          <tr><th>HTTP</th><th>Meaning</th></tr>
          <tr><td>400</td><td>Invalid amount or missing parameter</td></tr>
          <tr><td>401</td><td>Invalid API key or expired session</td></tr>
          <tr><td>404</td><td>Order or key not found</td></tr>
          <tr><td>429</td><td>Rate limited / IP blocked</td></tr>
          <tr><td>500</td><td>Internal server error</td></tr>
        </table>
      </section>
    </main>
  </div>
</div>

<div class="toast" id="toast"></div>
<script>
(function(){
  "use strict";
  window.toggleDark = function(){
    document.body.classList.toggle("dark");
    localStorage.setItem("fp_theme", document.body.classList.contains("dark") ? "dark" : "light");
  };
  if(localStorage.getItem("fp_theme") === "dark") document.body.classList.add("dark");

  window.tryCreate = async function(){
    var out = document.getElementById("tryOut");
    var amt = parseFloat(document.getElementById("tryAmount").value);
    if(!amt || amt < 1){ out.textContent = "Enter valid amount"; return; }
    out.textContent = "Sending…";
    try{
      var key = prompt("Enter API Key for live test (leave blank to use session):", "") || "";
      var headers = {"Content-Type":"application/json"};
      if(key) headers["X-API-Key"] = key;
      var token = localStorage.getItem("fp_token") || "";
      if(token) headers["X-Session-Token"] = token;
      var res = await fetch("/v1/create", {
        method:"POST", headers: headers, body: JSON.stringify({amount: amt})
      });
      var text = await res.text();
      try{ text = JSON.stringify(JSON.parse(text), null, 2); }catch(e){}
      out.textContent = "HTTP " + res.status + "\n" + text;
    }catch(e){
      out.textContent = "Error: " + e.message;
    }
  };
})();
</script>
</body>
</html>"""


# ============================================================================
# 13. RECEIPT + STATS + ORDER BUILDER
# ============================================================================
def render_receipt_html(order):
    status = order.get("status", "pending")
    utr = order.get("utr") or "—"
    return f"""<!DOCTYPE html>
<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Receipt</title>
<style>body{{font-family:sans-serif;background:#f6f6f4;padding:20px;display:flex;justify-content:center}}
.card{{background:#fff;border:2px solid #111;border-radius:18px;padding:26px;max-width:440px;width:100%;box-shadow:6px 6px 0 #111}}
.amt{{font-size:34px;font-weight:900}}.kv{{display:flex;justify-content:space-between;gap:10px;padding:6px 0;border-bottom:1px dashed #ddd;font-size:13px}}
button{{margin-top:16px;width:100%;padding:12px;border:none;border-radius:10px;background:#ff5a1f;color:#fff;font-weight:900;cursor:pointer}}</style></head>
<body><div class="card">
<h1>Payment Receipt</h1>
<div>{CONFIG['merchant_name']} • {CONFIG['fampay_upi']}</div>
<div class="amt">₹{float(order['amount']):.2f}</div>
<div class="kv"><span>Order</span><b>{order['id']}</b></div>
<div class="kv"><span>Status</span><b>{status.upper()}</b></div>
<div class="kv"><span>UTR</span><b>{utr}</b></div>
<div class="kv"><span>Paid at</span><b>{order.get('paid_at') or '—'}</b></div>
<button onclick="window.print()">Print / Save PDF</button>
</div></body></html>"""


def compute_stats():
    orders = list(load_orders().values())
    paid = [o for o in orders if o.get("status") == "paid"]
    expired = [o for o in orders if o.get("status") == "expired"]
    pending = [o for o in orders if o.get("status") == "pending"]
    total_sum = sum(float(o.get("amount") or 0) for o in paid)
    total_count = len(orders)
    created = total_count
    paid_rate = (len(paid) / created * 100.0) if created else 0.0
    expired_rate = (len(expired) / created * 100.0) if created else 0.0

    durations = []
    def parse_ts(iso):
        if not iso:
            return 0
        try:
            return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
        except Exception:
            return 0
    for o in paid:
        c = parse_ts(o.get("created_at"))
        p = parse_ts(o.get("paid_at"))
        if c and p and p >= c:
            durations.append(p - c)
    avg_seconds = (sum(durations) / len(durations)) if durations else None

    ref_counts = {}
    for o in orders:
        ref = o.get("merchant_ref")
        if ref:
            ref_counts[ref] = ref_counts.get(ref, 0) + 1
    top_refs = [{"ref": r, "count": c} for r, c in sorted(ref_counts.items(), key=lambda x: -x[1])[:8]]

    return {
        "today": total_sum, "week": total_sum, "month": total_sum,
        "success_rate": paid_rate,
        "paid_count": len(paid), "total_count": total_count,
        "avg_payment_seconds": avg_seconds,
        "top_amounts": [],
        "top_refs": top_refs,
        "funnel": {
            "created": created,
            "paid": len(paid),
            "expired": len(expired),
            "pending": len(pending),
            "paid_rate": paid_rate,
            "expired_rate": expired_rate,
            "avg_seconds": avg_seconds,
        },
        "daily": [],
    }


def reconstruct_serverless_order(order_id):
    m = re.match(r"^ord_(\d{10})_(\d+)_(\d+)$", str(order_id or "").strip())
    if not m:
        return None
    created_ts = int(m.group(1))
    paise = int(m.group(2))
    reference = m.group(3)
    amount = round(paise / 100.0, 2)
    exp_ts = created_ts + (CONFIG["expiry_minutes"] * 60)
    return {
        "id": order_id, "amount": amount, "payable_amount": amount,
        "provider": "fampay", "upi_id": CONFIG["fampay_upi"],
        "reference": reference, "utr": None, "status": "pending",
        "created_ts": created_ts, "expires_ts": exp_ts,
        "created_at": datetime.fromtimestamp(created_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "expires_at": datetime.fromtimestamp(exp_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "paid_at": None,
        "events": [{"t": datetime.fromtimestamp(created_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "e": "created"}],
    }


def build_new_order(base_amount, email_val="", metadata=None, merchant_ref="", discount=0.0, fee=0.0):
    upi_id = CONFIG["fampay_upi"]
    payable = max(1.0, round(base_amount - float(discount or 0) + float(fee or 0), 2))
    amount = payable
    unique_paise = False
    if CONFIG["unique_paise"]:
        existing = load_orders()
        taken = {amount_in_paise(o.get("payable_amount") or o.get("amount"))
                 for o in existing.values() if o.get("status") == "pending"}
        base_paise = int(round(payable * 100))
        for _ in range(99):
            cand = base_paise + random.randint(1, 99)
            if cand not in taken:
                amount = round(cand / 100.0, 2)
                unique_paise = True
                break
    now_ts = int(time.time())
    exp_ts = now_ts + (CONFIG["expiry_minutes"] * 60)
    paise_val = int(round(amount * 100))
    reference = str(random.randint(100000000000, 999999999999))
    order_id = f"ord_{now_ts}_{paise_val}_{reference}"
    upi_link = build_upi_link(upi_id, amount, CONFIG["merchant_name"], order_id, reference)
    local_qr = ensure_local_qr(order_id, upi_link)
    base_url = CONFIG["public_base_url"].rstrip("/") if CONFIG["public_base_url"] else ""
    pay_page_url = f"{base_url}/pay?order_id={quote(order_id)}"
    meta = dict(metadata or {})
    return {
        "id": order_id, "amount": amount, "base_amount": base_amount,
        "discount": float(discount or 0), "fee": float(fee or 0),
        "payable_amount": amount, "unique_paise": unique_paise,
        "provider": "fampay", "upi_id": upi_id, "upi_link": upi_link,
        "qr_url": local_qr, "pay_page_url": pay_page_url,
        "reference": reference, "merchant_ref": merchant_ref or None,
        "utr": None, "status": "pending", "email": email_val or None,
        "metadata": meta, "created_ts": now_ts, "expires_ts": exp_ts,
        "created_at": datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "expires_at": datetime.fromtimestamp(exp_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "paid_at": None,
        "events": [{"t": datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "e": "created"}],
    }


# ============================================================================
# 14. UNIFIED REQUEST HANDLER
# ============================================================================
def handle_request(method, path, query, headers, body_bytes, client_ip_addr):
    try:
        maybe_auto_verify()
    except Exception:
        pass
    body = {}
    if body_bytes:
        try:
            body = json.loads(body_bytes.decode("utf-8"))
        except Exception:
            body = {}

    if path in ("/", "/index.html", "/admin", "/ui"):
        return 200, "text/html; charset=utf-8", ADMIN_HTML.encode("utf-8"), {}
    if path in ("/pay", "/pay.html", "/checkout"):
        return 200, "text/html; charset=utf-8", PAY_HTML.encode("utf-8"), {}
    if path in ("/setup", "/setup.html", "/config"):
        return 200, "text/html; charset=utf-8", SETUP_HTML.encode("utf-8"), {}
    if path in ("/docs", "/docs.html", "/api-docs"):
        return 200, "text/html; charset=utf-8", DOCS_HTML.encode("utf-8"), {}

    if path.startswith("/qr/") and path.endswith(".png"):
        oid = path[len("/qr/"):-4]
        fp = qr_local_path(oid)
        if os.path.isfile(fp):
            try:
                with open(fp, "rb") as f:
                    return 200, "image/png", f.read(), {"Cache-Control": "public, max-age=86400"}
            except Exception:
                pass
        return 404, "application/json", json.dumps({"status":"error","message":"QR not found"}).encode(), {}

    if path in ("/receipt", "/receipt.html"):
        oid = (query.get("order_id") or "").strip()
        orders = load_orders()
        order = orders.get(oid) or reconstruct_serverless_order(oid)
        if not order:
            return 404, "text/html; charset=utf-8", b"<h1>Order not found</h1>", {}
        return 200, "text/html; charset=utf-8", render_receipt_html(order).encode("utf-8"), {}

    if path in ("/v1/cron", "/api/cron"):
        _auto_verify_cycle(force=True)
        return 200, "application/json", json.dumps({
            "status": "success", "cycles": _AUTO_STATS["cycles"],
            "last_checked": _AUTO_STATS["last_checked"],
            "last_paid": _AUTO_STATS["last_paid"], "ts": now_iso(),
        }).encode(), {}

    if path == "/v1/login":
        u = (body.get("username") or query.get("username") or "").strip()
        p = (body.get("password") or query.get("password") or "")
        if u == CONFIG["admin_user"] and p == CONFIG["admin_pass"]:
            tok = make_session()
            append_log("login", f"Admin login from {client_ip_addr}")
            return 200, "application/json", json.dumps({"ok": True, "session_token": tok}).encode(), {}
        return 401, "application/json", json.dumps({"ok": False, "message": "Invalid credentials"}).encode(), {}

    if path == "/v1/public/order":
        order_id = (query.get("order_id") or "").strip()
        if not order_id:
            return 400, "application/json", json.dumps({"status":"error","message":"order_id required"}).encode(), {}
        orders = load_orders()
        order = orders.get(order_id) or reconstruct_serverless_order(order_id)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        if order.get("status") == "pending" and int(time.time()) > int(order.get("expires_ts", 0)):
            order["status"] = "expired"
            orders[order_id] = order
            save_orders(orders)
        amt = float(order["amount"])
        upi_id = order.get("upi_id") or CONFIG["fampay_upi"]
        upi_link = order.get("upi_link") or build_upi_link(upi_id, amt, CONFIG["merchant_name"], order["id"], order.get("reference"))
        return 200, "application/json", json.dumps({
            "status": order["status"], "order_id": order["id"],
            "amount": amt, "payable_amount": float(order["payable_amount"]),
            "merchant_name": CONFIG["merchant_name"], "api_brand": CONFIG["api_brand"],
            "upi_id": upi_id, "upi_link": upi_link, "qr_url": qr_url_for(order),
            "expires_ts": order.get("expires_ts"), "expires_at": order.get("expires_at"),
            "created_ts": order.get("created_ts"), "created_at": order.get("created_at"),
            "paid_at": order.get("paid_at"), "utr": order.get("utr"),
            "merchant_ref": order.get("merchant_ref"), "metadata": order.get("metadata") or {},
        }).encode(), {}

    if path == "/v1/extend":
        oid = (body.get("order_id") or query.get("order_id") or "").strip()
        try:
            mins = int(body.get("minutes") or query.get("minutes") or 15)
        except Exception:
            mins = 15
        orders = load_orders()
        order = orders.get(oid)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        if order.get("status") != "pending":
            return 400, "application/json", json.dumps({"status":"error","message":"Order is not pending"}).encode(), {}
        order["expires_ts"] = int(order.get("expires_ts", int(time.time()))) + mins * 60
        order["expires_at"] = datetime.fromtimestamp(order["expires_ts"], tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        orders[oid] = order
        save_orders(orders)
        return 200, "application/json", json.dumps({"status":"success","order_id":oid,"expires_ts":order["expires_ts"]}).encode(), {}

    if path == "/v1/receipt":
        oid = (query.get("order_id") or body.get("order_id") or "").strip()
        orders = load_orders()
        order = orders.get(oid) or reconstruct_serverless_order(oid)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        return 200, "application/json", json.dumps({
            "status": "success", "order_id": order["id"], "amount": float(order["amount"]),
            "utr": order.get("utr"), "paid_at": order.get("paid_at"),
            "created_at": order.get("created_at"), "merchant_name": CONFIG["merchant_name"],
            "upi_id": order.get("upi_id") or CONFIG["fampay_upi"],
            "merchant_ref": order.get("merchant_ref"),
        }).encode(), {}

    if path == "/v1/list":
        orders = load_orders()
        items = list(orders.values())
        return 200, "application/json", json.dumps({
            "status": "success", "count": len(items), "orders": items,
            "auto": {"running": True, "seconds": CONFIG["auto_verify_seconds"],
                     "last_run_ts": _AUTO_STATS["last_run_ts"], "last_checked": _AUTO_STATS["last_checked"],
                     "last_paid": _AUTO_STATS["last_paid"], "cycles": _AUTO_STATS["cycles"]}
        }).encode(), {}

    if path == "/v1/logs":
        return 200, "application/json", json.dumps({"status": "success", "logs": load_logs()}).encode(), {}

    if path == "/v1/keys":
        if method == "POST":
            name = (body.get("name") or "key").strip()
            new_key = generate_api_key(name)
            keys = load_keys()
            keys[new_key] = {"name": name, "created_at": now_iso(), "revoked": False, "calls": 0}
            save_keys(keys)
            return 200, "application/json", json.dumps({"status": "success", "key": new_key, "keys": keys}).encode(), {}
        return 200, "application/json", json.dumps({"status": "success", "keys": load_keys()}).encode(), {}

    if path == "/v1/keys/revoke":
        key = (body.get("key") or query.get("key") or "").strip()
        keys = load_keys()
        if key in keys:
            keys[key]["revoked"] = True
            save_keys(keys)
            return 200, "application/json", json.dumps({"status": "success", "keys": keys}).encode(), {}
        return 404, "application/json", json.dumps({"status": "error", "message": "Key not found"}).encode(), {}

    if path == "/v1/sessions":
        now = time.time()
        sessions = [{"token_prefix": tok[:8],
                     "expires_at": datetime.fromtimestamp(exp, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
                    for tok, exp in _SESSIONS.items() if exp > now]
        return 200, "application/json", json.dumps({"status":"success","sessions":sessions}).encode(), {}

    if path == "/v1/logout-all":
        _SESSIONS.clear(); save_sessions()
        return 200, "application/json", json.dumps({"status":"success"}).encode(), {}

    if path == "/v1/stats":
        return 200, "application/json", json.dumps(compute_stats()).encode(), {}

    if path == "/v1/verify-all":
        orders = load_orders()
        pending = [o for o in orders.values() if o.get("status") == "pending"]
        paid_now = 0
        if pending:
            scan = fetch_fampay_emails()
            for order in pending:
                target_paise = amount_in_paise(order.get("payable_amount") or order.get("amount"))
                pending_same = [o for o in orders.values() if o.get("status") == "pending"
                                and amount_in_paise(o.get("payable_amount") or o.get("amount")) == target_paise]
                for mail in scan.get("emails", []):
                    if matches_explicit_reference(mail, order) or (
                        len(pending_same) == 1 and pending_same[0].get("id") == order.get("id")
                        and is_eligible_mail(mail, order)):
                        mark_order_paid(order, orders, mail)
                        paid_now += 1
                        break
        save_orders(orders)
        return 200, "application/json", json.dumps({"status":"success","checked":len(pending),"paid":paid_now}).encode(), {}

    if path == "/v1/webhook-test":
        if not CONFIG["webhook_url"]:
            return 200, "application/json", json.dumps({"sent": False, "message": "WEBHOOK_URL not configured"}).encode(), {}
        sent = enqueue_webhook({"event": "webhook.test", "status": "test",
                                "order_id": "ord_test_0_0", "amount": 1.0, "utr": "000000000000", "paid_at": now_iso()})
        return 200, "application/json", json.dumps({"sent": sent, "message": "Queued" if sent else "Failed"}).encode(), {}

    if path == "/v1/webhook-replay":
        oid = (body.get("order_id") or query.get("order_id") or "").strip()
        orders = load_orders()
        order = orders.get(oid)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        sent = enqueue_webhook({
            "event": "payment.Success" if order.get("status") == "paid" else "payment.Pending",
            "status": order.get("status"), "order_id": order["id"],
            "merchant_ref": order.get("merchant_ref"), "amount": order["amount"],
            "utr": order.get("utr"), "paid_at": order.get("paid_at"),
            "metadata": order.get("metadata") or {},
        })
        return 200, "application/json", json.dumps({"sent": sent}).encode(), {}

    if path == "/v1/verify-webhook":
        raw_body = body.get("raw_body") or ""
        sig = (body.get("signature") or "").strip()
        expected = hmac.new(CONFIG["webhook_secret"].encode("utf-8"),
                            raw_body.encode("utf-8"), hashlib.sha256).hexdigest()
        valid = hmac.compare_digest(expected, sig)
        return 200, "application/json", json.dumps({"valid": valid, "expected": expected}).encode(), {}

    if path == "/v1/webhooks":
        items = load_webhooks()
        return 200, "application/json", json.dumps({"status": "success", "count": len(items), "webhooks": items}).encode(), {}

    if path == "/v1/webhooks/retry":
        wid = (body.get("id") or query.get("id") or "").strip()
        if not wid:
            return 400, "application/json", json.dumps({"status":"error","message":"id required"}).encode(), {}
        with _WH_LOCK:
            items = load_webhooks()
            entry = next((x for x in items if x.get("id") == wid), None)
            if not entry:
                return 404, "application/json", json.dumps({"status":"error","message":"Webhook not found"}).encode(), {}
            entry["status"] = "pending"
            save_webhooks(items)
        _WH_QUEUE.put(wid)
        append_log("webhook_retry", f"Retry queued: {wid}")
        return 200, "application/json", json.dumps({"status": "success", "id": wid}).encode(), {}

    if path == "/v1/archive":
        if method == "POST":
            moved = archive_old_orders(force=True)
            return 200, "application/json", json.dumps({"status": "success", "moved": moved}).encode(), {}
        archive = load_archive()
        return 200, "application/json", json.dumps({
            "status": "success", "count": len(archive),
            "archive_days": CONFIG.get("archive_days", 30),
        }).encode(), {}

    if path == "/v1/settings":
        if method == "POST":
            for k in ("gmail_email", "merchant_name", "api_brand", "fampay_upi",
                      "accent_color", "webhook_url", "webhook_secret", "admin_user",
                      "admin_pass", "public_base_url"):
                v = body.get(k)
                if isinstance(v, str) and v.strip():
                    CONFIG[k] = v.strip()
            pass_val = re.sub(r"\s+", "", body.get("gmail_app_password") or "")
            if pass_val:
                CONFIG["gmail_app_password"] = pass_val
            if "qr_size" in body:
                try: CONFIG["qr_size"] = int(body["qr_size"])
                except Exception: pass
            if "amount_tolerance" in body:
                try: CONFIG["amount_tolerance"] = float(body["amount_tolerance"])
                except Exception: pass
            if "unique_paise" in body:
                CONFIG["unique_paise"] = bool(body["unique_paise"])
            save_persisted_config()
            return 200, "application/json", json.dumps({
                "status":"success",
                "gmail_email": CONFIG["gmail_email"],
                "gmail_app_password_masked": "*" * len(CONFIG["gmail_app_password"]),
                "merchant_name": CONFIG["merchant_name"], "api_brand": CONFIG["api_brand"],
                "fampay_upi": CONFIG["fampay_upi"], "accent_color": CONFIG["accent_color"],
                "qr_size": CONFIG["qr_size"], "amount_tolerance": CONFIG["amount_tolerance"],
                "unique_paise": CONFIG["unique_paise"],
                "webhook_url": CONFIG["webhook_url"],
                "webhook_secret_masked": "*" * len(CONFIG["webhook_secret"]),
                "admin_user": CONFIG["admin_user"],
            }).encode(), {}
        return 200, "application/json", json.dumps({
            "gmail_email": CONFIG["gmail_email"],
            "gmail_app_password_masked": "*" * len(CONFIG["gmail_app_password"]),
            "merchant_name": CONFIG["merchant_name"], "api_brand": CONFIG["api_brand"],
            "fampay_upi": CONFIG["fampay_upi"], "accent_color": CONFIG["accent_color"],
            "qr_size": CONFIG["qr_size"], "amount_tolerance": CONFIG["amount_tolerance"],
            "unique_paise": CONFIG["unique_paise"],
            "webhook_url": CONFIG["webhook_url"],
            "webhook_secret_masked": "*" * len(CONFIG["webhook_secret"]),
            "admin_user": CONFIG["admin_user"],
        }).encode(), {}

    if path == "/v1/order-note":
        oid = (body.get("order_id") or "").strip()
        orders = load_orders()
        order = orders.get(oid)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        if "note" in body:
            meta = order.get("metadata") or {}
            meta["note"] = str(body.get("note") or "")
            order["metadata"] = meta
        if body.get("regenerate_qr"):
            order["qr_url"] = ensure_local_qr(order["id"], order.get("upi_link") or build_upi_link(
                order.get("upi_id") or CONFIG["fampay_upi"], float(order["amount"]),
                CONFIG["merchant_name"], order["id"], order.get("reference")))
        orders[oid] = order
        save_orders(orders)
        return 200, "application/json", json.dumps({"status":"success","order_id":oid,"qr_url":order.get("qr_url")}).encode(), {}

    if path == "/v1/blocked":
        return 200, "application/json", json.dumps({"blocked_ips": CONFIG["blocked_ips"]}).encode(), {}

    if path == "/v1/block-ip":
        ip = (body.get("ip") or query.get("ip") or "").strip()
        block = bool(body.get("block", True))
        if not ip:
            return 400, "application/json", json.dumps({"status":"error","message":"ip required"}).encode(), {}
        if block and ip not in CONFIG["blocked_ips"]:
            CONFIG["blocked_ips"].append(ip)
        if not block and ip in CONFIG["blocked_ips"]:
            CONFIG["blocked_ips"].remove(ip)
        save_persisted_config()
        return 200, "application/json", json.dumps({"status":"success","blocked_ips":CONFIG["blocked_ips"]}).encode(), {}

    if path == "/v1/mark-paid":
        oid = (body.get("order_id") or query.get("order_id") or "").strip()
        orders = load_orders()
        order = orders.get(oid)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        mark_order_paid(order, orders, {"utr": body.get("utr") or "MANUAL" + str(int(time.time()))[-8:]})
        return 200, "application/json", json.dumps({"status": "success", "order_id": oid, "utr": order["utr"]}).encode(), {}

    if path == "/v1/export":
        fmt = (query.get("format") or "csv").lower()
        orders = list(load_orders().values())
        if fmt == "json":
            return 200, "application/json", json.dumps(orders, indent=2, ensure_ascii=False).encode(), {"Content-Disposition": 'attachment; filename="orders.json"'}
        out = io.StringIO()
        w = csv.writer(out)
        w.writerow(["order_id","amount","status","utr","email","note","merchant_ref","created_at","paid_at","expires_at"])
        for o in orders:
            note = (o.get("metadata") or {}).get("note", "")
            w.writerow([o.get("id"), o.get("amount"), o.get("status"), o.get("utr") or "",
                        o.get("email") or "", note, o.get("merchant_ref") or "",
                        o.get("created_at") or "", o.get("paid_at") or "", o.get("expires_at") or ""])
        return 200, "text/csv", out.getvalue().encode("utf-8"), {"Content-Disposition": 'attachment; filename="orders.csv"'}

    if path == "/health":
        deep = query.get("deep") in ("1", "true", "yes")
        checks = {
            "storage_writable": os.access(_STORAGE_DIR, os.W_OK),
            "qr_dir_writable": True,
            "gmail_configured": bool(CONFIG["gmail_email"] and CONFIG["gmail_app_password"]),
            "webhook_configured": bool(CONFIG["webhook_url"]),
            "api_key_configured": bool(CONFIG["api_key"]),
            "db_configured": _db_enabled(),
        }
        try:
            os.makedirs(CONFIG["qr_dir"], exist_ok=True)
            checks["qr_dir_writable"] = os.access(CONFIG["qr_dir"], os.W_OK)
        except Exception:
            checks["qr_dir_writable"] = False
        if deep:
            try:
                scan = fetch_fampay_emails()
                checks["imap_connected"] = bool(scan.get("debug", {}).get("connected"))
            except Exception:
                checks["imap_connected"] = False
        return 200, "application/json", json.dumps({
            "status":"ok","provider":"fampay","mode":"vercel" if os.environ.get("VERCEL") else "local",
            "auto_verify":{"running":True,"seconds":CONFIG["auto_verify_seconds"],"cycles":_AUTO_STATS["cycles"]},
            "fampay_upi":CONFIG["fampay_upi"],"gmail":CONFIG["gmail_email"],
            "api_by":CONFIG["api_brand"],"checks":checks,"timestamp":now_iso(),
        }).encode(), {}

    if "/check" in path or "/verify" in path:
        order_id = (query.get("order_id") or body.get("order_id") or "").strip()
        if not order_id:
            return 400, "application/json", json.dumps({"status":"error","message":"order_id required"}).encode(), {}
        orders = load_orders()
        order = orders.get(order_id) or reconstruct_serverless_order(order_id)
        if not order:
            return 404, "application/json", json.dumps({"status":"error","message":"Order not found"}).encode(), {}
        if order.get("status") == "pending":
            verify_order_against_mailbox(order, orders)
        return 200, "application/json", json.dumps({
            "status": order["status"], "order_id": order["id"],
            "amount": float(order["amount"]), "utr": order.get("utr"),
            "paid_at": order.get("paid_at"),
        }).encode(), {}

    try:
        base_amount = round(float(body.get("amount") or query.get("amount") or 0), 2)
    except Exception:
        base_amount = 0.0
    if base_amount < 1.0:
        return 400, "application/json", json.dumps({"status":"error","message":"Invalid amount. Min ₹1.00"}).encode(), {}

    metadata = body.get("metadata") if isinstance(body.get("metadata"), dict) else {}
    email_val = (body.get("email") or "").strip()
    if isinstance(body.get("note"), str) and body["note"].strip():
        metadata["note"] = body["note"].strip()
    if isinstance(body.get("redirect"), str) and body["redirect"].strip():
        metadata["redirect"] = body["redirect"].strip()
    merchant_ref = (body.get("merchant_ref") or query.get("merchant_ref") or "").strip()
    new_order = build_new_order(base_amount, email_val=email_val, metadata=metadata, merchant_ref=merchant_ref)
    orders = load_orders()
    orders[new_order["id"]] = new_order
    save_orders(orders)
    return 201, "application/json", json.dumps({
        "status":"success","order_id":new_order["id"],"amount":new_order["amount"],
        "payable_amount":new_order["amount"],"provider":"fampay",
        "upi_id":new_order["upi_id"],"upi_link":new_order["upi_link"],
        "qr_url":new_order["qr_url"],"pay_page_url":new_order["pay_page_url"],
        "expires_at":new_order["expires_at"],"api_by":CONFIG["api_brand"],
    }).encode(), {}


# ============================================================================
# 15A. LOCAL SERVER
# ============================================================================
def _run_local():
    from http.server import HTTPServer, BaseHTTPRequestHandler

    class LocalHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _dispatch(self, method):
            parsed = urlparse(self.path)
            path = parsed.path or "/"
            query = {k.strip().lower(): v[0].strip() for k, v in parse_qs(parsed.query).items()}
            if "=" in path:
                tail = path.split("/")[-1]
                for k, v in parse_qs(tail).items():
                    ck = k.strip().lower()
                    if ck and ck not in query:
                        query[ck] = v[0].strip()
            try:
                raw_len = int(self.headers.get("Content-Length", "0") or "0")
            except Exception:
                raw_len = 0
            body_bytes = self.rfile.read(raw_len) if raw_len > 0 else b""
            headers = {k.lower(): v for k, v in self.headers.items()}
            ip = self.headers.get("X-Forwarded-For", "").split(",")[0].strip() or self.client_address[0]
            try:
                status, ctype, body, extra = handle_request(method, path, query, headers, body_bytes, ip)
            except Exception as exc:
                status, ctype, body, extra = 500, "application/json", json.dumps({"status":"error","message":"Server error: " + str(exc)}).encode(), {}
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Session-Token")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self): self._dispatch("GET")
        def do_POST(self): self._dispatch("POST")
        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Session-Token")
            self.end_headers()

    start_workers()
    server = HTTPServer(("0.0.0.0", CONFIG["port"]), LocalHandler)
    print("=" * 68)
    print("  FamPay UPI Payment Gateway — QUEUE + ARCHIVE + ANALYTICS v8.0")
    print("=" * 68)
    print(f"  Admin UI   : http://localhost:{CONFIG['port']}/")
    print(f"  Pay Page   : http://localhost:{CONFIG['port']}/pay?order_id=ord_...")
    print(f"  Setup      : http://localhost:{CONFIG['port']}/setup")
    print(f"  API Docs   : http://localhost:{CONFIG['port']}/docs")
    print(f"  UPI ID     : {CONFIG['fampay_upi']}")
    print(f"  Admin      : {CONFIG['admin_user']} / {CONFIG['admin_pass']}")
    print(f"  DB         : {'Supabase/Neon' if _db_enabled() else 'local JSON files'}")
    print("=" * 68)
    server.serve_forever()


# ============================================================================
# 15B. VERCEL WSGI APP
# ============================================================================
def app(environ, start_response):
    method = environ.get("REQUEST_METHOD", "GET").upper()
    raw_path = environ.get("PATH_INFO", "/") or "/"
    qs = environ.get("QUERY_STRING", "")
    query = {k.strip().lower(): v[0].strip() for k, v in parse_qs(qs).items()}
    if "=" in raw_path:
        tail = raw_path.split("/")[-1]
        for k, v in parse_qs(tail).items():
            ck = k.strip().lower()
            if ck and ck not in query:
                query[ck] = v[0].strip()
    try:
        length = int(environ.get("CONTENT_LENGTH") or 0)
    except Exception:
        length = 0
    try:
        body_bytes = environ.get("wsgi.input").read(length) if length > 0 and environ.get("wsgi.input") else b""
    except Exception:
        body_bytes = b""
    headers = {}
    for k, v in environ.items():
        if k.startswith("HTTP_"):
            headers[k[5:].lower().replace("_", "-")] = v
        elif k == "CONTENT_TYPE":
            headers["content-type"] = v
    ip = (environ.get("HTTP_X_FORWARDED_FOR") or "").split(",")[0].strip() or environ.get("REMOTE_ADDR", "")

    if method == "OPTIONS":
        start_response("204 No Content", [
            ("Access-Control-Allow-Origin", "*"),
            ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
            ("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Session-Token"),
            ("Content-Length", "0"),
        ])
        return [b""]

    try:
        status, ctype, body, extra = handle_request(method, raw_path, query, headers, body_bytes, ip)
    except Exception as exc:
        status, ctype, body, extra = 500, "application/json", json.dumps({"status":"error","message":"Server error: " + str(exc)}).encode(), {}

    headers_out = [
        ("Content-Type", ctype),
        ("Access-Control-Allow-Origin", "*"),
        ("Access-Control-Allow-Methods", "GET, POST, OPTIONS"),
        ("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Session-Token"),
        ("Content-Length", str(len(body))),
    ]
    for k, v in (extra or {}).items():
        headers_out.append((k, v))
    start_response(f"{status} OK", headers_out)
    return [body]


FamPayAPIHandler = app


if __name__ == "__main__":
    _run_local()
