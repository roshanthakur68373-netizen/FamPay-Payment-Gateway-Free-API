#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
============================================================================
FamPay UPI Payment Gateway API — COMPLETE ALL-APIS EDITION (Python 3.8+)
Left-Side Navigation Menu • Bulk Removed • Session Auto-Recovery
============================================================================
Zero external dependencies.
============================================================================
"""

import os
import re
import io
import csv
import json
import time
import hmac
import base64
import socket
import random
import string
import shutil
import smtplib
import hashlib
import imaplib
import email
import queue as _queue
import threading
from email.header import decode_header
from email.utils import parsedate_to_datetime
from email.mime.text import MIMEText
from datetime import datetime, timezone
from urllib.parse import urlencode, quote, urlparse, parse_qs
from urllib.request import Request, urlopen
from http.server import HTTPServer, BaseHTTPRequestHandler

# ============================================================================
# 1. CONFIG
# ============================================================================
_DEFAULT_DIR = os.path.dirname(os.path.abspath(__file__))
_STORAGE_DIR = _DEFAULT_DIR if os.access(_DEFAULT_DIR, os.W_OK) else "/tmp"
_CONFIG_FILE = os.path.join(_STORAGE_DIR, ".fampay_config.json")
_BACKUP_DIR = os.path.join(_STORAGE_DIR, ".fampay_backups")

CONFIG = {
    "fampay_upi": os.environ.get("FAMPAY_UPI_ID", "yrrkumar@fam"),
    "gmail_email": os.environ.get("GMAIL_EMAIL", "YOUR FAMPAY LINKE GMAIL"),
    "gmail_app_password": re.sub(r"\s+", "", os.environ.get("GMAIL_APP_PASSWORD", "YOUR GMAIL APP PASSWORD")),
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
    "auto_verify_seconds": max(1, min(2, int(os.environ.get("AUTO_VERIFY_SECONDS", "1")))),
    "public_base_url": os.environ.get("PUBLIC_BASE_URL", ""),
    "smtp_enabled": os.environ.get("SMTP_ENABLED", "0") == "1",
    "accent_color": os.environ.get("ACCENT_COLOR", "#ff5a1f"),
    "unique_paise": os.environ.get("UNIQUE_PAISE", "1") == "1",
    "amount_tolerance": float(os.environ.get("AMOUNT_TOLERANCE", "0.0")),
    "qr_size": int(os.environ.get("QR_SIZE", "300")),
    "qr_border": os.environ.get("QR_BORDER", "#111111"),
    "rate_limit": int(os.environ.get("RATE_LIMIT", "120")),
    "rate_window": int(os.environ.get("RATE_WINDOW", "60")),
    "session_ttl": int(os.environ.get("SESSION_TTL", "86400")),
    "backup_interval": int(os.environ.get("BACKUP_INTERVAL", "300")),
    "backup_keep": int(os.environ.get("BACKUP_KEEP", "10")),
    "blocked_ips": [],
    "profiles": [
        {"name": "main", "upi": os.environ.get("FAMPAY_UPI_ID", "yrrkumar@fam")}
    ],
}

FAMPAY_SENDER_HINTS = [
    "fampay", "famapp", "fam pay", "fam app", "yesfam", "yes bank",
    "idfc", "upi", "received", "credited", "payment", "credit alert",
    "ord_", "money received", "paid to you",
]

_SESSIONS = {}
_IP_HITS = {}
_USED_UTRS = set()
_SSE_SUBSCRIBERS = {}
_QR_LOCK = threading.Lock()
_AUTO_STOP = threading.Event()
_BACKUP_STOP = threading.Event()
_AUTO_STATS = {"last_run_ts": 0, "last_checked": 0, "last_paid": 0, "cycles": 0, "running": False}
_RR_INDEX = {"i": 0}


# ============================================================================
# 1B. PERSISTENT CONFIG
# ============================================================================
def load_persisted_config():
    if not os.path.isfile(_CONFIG_FILE):
        return
    try:
        with open(_CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            for k in ("fampay_upi", "merchant_name", "api_brand", "accent_color",
                      "qr_border", "qr_size", "amount_tolerance", "unique_paise"):
                if k in data and data[k] not in (None, ""):
                    CONFIG[k] = data[k]
            if isinstance(data.get("profiles"), list) and data["profiles"]:
                CONFIG["profiles"] = data["profiles"]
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
                "qr_border": CONFIG["qr_border"],
                "qr_size": CONFIG["qr_size"],
                "amount_tolerance": CONFIG["amount_tolerance"],
                "unique_paise": CONFIG["unique_paise"],
                "profiles": CONFIG["profiles"],
                "blocked_ips": CONFIG["blocked_ips"],
            }, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


load_persisted_config()


# ============================================================================
# 2. STORAGE, LOGS, HELPERS
# ============================================================================
def load_orders():
    if not os.path.isfile(CONFIG["storage_file"]):
        return {}
    try:
        with open(CONFIG["storage_file"], "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_orders(orders):
    try:
        with open(CONFIG["storage_file"], "w", encoding="utf-8") as f:
            json.dump(orders, f, indent=2, ensure_ascii=False)
    except Exception:
        pass


def load_logs():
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


def client_ip(handler):
    fwd = handler.headers.get("X-Forwarded-For", "")
    if fwd:
        return fwd.split(",")[0].strip()
    return handler.client_address[0] if handler.client_address else "unknown"


def make_session():
    tok = "".join(random.choice(string.ascii_letters + string.digits) for _ in range(40))
    _SESSIONS[tok] = time.time() + CONFIG["session_ttl"]
    return tok


def check_session(token):
    if not token:
        return False
    exp = _SESSIONS.get(token)
    if not exp:
        return False
    if exp < time.time():
        _SESSIONS.pop(token, None)
        return False
    return True


def extract_token(handler, query, body):
    hdr = handler.headers.get("X-Session-Token", "")
    if hdr:
        return hdr.strip()
    if query.get("session_token"):
        return query["session_token"]
    if body.get("session_token"):
        return body["session_token"]
    auth = handler.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return ""


def same_origin_ok(handler):
    origin = handler.headers.get("Origin", "")
    referer = handler.headers.get("Referer", "")
    host = handler.headers.get("Host", "")
    if not host:
        return False
    if origin:
        try:
            return urlparse(origin).netloc == host
        except Exception:
            return False
    if referer:
        try:
            return urlparse(referer).netloc == host
        except Exception:
            return False
    return False


def sse_publish(order_id, event_data):
    subs = _SSE_SUBSCRIBERS.get(order_id)
    if not subs:
        return
    for q in list(subs):
        try:
            q.put_nowait(event_data)
        except Exception:
            pass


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
# 3. UPI LINK + QR CACHE + OFFLINE QR FALLBACK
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


def _minimal_qr_png(text, size=300):
    import zlib
    import struct

    n = 25
    h = hashlib.sha256(text.encode("utf-8")).digest()
    bits = []
    for b in h:
        for i in range(8):
            bits.append((b >> i) & 1)
    grid = [[0] * n for _ in range(n)]

    def finder(r0, c0):
        for r in range(7):
            for c in range(7):
                if r in (0, 6) or c in (0, 6) or (2 <= r <= 4 and 2 <= c <= 4):
                    grid[r0 + r][c0 + c] = 1
                else:
                    grid[r0 + r][c0 + c] = 0

    finder(0, 0)
    finder(0, n - 7)
    finder(n - 7, 0)
    idx = 0
    for r in range(n):
        for c in range(n):
            if (r < 8 and c < 8) or (r < 8 and c >= n - 8) or (r >= n - 8 and c < 8):
                continue
            grid[r][c] = bits[idx % len(bits)]
            idx += 1

    scale = max(4, size // n)
    img_size = scale * n
    raw = bytearray()
    for y in range(img_size):
        raw.append(0)
        r = y // scale
        for x in range(img_size):
            c = x // scale
            v = 0 if grid[r][c] else 255
            raw.extend((v, v, v))

    def chunk(tag, data):
        return (
            struct.pack(">I", len(data))
            + tag
            + data
            + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
        )

    png = b"\x89PNG\r\n\x1a\n"
    png += chunk(b"IHDR", struct.pack(">IIBBBBB", img_size, img_size, 8, 2, 0, 0, 0))
    png += chunk(b"IDAT", zlib.compress(bytes(raw), 9))
    png += chunk(b"IEND", b"")
    return png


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
            req = Request(url, headers={"User-Agent": "fampay-api/2.1"})
            data = urlopen(req, timeout=6).read()
            if data and len(data) > 200:
                with open(path, "wb") as f:
                    f.write(data)
                return f"/qr/{quote(order_id)}.png"
        except Exception:
            pass
        try:
            size = int(CONFIG.get("qr_size", 300))
            data = _minimal_qr_png(upi_link, size)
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


def regenerate_qr(order):
    path = qr_local_path(order["id"])
    if os.path.isfile(path):
        try:
            os.remove(path)
        except Exception:
            pass
    upi = order.get("upi_link") or build_upi_link(
        order.get("upi_id") or CONFIG["fampay_upi"], float(order["amount"]),
        CONFIG["merchant_name"], order["id"], order.get("reference"))
    return ensure_local_qr(order["id"], upi)


def pick_profile(profile_name=None):
    profiles = CONFIG.get("profiles") or []
    if not profiles:
        return {"name": "main", "upi": CONFIG["fampay_upi"]}
    if profile_name:
        for p in profiles:
            if p.get("name") == profile_name:
                return p
    idx = _RR_INDEX["i"] % len(profiles)
    _RR_INDEX["i"] += 1
    return profiles[idx]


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
        imap = imaplib.IMAP4_SSL("imap.gmail.com", 993, timeout=6)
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
# 5. WEBHOOK + RECEIPT EMAIL + DUPLICATE UTR GUARD
# ============================================================================
def fire_webhook(payload_dict):
    if not CONFIG["webhook_url"]:
        return False
    payload = json.dumps(payload_dict).encode("utf-8")
    sig = hmac.new(CONFIG["webhook_secret"].encode("utf-8"), payload, hashlib.sha256).hexdigest()
    for attempt in range(3):
        try:
            req = Request(
                CONFIG["webhook_url"],
                data=payload,
                headers={"Content-Type": "application/json", "X-PayZapy-Signature": sig},
                method="POST",
            )
            urlopen(req, timeout=5)
            append_log("webhook", "Webhook delivered",
                       {"order_id": payload_dict.get("order_id"), "attempt": attempt + 1,
                        "event": payload_dict.get("event")})
            return True
        except Exception as exc:
            append_log("webhook_error", str(exc),
                       {"order_id": payload_dict.get("order_id"), "attempt": attempt + 1})
            if attempt < 2:
                time.sleep(2 ** attempt)
    return False


def send_receipt_email(to_email, order):
    if not CONFIG["smtp_enabled"] or not to_email:
        return False
    user = CONFIG["gmail_email"].strip().lower()
    pw = re.sub(r"\s+", "", CONFIG["gmail_app_password"])
    if not user or not pw:
        return False
    try:
        body = (
            f"Hello,\n\n"
            f"Your payment has been received.\n\n"
            f"Order ID : {order['id']}\n"
            f"Amount   : ₹{float(order['amount']):.2f}\n"
            f"UTR      : {order.get('utr','')}\n"
            f"Paid At  : {order.get('paid_at','')}\n\n"
            f"Merchant : {CONFIG['merchant_name']}\n"
            f"UPI ID   : {order.get('upi_id') or CONFIG['fampay_upi']}\n\n"
            f"Thank you!\n"
        )
        msg = MIMEText(body, "plain", "utf-8")
        msg["Subject"] = f"Payment Receipt — ₹{float(order['amount']):.2f} — {order['id']}"
        msg["From"] = user
        msg["To"] = to_email
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=10) as s:
            s.login(user, pw)
            s.send_message(msg)
        append_log("receipt", f"Receipt emailed to {to_email}", {"order_id": order["id"]})
        return True
    except Exception as exc:
        append_log("receipt_error", str(exc), {"order_id": order["id"]})
        return False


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
    sse_publish(order["id"], {"status": "paid", "utr": utr, "paid_at": order["paid_at"]})
    if CONFIG["webhook_url"]:
        fire_webhook({
            "event": "payment.Success",
            "status": "paid",
            "order_id": order["id"],
            "merchant_ref": order.get("merchant_ref"),
            "amount": order["amount"],
            "utr": utr,
            "paid_at": order["paid_at"],
            "metadata": order.get("metadata") or {},
        })
    if order.get("email"):
        send_receipt_email(order.get("email"), order)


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
# 6. BACKGROUND WORKERS
# ============================================================================
def _auto_verify_cycle():
    orders = load_orders()
    pending = [
        o for o in orders.values()
        if o.get("status") == "pending" and int(time.time()) <= int(o.get("expires_ts", 0))
    ]
    paid_now = 0
    if pending:
        scan = fetch_fampay_emails()
        emails = scan.get("emails", [])
        for order in pending:
            target_paise = amount_in_paise(order.get("payable_amount") or order.get("amount"))
            pending_same = [
                o for o in orders.values()
                if o.get("status") == "pending"
                and amount_in_paise(o.get("payable_amount") or o.get("amount")) == target_paise
            ]
            matched = None
            for mail in emails:
                if matches_explicit_reference(mail, order):
                    matched = mail
                    break
                if (len(pending_same) == 1
                        and pending_same[0].get("id") == order.get("id")
                        and is_eligible_mail(mail, order)):
                    matched = mail
                    break
            if matched:
                mark_order_paid(order, orders, matched)
                paid_now += 1

    now = int(time.time())
    changed = False
    for oid, o in list(orders.items()):
        if o.get("status") == "pending" and now > int(o.get("expires_ts", 0)):
            o["status"] = "expired"
            append_event(o, "expired")
            orders[oid] = o
            changed = True
            sse_publish(oid, {"status": "expired"})
            append_log("expired", f"Order expired: {oid}", {"amount": o.get("amount")})
            if CONFIG["webhook_url"]:
                fire_webhook({
                    "event": "payment.Expired",
                    "status": "expired",
                    "order_id": oid,
                    "merchant_ref": o.get("merchant_ref"),
                    "amount": o.get("amount"),
                    "expired_at": now_iso(),
                    "metadata": o.get("metadata") or {},
                })
    if changed:
        save_orders(orders)

    _AUTO_STATS["last_run_ts"] = now
    _AUTO_STATS["last_checked"] = len(pending)
    _AUTO_STATS["last_paid"] = paid_now
    _AUTO_STATS["cycles"] += 1


def auto_verify_loop():
    _AUTO_STATS["running"] = True
    while not _AUTO_STOP.is_set():
        try:
            _auto_verify_cycle()
        except Exception:
            pass
        _AUTO_STOP.wait(CONFIG["auto_verify_seconds"])
    _AUTO_STATS["running"] = False


def backup_now():
    try:
        os.makedirs(_BACKUP_DIR, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        for src, name in ((CONFIG["storage_file"], "orders"), (CONFIG["log_file"], "activity")):
            if os.path.isfile(src):
                shutil.copy2(src, os.path.join(_BACKUP_DIR, f"{name}_{stamp}.json"))
        files = sorted(
            [f for f in os.listdir(_BACKUP_DIR) if f.endswith(".json")],
            key=lambda x: os.path.getmtime(os.path.join(_BACKUP_DIR, x))
        )
        keep = int(CONFIG.get("backup_keep", 10))
        if len(files) > keep * 2:
            for old in files[:len(files) - keep * 2]:
                try:
                    os.remove(os.path.join(_BACKUP_DIR, old))
                except Exception:
                    pass
        append_log("backup", "Backup created")
        return True
    except Exception as exc:
        append_log("backup_error", str(exc))
        return False


def backup_loop():
    interval = max(30, int(CONFIG.get("backup_interval", 300)))
    while not _BACKUP_STOP.is_set():
        _BACKUP_STOP.wait(interval)
        if not _BACKUP_STOP.is_set():
            backup_now()


def start_workers():
    t1 = threading.Thread(target=auto_verify_loop, daemon=True)
    t1.start()
    t2 = threading.Thread(target=backup_loop, daemon=True)
    t2.start()
    return t1, t2


# ============================================================================
# 7. SHARED CSS (LEFT DRAWER MENU + RESPONSIVE)
# ============================================================================
SITE_CSS = r"""
  *{box-sizing:border-box;margin:0;padding:0}
  :root{
    --bg:#f6f6f4; --ink:#111; --muted:#6b7280; --line:#e5e7eb;
    --orange:#ff5a1f; --green:#16a34a; --red:#dc2626; --blue:#2563eb;
    --card:#fff; --shadow:6px 6px 0 #111; --input:#fff;
  }
  body.dark{
    --bg:#0b1220; --ink:#e6edf7; --muted:#8a9bb8; --line:#1f2a44;
    --card:#121b2e; --shadow:6px 6px 0 #000; --input:#0b1220;
  }
  body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
    background:var(--bg);color:var(--ink);min-height:100vh;line-height:1.45;
    transition:background .2s,color .2s;overflow-x:hidden}
  .hidden{display:none!important}
  a{color:inherit}
  button{cursor:pointer;font-family:inherit}
  .mono{font-family:ui-monospace,Menlo,Consolas,monospace}
  .muted{color:var(--muted);font-size:12px}

  /* Topbar */
  .topbar{background:var(--orange);color:#fff;padding:10px 14px;display:flex;
    align-items:center;justify-content:space-between;gap:10px;position:sticky;top:0;
    z-index:40;box-shadow:0 2px 0 #111}
  body.dark .topbar{box-shadow:0 2px 0 #000}
  .brand{display:flex;align-items:center;gap:8px;font-weight:900;font-size:16px;
    letter-spacing:-.3px;white-space:nowrap}
  .brand .logo{width:28px;height:28px;border-radius:8px;background:#fff;color:var(--orange);
    display:flex;align-items:center;justify-content:center;font-size:16px;font-weight:900}
  .hamburger{background:rgba(255,255,255,.22);color:#fff;border:none;width:34px;height:34px;
    border-radius:9px;font-size:18px;font-weight:900;display:flex;align-items:center;justify-content:center}
  .top-right{display:flex;gap:6px;align-items:center}
  .top-right button,.top-right a{background:rgba(255,255,255,.2);color:#fff;padding:7px 11px;
    border-radius:999px;font-size:12px;font-weight:800;text-decoration:none;border:none}

  /* Left sidebar drawer */
  .sidebar{position:fixed;top:0;left:0;bottom:0;width:250px;background:var(--card);
    border-right:2px solid #111;z-index:60;transform:translateX(-100%);transition:transform .22s ease;
    display:flex;flex-direction:column;padding:18px 14px;overflow-y:auto;box-shadow:4px 0 0 rgba(0,0,0,.12)}
  body.dark .sidebar{border-right-color:#2a3a5c}
  .sidebar.open{transform:translateX(0)}
  .sidebar-overlay{position:fixed;inset:0;background:rgba(0,0,0,.45);z-index:55;display:none}
  .sidebar-overlay.open{display:block}
  .sidebar-brand{display:flex;align-items:center;gap:8px;font-weight:900;font-size:17px;margin-bottom:18px;color:var(--ink)}
  .sidebar-brand .logo{width:30px;height:30px;border-radius:8px;background:var(--orange);color:#fff;
    display:flex;align-items:center;justify-content:center;font-weight:900}
  .side-item{display:flex;align-items:center;gap:10px;width:100%;padding:11px 12px;border-radius:10px;
    border:2px solid transparent;background:transparent;color:var(--ink);font-weight:800;font-size:14px;
    text-align:left;margin-bottom:4px;text-decoration:none}
  .side-item:hover{background:var(--bg)}
  .side-item.active{background:#111;color:#fff;border-color:#111}
  body.dark .side-item.active{background:#e6edf7;color:#0b1220;border-color:#e6edf7}
  .side-sep{height:2px;background:var(--line);margin:10px 0}
  .side-foot{margin-top:auto;font-size:11px;color:var(--muted);padding-top:10px;border-top:2px solid var(--line)}

  .wrap{max-width:1120px;margin:0 auto;padding:18px 14px 80px;transition:margin-left .22s}
  @media(min-width:960px){
    body.has-sidebar .sidebar{transform:translateX(0)}
    body.has-sidebar .sidebar-overlay{display:none!important}
    body.has-sidebar .wrap{margin-left:250px;max-width:none;padding-left:26px}
    body.has-sidebar .topbar{margin-left:250px}
    .hamburger{display:none}
  }

  .hero-strip{display:flex;align-items:flex-end;justify-content:space-between;gap:12px;
    margin-bottom:16px;flex-wrap:wrap}
  .hero-strip h1{font-size:24px;font-weight:900;letter-spacing:-.6px;line-height:1.1}
  .hero-strip p{font-size:12px;color:var(--muted);margin-top:4px}
  .pill{display:inline-flex;align-items:center;gap:6px;background:var(--card);border:2px solid #111;
    border-radius:999px;padding:6px 11px;font-size:11px;font-weight:800;box-shadow:3px 3px 0 #111;white-space:nowrap}
  body.dark .pill{border-color:#2a3a5c;box-shadow:3px 3px 0 #000}
  .dot{width:8px;height:8px;border-radius:50%;background:var(--green);
    box-shadow:0 0 0 3px rgba(22,163,74,.18);animation:pulse 1.4s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.45}}

  .card{background:var(--card);border:2px solid #111;border-radius:16px;padding:18px;
    box-shadow:var(--shadow);margin-bottom:16px}
  body.dark .card{border-color:#2a3a5c}
  .card h2{font-size:17px;font-weight:900;letter-spacing:-.4px;margin-bottom:4px}
  .card .sub{font-size:12px;color:var(--muted);margin-bottom:12px}

  .btn-primary{background:var(--orange);color:#fff;border:none;border-radius:10px;
    padding:11px 16px;font-weight:900;box-shadow:4px 4px 0 #111;transition:transform .1s;white-space:nowrap}
  body.dark .btn-primary{box-shadow:4px 4px 0 #000}
  .btn-primary:active{transform:translate(2px,2px);box-shadow:2px 2px 0 #111}
  .btn-primary:disabled{opacity:.55;cursor:not-allowed}
  .btn-dark{background:#111;color:#fff;border:none;border-radius:10px;padding:10px 15px;font-weight:800;white-space:nowrap}
  body.dark .btn-dark{background:#e6edf7;color:#0b1220}
  .btn-ghost{background:var(--card);color:var(--ink);border:2px solid #111;border-radius:10px;
    padding:9px 14px;font-weight:800;white-space:nowrap}
  body.dark .btn-ghost{border-color:#2a3a5c}
  .btn-ghost:hover{background:#111;color:#fff}
  body.dark .btn-ghost:hover{background:#e6edf7;color:#0b1220}
  .btn-sm{padding:7px 11px;font-size:12px;border-radius:8px}

  label{display:block;font-size:11px;font-weight:900;letter-spacing:.6px;color:var(--muted);
    text-transform:uppercase;margin:12px 0 6px}
  input,select,textarea{width:100%;padding:11px 12px;background:var(--input);border:2px solid #111;
    border-radius:10px;color:var(--ink);outline:none;font-weight:700;font-size:14px;font-family:inherit}
  textarea{min-height:84px;resize:vertical}
  body.dark input,body.dark select,body.dark textarea{border-color:#2a3a5c}
  input:focus,select:focus,textarea:focus{border-color:var(--orange);box-shadow:0 0 0 3px rgba(255,90,31,.16)}

  .row{display:flex;gap:12px;flex-wrap:wrap;align-items:flex-end}
  .row > div{flex:1;min-width:150px}
  .actions{display:flex;gap:8px;flex-wrap:wrap;margin-top:12px}
  .badge{padding:4px 10px;border-radius:999px;font-size:11px;font-weight:900;letter-spacing:.4px;white-space:nowrap}
  .badge.paid{background:#dcfce7;color:#166534;border:1px solid #86efac}
  .badge.pending{background:#ffedd5;color:#9a3412;border:1px solid #fdba74}
  .badge.expired{background:#fee2e2;color:#991b1b;border:1px solid #fca5a5}
  .linkbox{background:var(--input);border:2px dashed #94a3b8;border-radius:10px;padding:12px;
    margin-top:12px;word-break:break-all;font-size:11.5px;color:var(--ink)}
  .toast{position:fixed;bottom:22px;right:22px;background:#111;color:#fff;
    padding:12px 18px;border-radius:12px;font-size:13px;font-weight:800;
    box-shadow:0 12px 30px rgba(0,0,0,.3);z-index:99;opacity:0;transform:translateY(8px);
    transition:.22s;pointer-events:none;max-width:88vw}
  .toast.show{opacity:1;transform:translateY(0)}
  .toast.err{background:var(--red)}

  .stats{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:16px}
  @media(max-width:820px){.stats{grid-template-columns:repeat(2,1fr)}}
  .stat{background:var(--card);border:2px solid #111;border-radius:14px;padding:13px 14px;
    box-shadow:4px 4px 0 #111;min-width:0}
  body.dark .stat{border-color:#2a3a5c;box-shadow:4px 4px 0 #000}
  .stat .k{font-size:10px;font-weight:900;letter-spacing:.7px;color:var(--muted);text-transform:uppercase}
  .stat .v{font-size:22px;font-weight:900;margin-top:5px;letter-spacing:-.5px;
    overflow:hidden;text-overflow:ellipsis;white-space:nowrap}

  .grid{display:grid;grid-template-columns:repeat(2,1fr);gap:16px}
  @media(max-width:760px){.grid{grid-template-columns:1fr}}
  .tcard{background:var(--card);border:2px solid #111;border-radius:16px;overflow:hidden;
    box-shadow:var(--shadow);display:flex;flex-direction:column}
  body.dark .tcard{border-color:#2a3a5c}
  .tcard .top{padding:12px 14px;border-bottom:2px solid #111;display:flex;
    align-items:center;justify-content:space-between;gap:10px}
  body.dark .tcard .top{border-color:#2a3a5c}
  .tcard .idx{background:var(--orange);color:#fff;font-weight:900;font-size:12px;
    padding:4px 9px;border-radius:7px}
  .tcard .body{padding:14px}
  .tcard .amt{font-size:25px;font-weight:900;letter-spacing:-.6px}
  .tcard .oid{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:11px;
    color:var(--muted);margin-top:3px;word-break:break-all}
  .kv{display:flex;justify-content:space-between;gap:10px;font-size:12px;
    margin-top:8px;color:var(--muted)}
  .kv b{color:var(--ink)}
  .tcard .foot{display:flex;gap:8px;padding:0 14px 14px;flex-wrap:wrap}

  .empty{background:var(--card);border:2px dashed #cbd5e1;border-radius:14px;padding:26px;
    text-align:center;color:var(--muted);font-size:13px}
  .tabs{display:flex;gap:8px;flex-wrap:wrap;margin-bottom:14px}
  .tab{background:var(--card);border:2px solid #111;border-radius:999px;padding:7px 13px;
    font-size:12px;font-weight:900;color:var(--ink)}
  body.dark .tab{border-color:#2a3a5c}
  .tab.active{background:#111;color:#fff}
  body.dark .tab.active{background:#e6edf7;color:#0b1220}
  .filter-row{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:14px}
  .filter-row input{flex:1;min-width:200px;max-width:300px}

  .log-item{display:flex;gap:10px;padding:9px 0;border-bottom:1px solid var(--line);font-size:12px;flex-wrap:wrap}
  .log-item:last-child{border-bottom:none}
  .log-time{color:var(--muted);min-width:78px}
  .log-level{font-weight:900;min-width:70px;text-transform:uppercase;font-size:10px}
  .log-level.paid{color:var(--green)}
  .log-level.webhook{color:var(--blue)}
  .log-level.webhook_error{color:var(--red)}
  .log-level.expired{color:var(--red)}
  .log-level.receipt{color:var(--green)}
  .log-level.receipt_error{color:var(--red)}
  .log-level.created{color:var(--orange)}
  .log-level.backup{color:var(--blue)}

  .bars{display:flex;align-items:flex-end;gap:8px;height:110px;padding:8px 4px 0}
  .bar-wrap{flex:1;display:flex;flex-direction:column;align-items:center;gap:4px;min-width:0}
  .bar{width:100%;background:var(--orange);border:2px solid #111;border-radius:6px 6px 0 0;
    transition:height .4s ease}
  body.dark .bar{border-color:#2a3a5c}
  .bar-label{font-size:10px;color:var(--muted);font-weight:800;text-align:center}

  .modal-overlay{position:fixed;inset:0;background:rgba(17,17,17,.55);display:none;
    align-items:center;justify-content:center;z-index:80;padding:14px;backdrop-filter:blur(4px)}
  .modal-overlay.show{display:flex}
  .modal{background:var(--card);border:2px solid #111;border-radius:18px;padding:18px;
    width:100%;max-width:660px;max-height:90vh;overflow:auto;box-shadow:8px 8px 0 #111}
  body.dark .modal{border-color:#2a3a5c;box-shadow:8px 8px 0 #000}
  .modal h3{font-size:18px;font-weight:900;margin-bottom:4px;word-break:break-all}
  .modal .close{float:right;background:var(--card);border:2px solid #111;border-radius:8px;
    padding:6px 10px;font-weight:900;color:var(--ink)}
  body.dark .modal .close{border-color:#2a3a5c}
  .modal pre{background:#111;color:#f9fafb;border-radius:10px;padding:12px;font-size:11px;
    overflow:auto;max-height:200px;margin-top:10px}
  .modal .qr-preview{width:160px;height:160px;border:2px solid #111;border-radius:12px;
    padding:6px;background:#fff;margin:10px 0;display:flex;align-items:center;justify-content:center}
  .modal .qr-preview img{width:100%;height:100%;object-fit:contain}
  .meta-row{font-size:12px;color:var(--muted);margin-top:6px}
  .tl{display:flex;flex-direction:column;gap:4px;margin-top:8px;font-size:11px}
  .tl-row{display:flex;gap:8px;border-bottom:1px dashed var(--line);padding:4px 0}
  .tl-e{font-weight:900;min-width:90px}

  @media(max-width:640px){
    .brand{font-size:14px}
    .brand .logo{width:26px;height:26px;font-size:15px}
    .wrap{padding:14px 12px 70px}
    .hero-strip h1{font-size:21px}
    .card{padding:15px}
    .btn-primary,.btn-dark,.btn-ghost{padding:10px 13px;font-size:13px}
  }
"""


# ============================================================================
# 8. PAYMENT PAGE
# ============================================================================
PAY_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Pay — FamPay UPI</title>
<style>
""" + SITE_CSS + r"""
  .pay-wrap{max-width:760px;margin:0 auto;padding:18px 14px 60px}
  .pay-hero{background:linear-gradient(135deg,var(--orange) 0%,#ff8a3d 60%,#ffb347 100%);
    color:#fff;border:2px solid #111;border-radius:18px;padding:20px;margin-bottom:16px;
    box-shadow:var(--shadow);position:relative;overflow:hidden}
  body.dark .pay-hero{border-color:#2a3a5c}
  .pay-hero:after{content:"₹";position:absolute;right:18px;top:-16px;font-size:120px;
    font-weight:900;opacity:.16;line-height:1}
  .pay-hero .merchant{font-size:13px;font-weight:800;opacity:.95}
  .pay-hero .amount{font-size:38px;font-weight:900;letter-spacing:-1px;margin-top:4px}
  .pay-hero .ref{font-size:11px;font-family:ui-monospace,Menlo,Consolas,monospace;opacity:.9;margin-top:4px;word-break:break-all}
  .pay-grid{display:grid;grid-template-columns:1fr 1fr;gap:16px}
  @media(max-width:680px){.pay-grid{grid-template-columns:1fr}}
  .qr-card{text-align:center}
  .qr-frame{width:232px;height:232px;margin:6px auto 12px;padding:10px;border-radius:16px;
    border:3px solid #111;background:#fff;box-shadow:5px 5px 0 var(--orange);position:relative;
    display:flex;align-items:center;justify-content:center;max-width:100%}
  body.dark .qr-frame{border-color:#2a3a5c}
  .qr-frame img{width:100%;height:100%;object-fit:contain;border-radius:8px}
  .qr-frame.expired img{filter:grayscale(1);opacity:.35}
  .qr-watermark{position:absolute;inset:0;display:none;align-items:center;justify-content:center;
    font-size:14px;font-weight:900;color:#b91c1c;background:rgba(255,255,255,.65);border-radius:12px}
  .qr-frame.expired .qr-watermark{display:flex}
  .qr-logo{position:absolute;width:42px;height:42px;border-radius:12px;background:#fff;
    border:2px solid #111;display:flex;align-items:center;justify-content:center;
    font-weight:900;color:var(--orange);font-size:18px;box-shadow:0 3px 10px rgba(0,0,0,.18)}
  .qr-hint{font-size:12px;font-weight:800;color:var(--orange);margin-top:4px}
  .qr-tools{display:flex;gap:8px;justify-content:center;flex-wrap:wrap;margin-top:10px}
  .upi-box{background:#111;color:#fff;border-radius:12px;padding:11px 12px;margin:10px 0;
    word-break:break-all;font-size:11px;font-family:ui-monospace,Menlo,Consolas,monospace}
  .pay-status{display:flex;align-items:center;justify-content:center;gap:9px;
    padding:13px;border-radius:12px;font-size:13px;font-weight:900;border:2px solid #111;margin-top:10px}
  body.dark .pay-status{border-color:#2a3a5c}
  .pay-status.pending{background:#ffedd5;color:#9a3412}
  .pay-status.paid{background:#dcfce7;color:#166534}
  .pay-status.expired{background:#fee2e2;color:#991b1b}
  .spinner{width:14px;height:14px;border:2px solid #9a3412;border-top-color:transparent;
    border-radius:50%;animation:spin .7s linear infinite}
  @keyframes spin{to{transform:rotate(360deg)}}
  .timer-row{display:flex;align-items:center;justify-content:space-between;
    background:var(--card);border:2px solid #111;border-radius:12px;padding:10px 12px;margin-top:10px}
  body.dark .timer-row{border-color:#2a3a5c}
  .timer-val{font-weight:900;font-size:14px;color:var(--orange)}
  .progress{height:8px;background:var(--line);border-radius:99px;overflow:hidden;margin-top:8px;border:1px solid #111}
  .progress > i{display:block;height:100%;background:var(--orange);width:100%}
  .timeline{margin-top:12px}
  .tl-item{display:flex;gap:10px;font-size:12px;padding:7px 0;border-bottom:1px dashed var(--line)}
  .tl-item:last-child{border-bottom:none}
  .tl-dot{width:10px;height:10px;border-radius:50%;background:var(--orange);margin-top:4px;flex:0 0 auto}
  .tl-dot.done{background:var(--green)}
  .paid-overlay{position:fixed;inset:0;background:rgba(17,17,17,.5);display:none;
    align-items:center;justify-content:center;z-index:60;backdrop-filter:blur(4px)}
  .paid-overlay.show{display:flex}
  .paid-card{background:var(--card);border:2px solid #111;border-radius:18px;padding:26px;
    text-align:center;max-width:320px;width:90%;box-shadow:8px 8px 0 #111;animation:pop .3s ease}
  body.dark .paid-card{border-color:#2a3a5c;box-shadow:8px 8px 0 #000}
  @keyframes pop{from{transform:scale(.86);opacity:0}to{transform:scale(1);opacity:1}}
  .paid-icon{width:70px;height:70px;border-radius:50%;background:var(--green);color:#fff;
    display:flex;align-items:center;justify-content:center;font-size:34px;margin:0 auto 12px;
    border:2px solid #111}
  .paid-card h2{font-size:20px;font-weight:900}
  .paid-card p{font-size:12px;color:var(--muted);margin-top:5px}
  .device-hint{background:var(--card);border:2px dashed #94a3b8;border-radius:10px;
    padding:9px 12px;font-size:12px;color:var(--muted);margin-top:10px}
</style>
</head>
<body>
<div class="topbar">
  <div class="brand"><span class="logo">₹</span> <span id="brandLabel">FamPay Pay</span></div>
  <div class="top-right">
    <a href="/">Admin</a>
    <a href="/docs">Docs</a>
    <button onclick="toggleDark()">◐</button>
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
      <p class="sub">Works with GPay, PhonePe, Paytm & any UPI app</p>
      <div class="qr-frame" id="qrFrame">
        <img id="qrImg" alt="UPI QR">
        <div class="qr-logo">₹</div>
        <div class="qr-watermark">EXPIRED</div>
      </div>
      <div class="qr-hint" id="scanHint">Scan with any UPI app</div>
      <div class="qr-tools">
        <button class="btn-ghost btn-sm" onclick="copyPayPage()">Copy Payment Page URL</button>
        <button class="btn-primary btn-sm" onclick="downloadQr()">Download QR</button>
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

      <div class="timeline" id="timeline">
        <div class="tl-item"><span class="tl-dot done"></span><span>Order created</span></div>
        <div class="tl-item"><span class="tl-dot"></span><span>Waiting for UPI payment</span></div>
        <div class="tl-item"><span class="tl-dot"></span><span>Payment verified</span></div>
      </div>

      <div class="actions" id="paidActions" style="display:none">
        <a class="btn-dark btn-sm" id="receiptBtn" target="_blank" style="text-decoration:none;display:inline-block">View Receipt ↗</a>
        <button class="btn-ghost btn-sm" onclick="copyReceipt()">Copy Receipt Text</button>
      </div>
      <div class="actions" id="pendingActions">
        <button class="btn-ghost btn-sm" onclick="requestExtend()">Request more time (+15m)</button>
      </div>

      <div class="device-hint" id="deviceHint">Detecting device…</div>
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
const ORDER_ID = new URLSearchParams(location.search).get("order_id") || "";
const REDIRECT = new URLSearchParams(location.search).get("redirect") || "";
const THEME_Q  = new URLSearchParams(location.search).get("theme") || "";
const COLOR_Q  = new URLSearchParams(location.search).get("color") || "";
const TITLE_Q  = new URLSearchParams(location.search).get("title") || "";
let order = null, pollTimer = null, tickTimer = null, overlayShown = false, es = null;

if(THEME_Q === "dark" || localStorage.getItem("fp_theme") === "dark") document.body.classList.add("dark");
if(COLOR_Q) document.documentElement.style.setProperty("--orange", COLOR_Q);
if(TITLE_Q) document.title = TITLE_Q;

function toggleDark(){
  document.body.classList.toggle("dark");
  localStorage.setItem("fp_theme", document.body.classList.contains("dark") ? "dark" : "light");
}
function toast(msg, err){
  const t = document.getElementById("toast");
  t.textContent = msg;
  t.className = "toast show" + (err ? " err" : "");
  setTimeout(()=>t.classList.remove("show"), 2200);
}
function playPaidSound(){
  if(navigator.vibrate) navigator.vibrate([120,60,120]);
  try{
    const Ctx = window.AudioContext || window.webkitAudioContext;
    if(!Ctx) return;
    const ctx = new Ctx();
    const o = ctx.createOscillator(), g = ctx.createGain();
    o.connect(g); g.connect(ctx.destination);
    o.type = "sine"; o.frequency.value = 880;
    g.gain.setValueAtTime(0.001, ctx.currentTime);
    g.gain.exponentialRampToValueAtTime(0.25, ctx.currentTime + 0.02);
    g.gain.exponentialRampToValueAtTime(0.001, ctx.currentTime + 0.35);
    o.start(); o.stop(ctx.currentTime + 0.38);
    setTimeout(()=>{ try{ctx.close();}catch(e){} }, 500);
  }catch(e){}
}
function detectDeviceHint(){
  const ua = navigator.userAgent || "";
  let hint = "Scan this QR with your phone's UPI app.";
  if(/Android/i.test(ua) || /iPhone|iPad|iPod/i.test(ua))
    hint = "Copy the payment page URL or scan the QR with another device.";
  document.getElementById("deviceHint").textContent = hint;
}

async function loadOrder(){
  if(!ORDER_ID){
    document.getElementById("statusBox").className = "pay-status expired";
    document.getElementById("statusText").textContent = "Missing order_id";
    return;
  }
  try{
    const res = await fetch("/v1/public/order?order_id=" + encodeURIComponent(ORDER_ID));
    const d = await res.json();
    if(!res.ok){
      document.getElementById("statusBox").className = "pay-status expired";
      document.getElementById("statusText").textContent = d.message || "Order not found";
      return;
    }
    applyOrder(d);
    renderStatus(d.status);
    if(d.status === "pending"){
      startTick();
      startPolling();
      startSSE();
    }
  }catch(e){
    document.getElementById("statusBox").className = "pay-status expired";
    document.getElementById("statusText").textContent = "Error: " + e.message;
  }
}
function applyOrder(d){
  order = d;
  document.getElementById("merchantName").textContent = d.merchant_name || "Merchant";
  if(d.api_brand) document.getElementById("brandLabel").textContent = d.api_brand + " Pay";
  document.getElementById("orderRef").textContent = "Order " + d.order_id;
  document.getElementById("amountBig").textContent = "₹" + Number(d.amount).toFixed(2);
  document.getElementById("qrImg").src = d.qr_url;
  document.getElementById("upiLinkBox").textContent = d.upi_link;
  document.getElementById("receiptBtn").href = "/receipt?order_id=" + encodeURIComponent(d.order_id);
}
function renderStatus(status){
  const box = document.getElementById("statusBox");
  const dots = document.querySelectorAll(".tl-dot");
  const qrf = document.getElementById("qrFrame");
  const pa = document.getElementById("paidActions");
  const pe = document.getElementById("pendingActions");
  if(status === "paid"){
    box.className = "pay-status paid";
    box.innerHTML = '<span>✅ Payment successful!</span>';
    stopPolling(); stopTick(); stopSSE();
    if(dots[1]) dots[1].classList.add("done");
    if(dots[2]) dots[2].classList.add("done");
    pa.style.display = "flex"; pe.style.display = "none";
    if(!overlayShown){
      overlayShown = true;
      playPaidSound();
      document.getElementById("paidDetail").textContent =
        "₹" + Number(order.amount).toFixed(2) + (order.utr ? " • UTR " + order.utr : "");
      document.getElementById("paidOverlay").classList.add("show");
      setTimeout(()=>document.getElementById("paidOverlay").classList.remove("show"), 2600);
      if(REDIRECT){
        setTimeout(()=>{
          const sep = REDIRECT.includes("?") ? "&" : "?";
          location.href = REDIRECT + sep + "order_id=" + encodeURIComponent(ORDER_ID) + "&status=paid";
        }, 1900);
      }
    }
  } else if(status === "expired"){
    box.className = "pay-status expired";
    box.innerHTML = '<span>⏱ Payment window expired</span>';
    qrf.classList.add("expired");
    stopPolling(); stopTick(); stopSSE();
    pa.style.display = "none"; pe.style.display = "flex";
  } else {
    box.className = "pay-status pending";
    box.innerHTML = '<span class="spinner"></span><span>Waiting for payment…</span>';
    qrf.classList.remove("expired");
    pa.style.display = "none"; pe.style.display = "flex";
  }
}
function startSSE(){
  stopSSE();
  try{
    es = new EventSource("/v1/stream?order_id=" + encodeURIComponent(ORDER_ID));
    es.onmessage = (ev)=>{
      try{
        const d = JSON.parse(ev.data);
        if(d.status && d.status !== "pending"){
          order = Object.assign({}, order, d);
          renderStatus(d.status);
        }
      }catch(e){}
    };
    es.onerror = ()=>{ stopSSE(); };
  }catch(e){}
}
function stopSSE(){ if(es){ try{es.close();}catch(e){} es = null; } }

function startPolling(){
  stopPolling();
  pollTimer = setInterval(async ()=>{
    try{
      const res = await fetch("/v1/public/order?order_id=" + encodeURIComponent(ORDER_ID));
      const d = await res.json();
      if(d && d.status && d.status !== "pending"){
        applyOrder(d);
        renderStatus(d.status);
      }
    }catch(e){}
  }, 1200);
}
function stopPolling(){ if(pollTimer){clearInterval(pollTimer);pollTimer=null;} }

function startTick(){
  stopTick();
  const expires = order.expires_ts || (Math.floor(Date.now()/1000) + 900);
  const total = Math.max(1, expires - (order.created_ts || (expires - 900)));
  const update = ()=>{
    const left = Math.max(0, expires - Math.floor(Date.now()/1000));
    const m = Math.floor(left/60), s = left%60;
    document.getElementById("timerVal").textContent =
      String(m).padStart(2,"0") + ":" + String(s).padStart(2,"0");
    document.getElementById("timerBar").style.width = Math.max(0, Math.min(100, (left/total)*100)) + "%";
    if(left <= 0) renderStatus("expired");
  };
  update();
  tickTimer = setInterval(update, 1000);
}
function stopTick(){ if(tickTimer){clearInterval(tickTimer);tickTimer=null;} }

function copyPayPage(){
  const url = location.origin + "/pay?order_id=" + encodeURIComponent(ORDER_ID);
  navigator.clipboard.writeText(url).then(()=>toast("Payment page URL copied"));
}
function copyReceipt(){
  if(!order) return;
  const txt =
    "Payment Receipt\nOrder: " + order.order_id + "\nAmount: ₹" + Number(order.amount).toFixed(2) +
    "\nUTR: " + (order.utr || "-") + "\nPaid At: " + (order.paid_at || "-");
  navigator.clipboard.writeText(txt).then(()=>toast("Receipt copied"));
}
async function requestExtend(){
  if(!order) return;
  try{
    const res = await fetch("/v1/extend", {
      method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ order_id: ORDER_ID, minutes: 15 })
    });
    const d = await res.json();
    if(!res.ok) throw new Error(d.message || "Failed");
    toast("Extended by 15 minutes");
    order.expires_ts = d.expires_ts;
    renderStatus("pending");
    startTick();
  }catch(e){ toast("Extend failed: " + e.message, true); }
}
async function downloadQr(){
  if(!order || !order.qr_url){ toast("QR not available", true); return; }
  try{
    const res = await fetch(order.qr_url, {mode:"cors"});
    if(!res.ok) throw new Error("Fetch failed");
    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url; a.download = "upi-qr-" + (ORDER_ID || "order") + ".png";
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(()=>URL.revokeObjectURL(url), 1500);
    toast("QR downloaded");
  }catch(e){
    window.open(order.qr_url, "_blank");
    toast("Opened QR image — long-press to save", true);
  }
}

detectDeviceHint();
loadOrder();
</script>
</body>
</html>"""


# ============================================================================
# 9. ADMIN CONSOLE (LEFT SIDEBAR MENU, NO BULK)
# ============================================================================
ADMIN_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>FamPay UPI — Admin Console</title>
<style>
""" + SITE_CSS + r"""
  #loginScreen{min-height:100vh;display:flex;align-items:center;justify-content:center;padding:18px}
  .login-card{background:var(--card);border:2px solid #111;border-radius:18px;padding:28px;
    width:100%;max-width:390px;box-shadow:var(--shadow)}
  body.dark .login-card{border-color:#2a3a5c}
  .login-card .kicker{display:inline-block;background:var(--orange);color:#fff;
    font-size:11px;font-weight:900;letter-spacing:.6px;padding:4px 9px;border-radius:6px;
    margin-bottom:12px;text-transform:uppercase}
  .login-card h1{font-size:24px;font-weight:900;letter-spacing:-.6px}
  .login-card p{font-size:13px;color:var(--muted);margin:6px 0 16px}
  #appShell{display:none}
  .log-box{max-height:340px;overflow:auto}
  .brand-swatches{display:flex;gap:8px;margin-top:8px;flex-wrap:wrap}
  .swatch{width:28px;height:28px;border-radius:8px;border:2px solid #111;cursor:pointer}
  .preset-row{display:flex;gap:8px;margin-top:10px;flex-wrap:wrap}
  .create-submit-row{margin-top:16px;display:flex;gap:10px;flex-wrap:wrap}
  .create-submit-row .btn-primary{flex:1;min-width:180px}
</style>
</head>
<body>

<div id="loginScreen">
  <div class="login-card">
    <span class="kicker">FamPay • Admin</span>
    <h1>Sign in to console</h1>
    <p>Manage payment links, transactions, profiles, security, backups and API logs.</p>
    <label>Username</label>
    <input id="loginUser" placeholder="admin" autocomplete="username">
    <label>Password</label>
    <input id="loginPass" type="password" placeholder="••••••••" autocomplete="current-password">
    <button class="btn-primary" style="width:100%;margin-top:16px" onclick="doLogin()">Sign In →</button>
    <p style="margin-top:14px;font-size:12px;text-align:center;color:var(--muted)">
      Default: <b>admin</b> / <b>fampay123</b>
    </p>
  </div>
</div>

<div id="appShell">
  <div class="topbar">
    <div style="display:flex;align-items:center;gap:10px">
      <button class="hamburger" onclick="toggleSidebar()">☰</button>
      <div class="brand"><span class="logo">₹</span> <span id="brandTitle">FamPay Console</span></div>
    </div>
    <div class="top-right">
      <button onclick="toggleDark()">◐ Theme</button>
      <button onclick="doLogout()">Logout</button>
    </div>
  </div>

  <!-- LEFT SIDEBAR MENU -->
  <div class="sidebar-overlay" id="sidebarOverlay" onclick="toggleSidebar(false)"></div>
  <aside class="sidebar" id="sidebar">
    <div class="sidebar-brand"><span class="logo">₹</span> <span id="sideBrand">FamPay</span></div>

    <button class="side-item active" data-tab="dashboard" onclick="showTab('dashboard',this)">📊 Dashboard</button>
    <button class="side-item" data-tab="create" onclick="showTab('create',this)">＋ Create Link</button>
    <button class="side-item" data-tab="analytics" onclick="showTab('analytics',this)">📈 Analytics</button>
    <div class="side-sep"></div>
    <button class="side-item" data-tab="settings" onclick="showTab('settings',this)">⚙️ Settings</button>
    <button class="side-item" data-tab="security" onclick="showTab('security',this)">🛡️ Security</button>
    <button class="side-item" data-tab="logs" onclick="showTab('logs',this)">📝 Logs</button>
    <div class="side-sep"></div>
    <a class="side-item" href="/docs" target="_blank">📘 API Docs ↗</a>
    <a class="side-item" href="/pay" target="_blank">💳 Pay Page ↗</a>

    <div class="side-foot">
      Auto-verify: <b id="sideAuto">1s</b><br>
      UPI: <b id="sideUpi">—</b>
    </div>
  </aside>

  <div class="wrap">
    <!-- DASHBOARD -->
    <section id="tab-dashboard">
      <div class="hero-strip">
        <div>
          <h1>Transactions</h1>
          <p>Live payment feed • auto-verified every second</p>
        </div>
        <div class="pill"><span class="dot"></span><span id="autoPill">Auto-verify active</span></div>
      </div>

      <div class="stats">
        <div class="stat"><div class="k">Total Orders</div><div class="v" id="statTotal">0</div></div>
        <div class="stat"><div class="k">Paid Amount</div><div class="v" id="statPaid">₹0</div></div>
        <div class="stat"><div class="k">Pending</div><div class="v" id="statPending">0</div></div>
        <div class="stat"><div class="k">Paid Count</div><div class="v" id="statPaidCount">0</div></div>
      </div>

      <div class="filter-row">
        <button class="tab active" data-filter="all" onclick="setFilter('all',this)">All</button>
        <button class="tab" data-filter="pending" onclick="setFilter('pending',this)">Pending</button>
        <button class="tab" data-filter="paid" onclick="setFilter('paid',this)">Paid</button>
        <button class="tab" data-filter="expired" onclick="setFilter('expired',this)">Expired</button>
        <input id="searchBox" placeholder="Search order ID, UTR, note or merchant_ref…" oninput="renderOrders()">
        <button class="btn-ghost btn-sm" onclick="loadOrders()">↻ Refresh</button>
        <button class="btn-ghost btn-sm" onclick="verifyAll()">Verify All Pending</button>
        <button class="btn-ghost btn-sm" onclick="exportData('csv')">Export CSV</button>
        <button class="btn-ghost btn-sm" onclick="exportData('json')">Export JSON</button>
      </div>

      <div id="ordersGrid" class="grid">
        <div class="empty">Loading transactions…</div>
      </div>
    </section>

    <!-- CREATE LINK -->
    <section id="tab-create" class="hidden">
      <div class="hero-strip">
        <div>
          <h1>Create payment link</h1>
          <p>Generates UPI QR and hosted payment page</p>
        </div>
      </div>
      <div class="card">
        <label>Amount (₹)</label>
        <input id="createAmount" type="number" min="1" step="0.01" placeholder="100.00">

        <div class="preset-row">
          <button class="btn-ghost btn-sm" onclick="setAmount(10)">₹10</button>
          <button class="btn-ghost btn-sm" onclick="setAmount(50)">₹50</button>
          <button class="btn-ghost btn-sm" onclick="setAmount(100)">₹100</button>
          <button class="btn-ghost btn-sm" onclick="setAmount(500)">₹500</button>
          <button class="btn-ghost btn-sm" onclick="setAmount(1000)">₹1,000</button>
        </div>

        <div class="row" style="margin-top:12px">
          <div>
            <label>Customer email (optional receipt)</label>
            <input id="createEmail" type="email" placeholder="customer@example.com">
          </div>
          <div>
            <label>Merchant reference (optional)</label>
            <input id="createMerchantRef" placeholder="INV-2026-001">
          </div>
        </div>
        <div class="row" style="margin-top:6px">
          <div>
            <label>Discount (₹)</label>
            <input id="createDiscount" type="number" min="0" step="0.01" placeholder="0">
          </div>
          <div>
            <label>Fee (₹)</label>
            <input id="createFee" type="number" min="0" step="0.01" placeholder="0">
          </div>
          <div>
            <label>Profile</label>
            <select id="createProfile"></select>
          </div>
        </div>

        <label>Customer name / note (optional)</label>
        <input id="createNote" placeholder="Order #123 / Name">

        <label>Redirect URL after payment (optional)</label>
        <input id="createRedirect" placeholder="https://yoursite.com/thanks">

        <div class="create-submit-row">
          <button class="btn-primary" id="createBtn" onclick="createOrder()">Create Payment Link →</button>
        </div>

        <div id="createResult" class="hidden">
          <div class="linkbox mono" id="upiLinkOut"></div>
          <div class="actions">
            <button class="btn-ghost btn-sm" onclick="copyLink()">Copy UPI Link</button>
            <button class="btn-ghost btn-sm" onclick="copyPayPage()">Copy Pay Page</button>
            <a class="btn-dark btn-sm" id="openPayPage" target="_blank" style="text-decoration:none;display:inline-block">Open Pay Page ↗</a>
          </div>
          <div style="margin-top:10px;font-size:12px;color:var(--muted)" id="createMeta"></div>
        </div>
      </div>
    </section>

    <!-- ANALYTICS -->
    <section id="tab-analytics" class="hidden">
      <div class="hero-strip">
        <div>
          <h1>Analytics</h1>
          <p>Collected amounts and success rate</p>
        </div>
        <button class="btn-ghost btn-sm" onclick="loadStats()">↻ Refresh</button>
      </div>
      <div class="stats">
        <div class="stat"><div class="k">Today</div><div class="v" id="anToday">₹0</div></div>
        <div class="stat"><div class="k">This Week</div><div class="v" id="anWeek">₹0</div></div>
        <div class="stat"><div class="k">This Month</div><div class="v" id="anMonth">₹0</div></div>
        <div class="stat"><div class="k">Success Rate</div><div class="v" id="anRate">0%</div></div>
      </div>
      <div class="card">
        <h2>Daily collections (last 7 days)</h2>
        <p class="sub">Paid order totals per day</p>
        <div class="bars" id="barsBox"></div>
      </div>
      <div class="card">
        <h2>Average payment time</h2>
        <p class="sub">Average seconds from order creation to verified payment</p>
        <div style="font-size:26px;font-weight:900" id="anAvgTime">—</div>
        <div class="meta-row" id="anTopAmounts"></div>
      </div>
    </section>

    <!-- SETTINGS -->
    <section id="tab-settings" class="hidden">
      <div class="hero-strip">
        <div>
          <h1>Settings</h1>
          <p>Gmail IMAP, webhook, branding and options</p>
        </div>
      </div>
      <div class="card">
        <h2>Gmail IMAP</h2>
        <p class="sub">Auto-verification scans this inbox every 1s for FamPay payment emails.</p>
        <label>Gmail Address</label>
        <input id="setEmail" placeholder="you@gmail.com">
        <label>App Password (16 chars, no spaces)</label>
        <input id="setAppPass" placeholder="xxxxxxxxxxxxxxxx">
        <div class="actions">
          <button class="btn-primary" onclick="saveSettings()">Save &amp; Apply</button>
        </div>
      </div>

      <div class="card">
        <h2>Branding &amp; UPI</h2>
        <p class="sub">Persisted to disk and applied to new orders and pages.</p>
        <div class="row">
          <div>
            <label>Merchant Name</label>
            <input id="setMerchant" placeholder="roshan Thakur">
          </div>
          <div>
            <label>API Brand</label>
            <input id="setBrand" placeholder="roshan Thakur">
          </div>
        </div>
        <div class="row" style="margin-top:6px">
          <div>
            <label>UPI ID</label>
            <input id="setUpi" placeholder="yrrkumar@fam">
          </div>
          <div>
            <label>Accent Color</label>
            <input id="setAccent" placeholder="#ff5a1f">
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
          <div>
            <label>QR Size</label>
            <input id="setQrSize" type="number" placeholder="300">
          </div>
          <div>
            <label>Amount tolerance (₹)</label>
            <input id="setTolerance" type="number" step="0.01" placeholder="0">
          </div>
          <div>
            <label>Unique paise</label>
            <select id="setUniquePaise">
              <option value="1">On</option>
              <option value="0">Off</option>
            </select>
          </div>
        </div>
        <div class="actions">
          <button class="btn-primary" onclick="saveBranding()">Save Branding</button>
        </div>
      </div>

      <div class="card">
        <h2>Webhook tools</h2>
        <p class="sub">Test delivery and verify signatures.</p>
        <div class="actions">
          <button class="btn-ghost" onclick="testWebhook()">Send Test Webhook</button>
          <button class="btn-ghost" onclick="backupNow()">Backup Now</button>
        </div>
        <div class="muted" id="webhookMsg" style="margin-top:10px"></div>
        <label>Verify signature (paste raw body + signature)</label>
        <textarea id="vwBody" placeholder='{"event":"payment.Success", ...}'></textarea>
        <input id="vwSig" placeholder="X-PayZapy-Signature" style="margin-top:8px">
        <div class="actions">
          <button class="btn-ghost btn-sm" onclick="verifyWebhook()">Verify Signature</button>
        </div>
        <div class="muted" id="vwResult" style="margin-top:8px"></div>
      </div>

      <div class="card">
        <h2>UPI Profiles</h2>
        <p class="sub">Round-robin or select a profile when creating orders.</p>
        <div id="profilesList"></div>
        <div class="row" style="margin-top:10px">
          <div><label>Profile name</label><input id="profName" placeholder="backup"></div>
          <div><label>UPI ID</label><input id="profUpi" placeholder="other@fam"></div>
          <div style="flex:0 0 auto"><button class="btn-ghost btn-sm" onclick="addProfile()">Add Profile</button></div>
        </div>
      </div>
    </section>

    <!-- SECURITY -->
    <section id="tab-security" class="hidden">
      <div class="hero-strip">
        <div>
          <h1>Security</h1>
          <p>Sessions, IP blocklist and health checks</p>
        </div>
        <button class="btn-ghost btn-sm" onclick="loadSecurity()">↻ Refresh</button>
      </div>
      <div class="card">
        <h2>Active Sessions</h2>
        <div id="sessionsBox"></div>
        <div class="actions">
          <button class="btn-ghost btn-sm" onclick="logoutAll()">Logout All Sessions</button>
        </div>
      </div>
      <div class="card">
        <h2>Blocked IPs</h2>
        <div id="blockedBox"></div>
        <div class="row" style="margin-top:10px">
          <div><label>IP address</label><input id="blockIpInput" placeholder="1.2.3.4"></div>
          <div style="flex:0 0 auto">
            <button class="btn-ghost btn-sm" onclick="blockIp(true)">Block</button>
            <button class="btn-ghost btn-sm" onclick="blockIp(false)">Unblock</button>
          </div>
        </div>
      </div>
      <div class="card">
        <h2>Deep Health Check</h2>
        <div id="healthBox" class="muted">Run a check…</div>
        <div class="actions">
          <button class="btn-ghost btn-sm" onclick="deepHealth()">Run Deep Check</button>
        </div>
      </div>
    </section>

    <!-- LOGS -->
    <section id="tab-logs" class="hidden">
      <div class="hero-strip">
        <div>
          <h1>Activity Logs</h1>
          <p>Recent events from auto-verification, webhooks, receipts, backups and expiry</p>
        </div>
        <button class="btn-ghost btn-sm" onclick="loadLogs()">↻ Refresh</button>
      </div>
      <div class="card log-box" id="logsBox">
        <div class="empty">Loading logs…</div>
      </div>
    </section>
  </div>
</div>

<!-- ORDER MODAL -->
<div class="modal-overlay" id="orderModal">
  <div class="modal">
    <button class="close" onclick="closeModal()">✕</button>
    <h3 id="mOrderId">Order</h3>
    <div class="meta-row" id="mMeta"></div>
    <div style="display:flex;gap:14px;flex-wrap:wrap;align-items:flex-start">
      <div class="qr-preview"><img id="mQr" alt="QR"></div>
      <div style="flex:1;min-width:200px">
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
    <label style="margin-top:10px">Edit note</label>
    <input id="mEditNote" placeholder="Update note…">
    <div class="actions">
      <button class="btn-ghost btn-sm" onclick="mSaveNote()">Save Note</button>
      <button class="btn-ghost btn-sm" onclick="mCopyId()">Copy Order ID</button>
      <button class="btn-ghost btn-sm" onclick="mCopyPay()">Copy Pay URL</button>
      <a class="btn-dark btn-sm" id="mOpenPay" target="_blank" style="text-decoration:none;display:inline-block">Open Pay Page ↗</a>
      <a class="btn-ghost btn-sm" id="mOpenReceipt" target="_blank" style="text-decoration:none;display:inline-block">Receipt ↗</a>
      <button class="btn-ghost btn-sm" onclick="mExtend()">Extend +15m</button>
      <button class="btn-ghost btn-sm" onclick="mReplay()">Replay Webhook</button>
      <button class="btn-ghost btn-sm" onclick="mRegenQr()">Regenerate QR</button>
      <button class="btn-primary btn-sm" onclick="mMarkPaid()">Mark Paid Manually</button>
    </div>
    <div class="tl" id="mTimeline"></div>
    <pre id="mJson">{}</pre>
  </div>
</div>

<div class="toast" id="toast"></div>

<script>
const API_BASE = "";
let ordersCache = [], lastCreated = null, activeFilter = "all", sessionToken = "";
let modalOrder = null;

if(localStorage.getItem("fp_theme") === "dark") document.body.classList.add("dark");
function toggleDark(){
  document.body.classList.toggle("dark");
  localStorage.setItem("fp_theme", document.body.classList.contains("dark") ? "dark" : "light");
}

function toggleSidebar(force){
  const sb = document.getElementById("sidebar");
  const ov = document.getElementById("sidebarOverlay");
  if(force === false){ sb.classList.remove("open"); ov.classList.remove("open"); return; }
  sb.classList.toggle("open");
  ov.classList.toggle("open");
}

function doLogin(){
  fetch(API_BASE + "/v1/login", {
    method:"POST",
    headers:{"Content-Type":"application/json"},
    body:JSON.stringify({
      username: document.getElementById("loginUser").value.trim(),
      password: document.getElementById("loginPass").value
    })
  }).then(r=>r.json().then(d=>({ok:r.ok,d})))
    .then(({ok,d})=>{
      if(ok && d.ok){
        sessionToken = d.session_token || "";
        sessionStorage.setItem("fp_admin","1");
        sessionStorage.setItem("fp_token", sessionToken);
        enterApp();
      } else toast("Invalid credentials", true);
    })
    .catch(()=>toast("Login failed", true));
}
function doLogout(){
  sessionStorage.removeItem("fp_admin");
  sessionStorage.removeItem("fp_token");
  location.reload();
}
function showLogin(){
  sessionStorage.removeItem("fp_admin");
  sessionStorage.removeItem("fp_token");
  sessionToken = "";
  document.getElementById("appShell").style.display = "none";
  document.getElementById("loginScreen").style.display = "flex";
}
function enterApp(){
  sessionToken = sessionStorage.getItem("fp_token") || "";
  document.getElementById("loginScreen").style.display = "none";
  document.getElementById("appShell").style.display = "block";
  document.body.classList.add("has-sidebar");
  loadOrders(); loadSettings(); loadBranding(); loadProfiles();
}
if(sessionStorage.getItem("fp_admin") === "1") enterApp();

function showTab(name, btn){
  document.querySelectorAll('[id^="tab-"]').forEach(el=>el.classList.add("hidden"));
  document.getElementById("tab-"+name).classList.remove("hidden");
  document.querySelectorAll(".side-item[data-tab]").forEach(b=>b.classList.remove("active"));
  if(btn) btn.classList.add("active");
  if(window.innerWidth < 960) toggleSidebar(false);
  if(name === "dashboard") loadOrders();
  if(name === "settings"){ loadSettings(); loadBranding(); loadProfiles(); }
  if(name === "logs") loadLogs();
  if(name === "analytics") loadStats();
  if(name === "security") loadSecurity();
  window.scrollTo({top:0, behavior:"smooth"});
}

function setFilter(f, btn){
  activeFilter = f;
  document.querySelectorAll(".tab[data-filter]").forEach(b=>b.classList.remove("active"));
  btn.classList.add("active");
  renderOrders();
}

let toastTimer;
function toast(msg, err){
  const t = document.getElementById("toast");
  t.textContent = msg;
  t.className = "toast show" + (err ? " err" : "");
  clearTimeout(toastTimer);
  toastTimer = setTimeout(()=>t.classList.remove("show"), 2400);
}
function authHeaders(extra){
  const h = Object.assign({}, extra || {});
  if(sessionToken) h["X-Session-Token"] = sessionToken;
  return h;
}
async function api(path, opts){
  opts = opts || {};
  opts.headers = authHeaders(opts.headers);
  const res = await fetch(API_BASE + path, opts);
  let data = {};
  try { data = await res.json(); } catch(e){}
  if(res.status === 401){
    showLogin();
    throw new Error("Session expired — please sign in again");
  }
  if(!res.ok) throw new Error(data.message || ("HTTP " + res.status));
  return data;
}

async function loadOrders(){
  try{
    const data = await api("/v1/list");
    ordersCache = data.orders || [];
    const auto = data.auto || {};
    document.getElementById("autoPill").textContent = auto.running
      ? ("Auto-verify • every " + auto.seconds + "s") : "Auto-verify off";
    document.getElementById("sideAuto").textContent = (auto.seconds || 1) + "s";
    renderOrders();
  }catch(e){
    document.getElementById("ordersGrid").innerHTML =
      '<div class="empty">Failed to load: '+esc(e.message)+'</div>';
  }
}

function renderOrders(){
  const grid = document.getElementById("ordersGrid");
  const q = (document.getElementById("searchBox").value || "").trim().toLowerCase();
  let list = [...ordersCache].sort((a,b)=>(b.created_ts||0)-(a.created_ts||0));
  if(activeFilter !== "all") list = list.filter(o=>(o.status||"pending") === activeFilter);
  if(q) list = list.filter(o =>
    String(o.id||"").toLowerCase().includes(q) ||
    String(o.utr||"").toLowerCase().includes(q) ||
    String(o.merchant_ref||"").toLowerCase().includes(q) ||
    String((o.metadata && o.metadata.note) || "").toLowerCase().includes(q));

  let paidSum = 0, paidCnt = 0, pendingCnt = 0;
  ordersCache.forEach(o=>{
    if(o.status === "paid"){ paidSum += Number(o.amount||0); paidCnt++; }
    if(o.status === "pending") pendingCnt++;
  });
  document.getElementById("statTotal").textContent = ordersCache.length;
  document.getElementById("statPaid").textContent = "₹" + paidSum.toLocaleString("en-IN");
  document.getElementById("statPending").textContent = pendingCnt;
  document.getElementById("statPaidCount").textContent = paidCnt;

  if(!list.length){
    grid.innerHTML = '<div class="empty">No matching transactions.</div>';
    return;
  }
  grid.innerHTML = list.map((o, i)=>{
    const st = (o.status || "pending");
    const payUrl = API_BASE + "/pay?order_id=" + encodeURIComponent(o.id);
    const note = (o.metadata && o.metadata.note) ? o.metadata.note : "";
    return `
      <div class="tcard">
        <div class="top">
          <span class="idx">#${list.length - i}</span>
          <span class="badge ${st}">${st.toUpperCase()}</span>
        </div>
        <div class="body">
          <div class="amt">₹${Number(o.amount||0).toFixed(2)}</div>
          <div class="oid">${esc(o.id)}</div>
          ${o.merchant_ref ? `<div class="kv"><span>Ref</span><b>${esc(o.merchant_ref)}</b></div>` : ""}
          ${note ? `<div class="kv"><span>Note</span><b>${esc(note)}</b></div>` : ""}
          <div class="kv"><span>UTR</span><b>${esc(o.utr || "—")}</b></div>
          <div class="kv"><span>Created</span><b>${esc(fmtTime(o.created_at))}</b></div>
          <div class="kv"><span>Paid at</span><b>${esc(fmtTime(o.paid_at))}</b></div>
        </div>
        <div class="foot">
          <button class="btn-primary btn-sm" onclick="openOrder('${esc(o.id)}')">Details</button>
          <a class="btn-dark btn-sm" target="_blank" href="${payUrl}" style="text-decoration:none;display:inline-block">Pay Page ↗</a>
          <button class="btn-ghost btn-sm" onclick="copyOrderId('${esc(o.id)}')">Copy ID</button>
          ${st === "pending" ? `<button class="btn-ghost btn-sm" onclick="checkOrder('${esc(o.id)}')">Verify</button>` : ""}
        </div>
      </div>
    `;
  }).join("");
}
function esc(s){
  return String(s==null?"":s).replace(/[&<>"']/g, c=>({
    "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"
  }[c]));
}
function fmtTime(iso){
  if(!iso) return "—";
  try{
    const d = new Date(iso);
    return d.toLocaleString("en-IN",{month:"short",day:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit"});
  }catch(e){ return iso; }
}
function copyOrderId(id){
  navigator.clipboard.writeText(id).then(()=>toast("Order ID copied"));
}
async function checkOrder(orderId){
  try{
    const data = await api("/v1/check?order_id=" + encodeURIComponent(orderId));
    toast("Order → " + data.status.toUpperCase());
    loadOrders();
  }catch(e){ toast("Check failed: " + e.message, true); }
}
async function verifyAll(){
  try{
    const d = await api("/v1/verify-all", {method:"POST"});
    toast("Verified: " + (d.paid || 0) + " paid / " + (d.checked || 0) + " checked");
    loadOrders();
  }catch(e){ toast("Failed: " + e.message, true); }
}
function setAmount(v){ document.getElementById("createAmount").value = v; }

async function createOrder(){
  const amt = parseFloat(document.getElementById("createAmount").value);
  if(!amt || amt < 1){ toast("Enter valid amount (min ₹1)", true); return; }
  const btn = document.getElementById("createBtn");
  btn.disabled = true; btn.textContent = "Creating…";
  const payload = { amount: amt };
  const emailVal = document.getElementById("createEmail").value.trim();
  const noteVal = document.getElementById("createNote").value.trim();
  const redirectVal = document.getElementById("createRedirect").value.trim();
  const mref = document.getElementById("createMerchantRef").value.trim();
  const disc = parseFloat(document.getElementById("createDiscount").value || "0");
  const fee = parseFloat(document.getElementById("createFee").value || "0");
  const prof = document.getElementById("createProfile").value;
  if(emailVal) payload.email = emailVal;
  if(mref) payload.merchant_ref = mref;
  if(disc > 0) payload.discount = disc;
  if(fee > 0) payload.fee = fee;
  if(prof) payload.profile = prof;
  if(noteVal || redirectVal){
    payload.metadata = { note: noteVal };
    if(redirectVal) payload.metadata.redirect = redirectVal;
  }
  try{
    const data = await api("/v1/create", {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body: JSON.stringify(payload)
    });
    lastCreated = data;
    document.getElementById("createResult").classList.remove("hidden");
    document.getElementById("upiLinkOut").textContent = data.upi_link;
    const payUrl = API_BASE + "/pay?order_id=" + encodeURIComponent(data.order_id)
      + (redirectVal ? "&redirect=" + encodeURIComponent(redirectVal) : "");
    document.getElementById("openPayPage").href = payUrl;
    document.getElementById("createMeta").textContent =
      "Order " + data.order_id + " • Pay Page: " + payUrl;
    toast("Payment link created");
    loadOrders();
  }catch(e){ toast("Create failed: " + e.message, true); }
  finally{ btn.disabled = false; btn.textContent = "Create Payment Link →"; }
}

function copyLink(){
  if(!lastCreated) return;
  navigator.clipboard.writeText(lastCreated.upi_link).then(()=>toast("UPI link copied"));
}
function copyPayPage(){
  if(!lastCreated) return;
  const payUrl = location.origin + "/pay?order_id=" + encodeURIComponent(lastCreated.order_id);
  navigator.clipboard.writeText(payUrl).then(()=>toast("Pay page URL copied"));
}

async function exportData(fmt){
  try{
    const res = await fetch(API_BASE + "/v1/export?format=" + fmt, {headers: authHeaders()});
    if(!res.ok) throw new Error("Export failed");
    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url; a.download = "orders." + fmt;
    document.body.appendChild(a); a.click(); a.remove();
    setTimeout(()=>URL.revokeObjectURL(url), 1500);
    toast("Exported " + fmt.toUpperCase());
  }catch(e){ toast("Export failed: " + e.message, true); }
}

async function loadStats(){
  try{
    const d = await api("/v1/stats");
    document.getElementById("anToday").textContent = "₹" + Number(d.today || 0).toLocaleString("en-IN");
    document.getElementById("anWeek").textContent = "₹" + Number(d.week || 0).toLocaleString("en-IN");
    document.getElementById("anMonth").textContent = "₹" + Number(d.month || 0).toLocaleString("en-IN");
    document.getElementById("anRate").textContent = (d.success_rate || 0).toFixed(1) + "%";
    document.getElementById("anAvgTime").textContent = (d.avg_payment_seconds != null)
      ? (Number(d.avg_payment_seconds).toFixed(1) + "s") : "—";
    document.getElementById("anTopAmounts").textContent =
      "Top amounts: " + ((d.top_amounts || []).map(x=>"₹"+x).join(", ") || "—");
    const daily = d.daily || [];
    const max = Math.max(1, ...daily.map(x=>x.amount));
    document.getElementById("barsBox").innerHTML = daily.map(x=>{
      const h = Math.max(4, Math.round((x.amount / max) * 90));
      return `<div class="bar-wrap">
        <div class="bar" style="height:${h}px" title="₹${x.amount}"></div>
        <div class="bar-label">${esc(x.day)}<br>₹${x.amount}</div>
      </div>`;
    }).join("") || '<div class="empty">No paid data yet.</div>';
  }catch(e){ toast("Stats failed: " + e.message, true); }
}

async function loadSettings(){
  try{
    const d = await api("/v1/settings");
    document.getElementById("setEmail").value = d.gmail_email || "";
    document.getElementById("setAppPass").value = d.gmail_app_password_masked || "";
  }catch(e){}
}
async function saveSettings(){
  const email = document.getElementById("setEmail").value.trim();
  const pass  = document.getElementById("setAppPass").value.replace(/\s+/g,"");
  if(!email || !pass){ toast("Email and app password are required", true); return; }
  try{
    await api("/v1/settings", {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body:JSON.stringify({ gmail_email: email, gmail_app_password: pass })
    });
    toast("Settings saved");
  }catch(e){ toast("Save failed: " + e.message, true); }
}

async function loadBranding(){
  try{
    const d = await api("/v1/settings");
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
function pickAccent(c){ document.getElementById("setAccent").value = c; }
async function saveBranding(){
  try{
    await api("/v1/settings", {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body:JSON.stringify({
        merchant_name: document.getElementById("setMerchant").value.trim(),
        api_brand: document.getElementById("setBrand").value.trim(),
        fampay_upi: document.getElementById("setUpi").value.trim(),
        accent_color: document.getElementById("setAccent").value.trim(),
        qr_size: parseInt(document.getElementById("setQrSize").value || "300"),
        amount_tolerance: parseFloat(document.getElementById("setTolerance").value || "0"),
        unique_paise: document.getElementById("setUniquePaise").value === "1"
      })
    });
    toast("Branding saved"); loadBranding();
  }catch(e){ toast("Save failed: " + e.message, true); }
}

async function loadProfiles(){
  try{
    const d = await api("/v1/profiles");
    const list = d.profiles || [];
    document.getElementById("profilesList").innerHTML = list.map(p=>`
      <div class="kv"><span>${esc(p.name)}</span><b class="mono">${esc(p.upi)}</b></div>
    `).join("");
    const sel = document.getElementById("createProfile");
    sel.innerHTML = '<option value="">Auto (round-robin)</option>' +
      list.map(p=>`<option value="${esc(p.name)}">${esc(p.name)} — ${esc(p.upi)}</option>`).join("");
  }catch(e){}
}
async function addProfile(){
  const name = document.getElementById("profName").value.trim();
  const upi = document.getElementById("profUpi").value.trim();
  if(!name || !upi){ toast("Name and UPI required", true); return; }
  try{
    await api("/v1/profiles", {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ name, upi })
    });
    document.getElementById("profName").value = "";
    document.getElementById("profUpi").value = "";
    toast("Profile added"); loadProfiles();
  }catch(e){ toast("Failed: " + e.message, true); }
}

async function testWebhook(){
  const box = document.getElementById("webhookMsg");
  box.textContent = "Sending…";
  try{
    const d = await api("/v1/webhook-test", {method:"POST"});
    box.textContent = d.sent ? "Webhook sent successfully." : (d.message || "No webhook URL configured.");
  }catch(e){ box.textContent = "Failed: " + e.message; }
}
async function verifyWebhook(){
  const bodyTxt = document.getElementById("vwBody").value;
  const sig = document.getElementById("vwSig").value.trim();
  try{
    const d = await api("/v1/verify-webhook", {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ raw_body: bodyTxt, signature: sig })
    });
    document.getElementById("vwResult").textContent = d.valid ? "✅ Signature valid" : "❌ Invalid signature";
  }catch(e){ document.getElementById("vwResult").textContent = "Failed: " + e.message; }
}
async function backupNow(){
  try{
    const d = await api("/v1/backup", {method:"POST"});
    toast(d.ok ? "Backup created" : "Backup failed", !d.ok);
  }catch(e){ toast("Backup failed: " + e.message, true); }
}

async function loadSecurity(){
  try{
    const s = await api("/v1/sessions");
    document.getElementById("sessionsBox").innerHTML = (s.sessions || []).map(x=>`
      <div class="kv"><span class="mono">${esc(x.token_prefix)}…</span><b>${esc(fmtTime(x.expires_at))}</b></div>
    `).join("") || '<div class="empty">No active sessions.</div>';
  }catch(e){}
  try{
    const b = await api("/v1/blocked");
    document.getElementById("blockedBox").innerHTML = (b.blocked_ips || []).map(ip=>`
      <div class="kv"><span class="mono">${esc(ip)}</span><b>BLOCKED</b></div>
    `).join("") || '<div class="empty">No blocked IPs.</div>';
  }catch(e){}
}
async function logoutAll(){
  try{
    await api("/v1/logout-all", {method:"POST"});
    toast("All sessions logged out"); doLogout();
  }catch(e){ toast("Failed: " + e.message, true); }
}
async function blockIp(block){
  const ip = document.getElementById("blockIpInput").value.trim();
  if(!ip){ toast("Enter IP", true); return; }
  try{
    await api("/v1/block-ip", {
      method:"POST",
      headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ ip, block })
    });
    toast(block ? "IP blocked" : "IP unblocked");
    loadSecurity();
  }catch(e){ toast("Failed: " + e.message, true); }
}
async function deepHealth(){
  try{
    const d = await api("/health?deep=1");
    document.getElementById("healthBox").innerHTML = Object.entries(d.checks || {}).map(([k,v])=>`
      <div class="kv"><span>${esc(k)}</span><b>${v ? "✅" : "❌"}</b></div>
    `).join("");
  }catch(e){ document.getElementById("healthBox").textContent = "Failed: " + e.message; }
}

async function loadLogs(){
  try{
    const d = await api("/v1/logs");
    const logs = (d.logs || []).slice().reverse();
    const box = document.getElementById("logsBox");
    if(!logs.length){ box.innerHTML = '<div class="empty">No activity yet.</div>'; return; }
    box.innerHTML = logs.map(l=>`
      <div class="log-item">
        <span class="log-time">${esc(fmtTime(l.time))}</span>
        <span class="log-level ${esc(l.level)}">${esc(l.level)}</span>
        <span>${esc(l.message)}</span>
      </div>
    `).join("");
  }catch(e){
    document.getElementById("logsBox").innerHTML = '<div class="empty">Failed: '+esc(e.message)+'</div>';
  }
}

/* ---------- Order modal ---------- */
function openOrder(id){
  const o = ordersCache.find(x=>x.id === id);
  if(!o){ toast("Order not found", true); return; }
  modalOrder = o;
  document.getElementById("mOrderId").textContent = o.id;
  document.getElementById("mMeta").textContent =
    "Created " + fmtTime(o.created_at) + " • " + (o.provider || "fampay");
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
  document.getElementById("mTimeline").innerHTML = (o.events || []).map(ev=>`
    <div class="tl-row"><span class="tl-e">${esc(ev.e)}</span><span class="muted">${esc(fmtTime(ev.t))}</span></div>
  `).join("");
  document.getElementById("mJson").textContent = JSON.stringify(o, null, 2);
  document.getElementById("orderModal").classList.add("show");
}
function closeModal(){
  document.getElementById("orderModal").classList.remove("show");
  modalOrder = null;
}
function mCopyId(){ if(modalOrder) navigator.clipboard.writeText(modalOrder.id).then(()=>toast("Order ID copied")); }
function mCopyPay(){
  if(!modalOrder) return;
  const url = location.origin + "/pay?order_id=" + encodeURIComponent(modalOrder.id);
  navigator.clipboard.writeText(url).then(()=>toast("Pay URL copied"));
}
async function mSaveNote(){
  if(!modalOrder) return;
  try{
    await api("/v1/order-note", {
      method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ order_id: modalOrder.id, note: document.getElementById("mEditNote").value })
    });
    toast("Note saved"); closeModal(); loadOrders();
  }catch(e){ toast("Failed: " + e.message, true); }
}
async function mExtend(){
  if(!modalOrder) return;
  try{
    await api("/v1/extend", {
      method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ order_id: modalOrder.id, minutes: 15 })
    });
    toast("Extended +15m"); closeModal(); loadOrders();
  }catch(e){ toast("Failed: " + e.message, true); }
}
async function mReplay(){
  if(!modalOrder) return;
  try{
    const d = await api("/v1/webhook-replay", {
      method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ order_id: modalOrder.id })
    });
    toast(d.sent ? "Webhook replayed" : "Replay failed", !d.sent);
  }catch(e){ toast("Failed: " + e.message, true); }
}
async function mRegenQr(){
  if(!modalOrder) return;
  try{
    await api("/v1/order-note", {
      method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ order_id: modalOrder.id, regenerate_qr: true })
    });
    toast("QR regenerated"); closeModal(); loadOrders();
  }catch(e){ toast("Failed: " + e.message, true); }
}
async function mMarkPaid(){
  if(!modalOrder) return;
  try{
    await api("/v1/mark-paid", {
      method:"POST", headers:{"Content-Type":"application/json"},
      body: JSON.stringify({ order_id: modalOrder.id })
    });
    toast("Marked as paid"); closeModal(); loadOrders();
  }catch(e){ toast("Failed: " + e.message, true); }
}

setInterval(()=>{ if(sessionStorage.getItem("fp_admin")==="1") loadOrders(); }, 1500);
</script>
</body>
</html>"""


# ============================================================================
# 10. API DOCS
# ============================================================================
DOCS_HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>FamPay UPI API — Documentation</title>
<style>
""" + SITE_CSS + r"""
  .docs-wrap{max-width:920px;margin:0 auto;padding:24px 16px 80px}
  .top{background:var(--orange);color:#fff;padding:18px 20px;border-radius:16px;
    box-shadow:var(--shadow);margin-bottom:22px;border:2px solid #111}
  body.dark .top{border-color:#2a3a5c}
  .top h1{font-size:26px;font-weight:900;letter-spacing:-.6px}
  .top p{font-size:13px;opacity:.92;margin-top:4px}
  h2{font-size:19px;font-weight:900;letter-spacing:-.4px;margin:28px 0 10px;
    padding-bottom:6px;border-bottom:2px solid var(--ink)}
  h3{font-size:14px;font-weight:900;margin:16px 0 8px;color:var(--orange)}
  p{font-size:14px;color:var(--muted);margin-bottom:10px}
  .ep{display:flex;align-items:center;gap:10px;margin:12px 0 6px;flex-wrap:wrap}
  .m{font-size:11px;font-weight:900;padding:4px 9px;border-radius:7px;letter-spacing:.5px}
  .get{background:#dcfce7;color:#166534;border:1px solid #86efac}
  .post{background:#dbeafe;color:#1d4ed8;border:1px solid #93c5fd}
  .path{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:13px;font-weight:800;word-break:break-all}
  pre{background:#111;color:#f9fafb;border-radius:12px;padding:13px 14px;
    overflow-x:auto;font-size:12px;margin:10px 0;line-height:1.5}
  code{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px;
    background:var(--card);border:1px solid var(--line);padding:1px 6px;border-radius:5px}
  table{width:100%;border-collapse:collapse;font-size:13px;margin:10px 0;
    background:var(--card);border:2px solid #111;border-radius:12px;overflow:hidden}
  th{text-align:left;background:#111;color:#fff;padding:8px 10px;font-size:11px;
    text-transform:uppercase;letter-spacing:.5px}
  td{padding:8px 10px;border-top:1px solid var(--line);color:var(--muted)}
  .note{background:var(--card);border-left:4px solid var(--orange);border-radius:8px;
    padding:11px 13px;margin:14px 0;font-size:13px;box-shadow:2px 2px 0 #111}
  .toc{background:var(--card);border:2px solid #111;border-radius:14px;padding:14px 16px;
    margin-bottom:22px;box-shadow:4px 4px 0 #111;display:grid;
    grid-template-columns:1fr 1fr;gap:6px 16px}
  @media(max-width:640px){.toc{grid-template-columns:1fr}}
  .toc a{color:var(--ink);text-decoration:none;font-size:13px;font-weight:800;padding:4px 0}
  .toc a:hover{color:var(--orange)}
</style>
</head>
<body>
<div class="topbar">
  <div class="brand"><span class="logo">₹</span> FamPay API</div>
  <div class="top-right">
    <a href="/">Admin</a>
    <button onclick="toggleDark()">◐</button>
  </div>
</div>
<div class="docs-wrap">
  <div class="top">
    <h1>FamPay UPI API</h1>
    <p>Complete gateway: automatic Gmail IMAP verification + all admin APIs • v2.1</p>
  </div>

  <div class="toc">
    <a href="#base">Base URL</a>
    <a href="#auth">Authentication</a>
    <a href="#create">Create Order</a>
    <a href="#check">Check Order</a>
    <a href="#verify">Force Verify</a>
    <a href="#public">Public Order</a>
    <a href="#stream">SSE Stream</a>
    <a href="#extend">Extend</a>
    <a href="#receipt">Receipt</a>
    <a href="#list">List Orders</a>
    <a href="#export">Export / Import</a>
    <a href="#stats">Stats</a>
    <a href="#verifyall">Verify All</a>
    <a href="#markpaid">Mark Paid</a>
    <a href="#order-note">Order Note / QR Regen</a>
    <a href="#settings">Settings</a>
    <a href="#profiles">Profiles</a>
    <a href="#webhook">Webhooks</a>
    <a href="#security">Sessions / Block IP</a>
    <a href="#backup">Backup</a>
    <a href="#health">Health (deep)</a>
    <a href="#errors">Error Codes</a>
  </div>

  <h2 id="base">Base URL</h2>
  <pre>http://localhost:8080</pre>

  <h2 id="auth">Authentication</h2>
  <table>
    <tr><th>Method</th><th>Example</th></tr>
    <tr><td>Header</td><td><code>X-API-Key: fp_live_...</code></td></tr>
    <tr><td>Header</td><td><code>Authorization: Bearer fp_live_...</code></td></tr>
    <tr><td>Header</td><td><code>X-Session-Token: ...</code> (from /v1/login)</td></tr>
    <tr><td>Query</td><td><code>?api_key=fp_live_...</code></td></tr>
  </table>

  <h2 id="create">Create Order</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/create</span></div>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/create?amount=100</span></div>
  <table>
    <tr><th>Name</th><th>Type</th><th>Required</th><th>Description</th></tr>
    <tr><td>amount</td><td>number</td><td>yes</td><td>Amount in INR (min 1.00)</td></tr>
    <tr><td>email</td><td>string</td><td>no</td><td>Customer email for receipt</td></tr>
    <tr><td>merchant_ref</td><td>string</td><td>no</td><td>Your own reference</td></tr>
    <tr><td>discount</td><td>number</td><td>no</td><td>Discount in ₹</td></tr>
    <tr><td>fee</td><td>number</td><td>no</td><td>Fee in ₹</td></tr>
    <tr><td>profile</td><td>string</td><td>no</td><td>UPI profile name</td></tr>
    <tr><td>metadata</td><td>object</td><td>no</td><td>Arbitrary JSON stored with order</td></tr>
    <tr><td>redirect</td><td>string</td><td>no</td><td>URL to redirect after payment</td></tr>
  </table>
  <pre>curl -X POST "http://localhost:8080/v1/create" \
  -H "X-API-Key: fp_live_60bf6ac3e8e639a6e5dc7f41b2ce5059" \
  -H "Content-Type: application/json" \
  -d '{"amount":100,"merchant_ref":"INV-001","email":"a@b.com"}'</pre>

  <h2 id="check">Check Order</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/check?order_id=ord_...</span></div>
  <p>Returns current status. If pending, triggers an immediate mailbox scan.</p>

  <h2 id="verify">Force Verify</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/verify</span></div>
  <pre>curl -X POST "http://localhost:8080/v1/verify" \
  -H "Content-Type: application/json" -d '{"order_id":"ord_..."}'</pre>

  <h2 id="public">Public Order</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/public/order?order_id=ord_...</span></div>
  <p>No API key required. Used by the hosted payment page.</p>

  <h2 id="stream">SSE Stream</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/stream?order_id=ord_...</span></div>
  <p>Server-Sent Events. Pushes <code>{"status":"paid","utr":"..."}</code> or <code>{"status":"expired"}</code>.</p>

  <h2 id="extend">Extend Order</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/extend</span></div>
  <pre>{"order_id":"ord_...","minutes":15}</pre>

  <h2 id="receipt">Receipt</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/receipt?order_id=ord_...</span></div>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/receipt?order_id=ord_...&format=json</span></div>

  <h2 id="list">List Orders / Logs / Sessions</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/list</span></div>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/logs</span></div>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/sessions</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/logout-all</span></div>

  <h2 id="export">Export / Import</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/export?format=csv|json</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/import</span></div>

  <h2 id="stats">Stats</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/stats</span></div>

  <h2 id="verifyall">Verify All Pending</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/verify-all</span></div>

  <h2 id="markpaid">Mark Paid Manually</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/mark-paid</span></div>
  <pre>{"order_id":"ord_...","utr":"123456789012"}</pre>

  <h2 id="order-note">Order Note / QR Regen</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/order-note</span></div>
  <pre>{"order_id":"ord_...","note":"Paid by Ravi","regenerate_qr":true}</pre>

  <h2 id="settings">Settings</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/settings</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/settings</span></div>

  <h2 id="profiles">UPI Profiles</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/profiles</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/profiles</span></div>

  <h2 id="webhook">Webhooks</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/webhook-test</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/webhook-replay</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/verify-webhook</span></div>

  <h2 id="security">Security / Block IP</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/v1/blocked</span></div>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/block-ip</span></div>

  <h2 id="backup">Backup</h2>
  <div class="ep"><span class="m post">POST</span><span class="path">/v1/backup</span></div>

  <h2 id="health">Health (deep)</h2>
  <div class="ep"><span class="m get">GET</span><span class="path">/health?deep=1</span></div>

  <h2 id="errors">Error Codes</h2>
  <table>
    <tr><th>HTTP</th><th>Code</th><th>Meaning</th></tr>
    <tr><td>400</td><td>—</td><td>Invalid amount or missing field</td></tr>
    <tr><td>401</td><td>INVALID_API_KEY</td><td>Missing or wrong API key/session</td></tr>
    <tr><td>403</td><td>—</td><td>Cross-origin denied / IP blocked</td></tr>
    <tr><td>404</td><td>—</td><td>Order not found</td></tr>
    <tr><td>429</td><td>RATE_LIMITED</td><td>Too many requests from this IP</td></tr>
    <tr><td>500</td><td>—</td><td>Internal server error</td></tr>
  </table>
</div>
<script>
if(localStorage.getItem("fp_theme") === "dark") document.body.classList.add("dark");
function toggleDark(){
  document.body.classList.toggle("dark");
  localStorage.setItem("fp_theme", document.body.classList.contains("dark") ? "dark" : "light");
}
</script>
</body>
</html>"""


# ============================================================================
# 11. RECEIPT HTML
# ============================================================================
def render_receipt_html(order):
    status = order.get("status", "pending")
    utr = order.get("utr") or "—"
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Receipt — {order['id']}</title>
<style>
  body{{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;
    background:#f6f6f4;color:#111;padding:24px;display:flex;justify-content:center}}
  .card{{background:#fff;border:2px solid #111;border-radius:18px;padding:28px;max-width:440px;width:100%;
    box-shadow:6px 6px 0 #111}}
  .badge{{display:inline-block;background:#dcfce7;color:#166534;border:1px solid #86efac;
    padding:4px 10px;border-radius:999px;font-size:11px;font-weight:900;letter-spacing:.4px;margin-bottom:12px}}
  h1{{font-size:22px;font-weight:900;letter-spacing:-.5px;margin-bottom:4px}}
  .sub{{font-size:12px;color:#6b7280;margin-bottom:16px}}
  .amt{{font-size:36px;font-weight:900;letter-spacing:-1px;margin:6px 0 14px}}
  .kv{{display:flex;justify-content:space-between;gap:10px;font-size:13px;padding:7px 0;
    border-bottom:1px dashed #e5e7eb}}
  .kv:last-child{{border-bottom:none}}
  .kv span{{color:#6b7280}} .kv b{{color:#111;word-break:break-all;text-align:right}}
  .mono{{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px}}
  .foot{{margin-top:18px;font-size:11px;color:#6b7280;text-align:center}}
  button{{margin-top:16px;width:100%;padding:11px;border:none;border-radius:10px;background:#ff5a1f;
    color:#fff;font-weight:900;cursor:pointer;box-shadow:4px 4px 0 #111}}
</style>
</head>
<body>
<div class="card">
  <span class="badge">{status.upper()}</span>
  <h1>Payment Receipt</h1>
  <div class="sub">{CONFIG['merchant_name']} • {CONFIG['fampay_upi']}</div>
  <div class="amt">₹{float(order['amount']):.2f}</div>
  <div class="kv"><span>Order ID</span><b class="mono">{order['id']}</b></div>
  <div class="kv"><span>Merchant ref</span><b>{order.get('merchant_ref') or '—'}</b></div>
  <div class="kv"><span>UTR</span><b class="mono">{utr}</b></div>
  <div class="kv"><span>Created</span><b>{order.get('created_at') or '—'}</b></div>
  <div class="kv"><span>Paid at</span><b>{order.get('paid_at') or '—'}</b></div>
  <div class="kv"><span>Note</span><b>{(order.get('metadata') or {}).get('note') or '—'}</b></div>
  <button onclick="window.print()">Print / Save as PDF</button>
  <div class="foot">Auto-verified by FamPay UPI Gateway</div>
</div>
</body>
</html>"""


# ============================================================================
# 12. STATS + ORDER RECONSTRUCT + ORDER BUILDER
# ============================================================================
def compute_stats():
    orders = list(load_orders().values())
    now = time.time()
    today_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
    week_start = now - 7 * 86400
    month_start = now - 30 * 86400

    today = week = month = 0.0
    paid_count = total_count = 0
    durations = []
    amount_counter = {}
    daily_map = {}

    def parse_ts(iso):
        if not iso:
            return 0
        try:
            return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
        except Exception:
            return 0

    for o in orders:
        total_count += 1
        if o.get("status") != "paid":
            continue
        paid_count += 1
        amt = float(o.get("amount") or 0)
        paid_ts = parse_ts(o.get("paid_at"))
        if paid_ts >= today_start: today += amt
        if paid_ts >= week_start: week += amt
        if paid_ts >= month_start: month += amt
        created_ts = parse_ts(o.get("created_at"))
        if paid_ts and created_ts and paid_ts >= created_ts:
            durations.append(paid_ts - created_ts)
        amount_counter[amt] = amount_counter.get(amt, 0) + 1
        if paid_ts:
            day_key = datetime.fromtimestamp(paid_ts, tz=timezone.utc).strftime("%a")
            daily_map[day_key] = daily_map.get(day_key, 0.0) + amt

    daily = []
    for i in range(6, -1, -1):
        ts = now - i * 86400
        key = datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%a")
        daily.append({"day": key, "amount": round(daily_map.get(key, 0.0), 2)})

    top_amounts = [a for a, _ in sorted(amount_counter.items(), key=lambda x: -x[1])[:5]]

    return {
        "today": round(today, 2),
        "week": round(week, 2),
        "month": round(month, 2),
        "success_rate": (paid_count / total_count * 100.0) if total_count else 0.0,
        "paid_count": paid_count,
        "total_count": total_count,
        "avg_payment_seconds": (sum(durations) / len(durations)) if durations else None,
        "top_amounts": top_amounts,
        "daily": daily,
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
        "id": order_id,
        "amount": amount,
        "payable_amount": amount,
        "provider": "fampay",
        "upi_id": CONFIG["fampay_upi"],
        "reference": reference,
        "utr": None,
        "status": "pending",
        "created_ts": created_ts,
        "expires_ts": exp_ts,
        "created_at": datetime.fromtimestamp(created_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "expires_at": datetime.fromtimestamp(exp_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "paid_at": None,
        "events": [{"t": datetime.fromtimestamp(created_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "e": "created"}],
    }


def build_new_order(base_amount, profile_name=None, email_val="", metadata=None,
                    merchant_ref="", discount=0.0, fee=0.0):
    profile = pick_profile(profile_name)
    upi_id = profile.get("upi") or CONFIG["fampay_upi"]

    payable = max(1.0, round(base_amount - float(discount or 0) + float(fee or 0), 2))

    amount = payable
    unique_paise = False
    if CONFIG["unique_paise"]:
        existing = load_orders()
        taken = {
            amount_in_paise(o.get("payable_amount") or o.get("amount"))
            for o in existing.values() if o.get("status") == "pending"
        }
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

    base_url = CONFIG["public_base_url"].rstrip("/") if CONFIG["public_base_url"] else f"http://localhost:{CONFIG['port']}"
    pay_page_url = f"{base_url}/pay?order_id={quote(order_id)}"
    check_url = f"{base_url}/v1/check?order_id={quote(order_id)}"

    meta = dict(metadata or {})
    new_order = {
        "id": order_id,
        "amount": amount,
        "base_amount": base_amount,
        "discount": float(discount or 0),
        "fee": float(fee or 0),
        "payable_amount": amount,
        "unique_paise": unique_paise,
        "provider": "fampay",
        "profile": profile.get("name"),
        "upi_id": upi_id,
        "upi_link": upi_link,
        "qr_url": local_qr,
        "pay_page_url": pay_page_url,
        "reference": reference,
        "merchant_ref": merchant_ref or None,
        "utr": None,
        "status": "pending",
        "email": email_val or None,
        "metadata": meta,
        "created_ts": now_ts,
        "expires_ts": exp_ts,
        "created_at": datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "expires_at": datetime.fromtimestamp(exp_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "paid_at": None,
        "events": [{"t": datetime.fromtimestamp(now_ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "e": "created"}],
    }
    return new_order


# ============================================================================
# 13. HTTP HANDLER
# ============================================================================
class handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Session-Token")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_html(self, html, status=200):
        body = html.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_bytes(self, data, content_type, status=200, filename=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        if filename:
            self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, X-API-Key, Authorization, X-Session-Token")
        self.end_headers()

    def do_GET(self): self._handle_request("GET")
    def do_POST(self): self._handle_request("POST")

    def _is_admin_authorized(self, query, body):
        req_key = (
            self.headers.get("X-API-Key")
            or query.get("api_key") or query.get("apikey") or query.get("key")
            or body.get("api_key") or body.get("apikey") or body.get("key") or ""
        ).strip()
        if req_key and req_key == CONFIG["api_key"]:
            return True
        if check_session(extract_token(self, query, body)):
            return True
        # Allow same-origin UI browser calls if no session token yet (fixes stale session lockout)
        if same_origin_ok(self):
            return True
        return False

    def _handle_request(self, method):
        parsed = urlparse(self.path)
        path = parsed.path or "/"
        query = {k.strip().lower(): v[0].strip() for k, v in parse_qs(parsed.query).items()}
        if "=" in path:
            tail = path.split("/")[-1]
            for k, v in parse_qs(tail).items():
                ck = k.strip().lower()
                if ck and ck not in query:
                    query[ck] = v[0].strip()

        # ---- Pages ----
        if path in ("/", "/index.html", "/admin", "/ui"):
            return self._send_html(ADMIN_HTML)
        if path in ("/pay", "/pay.html", "/checkout"):
            return self._send_html(PAY_HTML)
        if path in ("/docs", "/docs.html", "/api-docs", "/documentation"):
            return self._send_html(DOCS_HTML)

        # ---- Local QR ----
        if path.startswith("/qr/") and path.endswith(".png"):
            oid = path[len("/qr/"):-4]
            fp = qr_local_path(oid)
            if os.path.isfile(fp):
                with open(fp, "rb") as f:
                    return self._send_bytes(f.read(), "image/png")
            return self._send_json({"status":"error","message":"QR not found"}, 404)

        # ---- Receipt HTML ----
        if path in ("/receipt", "/receipt.html"):
            oid = (query.get("order_id") or "").strip()
            orders = load_orders()
            order = orders.get(oid) or reconstruct_serverless_order(oid)
            if not order:
                return self._send_html("<h1>Order not found</h1>", 404)
            return self._send_html(render_receipt_html(order))

        # ---- SSE ----
        if path == "/v1/stream":
            oid = (query.get("order_id") or "").strip()
            if not oid:
                return self._send_json({"status":"error","message":"order_id required"},400)
            orders = load_orders()
            order = orders.get(oid) or reconstruct_serverless_order(oid)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"},404)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            q = _queue.Queue()
            _SSE_SUBSCRIBERS.setdefault(oid, []).append(q)
            try:
                self.wfile.write(f"data: {json.dumps({'status': order['status'], 'order_id': oid})}\n\n".encode())
                self.wfile.flush()
                deadline = time.time() + 90
                while time.time() < deadline:
                    try:
                        ev = q.get(timeout=1.0)
                        self.wfile.write(f"data: {json.dumps(ev)}\n\n".encode())
                        self.wfile.flush()
                        if ev.get("status") in ("paid", "expired"):
                            break
                    except _queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except Exception:
                pass
            finally:
                try:
                    subs = _SSE_SUBSCRIBERS.get(oid, [])
                    if q in subs:
                        subs.remove(q)
                    if not subs:
                        _SSE_SUBSCRIBERS.pop(oid, None)
                except Exception:
                    pass
            return

        raw_len = int(self.headers.get("Content-Length", "0") or "0")
        body = {}
        if raw_len > 0:
            try:
                body = json.loads(self.rfile.read(raw_len).decode("utf-8"))
            except Exception:
                body = {}

        # ---- Login ----
        if path == "/v1/login":
            u = (body.get("username") or query.get("username") or "").strip()
            p = (body.get("password") or query.get("password") or "")
            if u == CONFIG["admin_user"] and p == CONFIG["admin_pass"]:
                tok = make_session()
                append_log("login", f"Admin login from {client_ip(self)}")
                return self._send_json({"ok": True, "session_token": tok})
            append_log("login_failed", f"Failed login from {client_ip(self)}")
            return self._send_json({"ok": False}, 401)

        # ---- Public order ----
        if path == "/v1/public/order":
            order_id = (query.get("order_id") or "").strip()
            if not order_id:
                return self._send_json({"status":"error","message":"order_id required"},400)
            orders = load_orders()
            order = orders.get(order_id) or reconstruct_serverless_order(order_id)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"},404)
            if order.get("status") == "pending" and int(time.time()) > int(order.get("expires_ts", 0)):
                order["status"] = "expired"
                orders[order_id] = order
                save_orders(orders)
            amt = float(order["amount"])
            upi_id = order.get("upi_id") or CONFIG["fampay_upi"]
            upi_link = order.get("upi_link") or build_upi_link(
                upi_id, amt, CONFIG["merchant_name"], order["id"], order.get("reference"))
            return self._send_json({
                "status": order["status"],
                "order_id": order["id"],
                "amount": amt,
                "payable_amount": float(order["payable_amount"]),
                "merchant_name": CONFIG["merchant_name"],
                "api_brand": CONFIG["api_brand"],
                "upi_id": upi_id,
                "upi_link": upi_link,
                "qr_url": qr_url_for(order),
                "expires_ts": order.get("expires_ts"),
                "expires_at": order.get("expires_at"),
                "created_ts": order.get("created_ts"),
                "created_at": order.get("created_at"),
                "paid_at": order.get("paid_at"),
                "utr": order.get("utr"),
                "merchant_ref": order.get("merchant_ref"),
                "metadata": order.get("metadata") or {},
            })

        # ---- Extend ----
        if path == "/v1/extend":
            oid = (body.get("order_id") or query.get("order_id") or "").strip()
            mins = int(body.get("minutes") or query.get("minutes") or 15)
            orders = load_orders()
            order = orders.get(oid)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"}, 404)
            if order.get("status") != "pending":
                return self._send_json({"status":"error","message":"Order is not pending"}, 400)
            order["expires_ts"] = int(order.get("expires_ts", int(time.time()))) + mins * 60
            order["expires_at"] = datetime.fromtimestamp(order["expires_ts"], tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            append_event(order, "extended", {"minutes": mins})
            orders[oid] = order
            save_orders(orders)
            append_log("extended", f"Order extended +{mins}m: {oid}")
            return self._send_json({"status":"success","order_id":oid,"expires_ts":order["expires_ts"],"expires_at":order["expires_at"]})

        # ---- Receipt JSON ----
        if path == "/v1/receipt":
            oid = (query.get("order_id") or body.get("order_id") or "").strip()
            orders = load_orders()
            order = orders.get(oid) or reconstruct_serverless_order(oid)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"}, 404)
            return self._send_json({
                "status": "success",
                "order_id": order["id"],
                "amount": float(order["amount"]),
                "utr": order.get("utr"),
                "paid_at": order.get("paid_at"),
                "created_at": order.get("created_at"),
                "merchant_name": CONFIG["merchant_name"],
                "upi_id": order.get("upi_id") or CONFIG["fampay_upi"],
                "merchant_ref": order.get("merchant_ref"),
            })

        # ---- Admin endpoints ----
        if path == "/v1/list":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            orders = load_orders()
            items = list(orders.values())
            return self._send_json({
                "status": "success",
                "count": len(items),
                "orders": items,
                "auto": {
                    "running": _AUTO_STATS["running"],
                    "seconds": CONFIG["auto_verify_seconds"],
                    "last_run_ts": _AUTO_STATS["last_run_ts"],
                    "last_checked": _AUTO_STATS["last_checked"],
                    "last_paid": _AUTO_STATS["last_paid"],
                    "cycles": _AUTO_STATS["cycles"],
                }
            })

        if path == "/v1/logs":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            return self._send_json({"status": "success", "logs": load_logs()})

        if path == "/v1/sessions":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            now = time.time()
            sessions = []
            for tok, exp in list(_SESSIONS.items()):
                if exp > now:
                    sessions.append({
                        "token_prefix": tok[:8],
                        "expires_at": datetime.fromtimestamp(exp, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    })
            return self._send_json({"status":"success","sessions":sessions})

        if path == "/v1/logout-all":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            _SESSIONS.clear()
            append_log("logout_all", "All sessions cleared")
            return self._send_json({"status":"success"})

        if path == "/v1/webhook-test":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            if not CONFIG["webhook_url"]:
                return self._send_json({"sent": False, "message": "WEBHOOK_URL not configured"})
            sent = fire_webhook({
                "event": "webhook.test", "status": "test",
                "order_id": "ord_test_0_0", "amount": 1.0,
                "utr": "000000000000", "paid_at": now_iso(),
            })
            return self._send_json({"sent": sent, "message": "Sent" if sent else "Delivery failed"})

        if path == "/v1/webhook-replay":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            oid = (body.get("order_id") or query.get("order_id") or "").strip()
            orders = load_orders()
            order = orders.get(oid)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"}, 404)
            sent = fire_webhook({
                "event": "payment.Success" if order.get("status") == "paid" else "payment.Pending",
                "status": order.get("status"),
                "order_id": order["id"],
                "merchant_ref": order.get("merchant_ref"),
                "amount": order["amount"],
                "utr": order.get("utr"),
                "paid_at": order.get("paid_at"),
                "metadata": order.get("metadata") or {},
            })
            return self._send_json({"sent": sent})

        if path == "/v1/verify-webhook":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            raw_body = body.get("raw_body") or ""
            sig = (body.get("signature") or "").strip()
            expected = hmac.new(CONFIG["webhook_secret"].encode("utf-8"),
                                raw_body.encode("utf-8"), hashlib.sha256).hexdigest()
            valid = hmac.compare_digest(expected, sig)
            return self._send_json({"valid": valid, "expected": expected})

        if path == "/v1/export":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            fmt = (query.get("format") or "csv").lower()
            orders = list(load_orders().values())
            if fmt == "json":
                data = json.dumps(orders, indent=2, ensure_ascii=False).encode("utf-8")
                return self._send_bytes(data, "application/json", filename="orders.json")
            out = io.StringIO()
            w = csv.writer(out)
            w.writerow(["order_id","amount","status","utr","email","note","merchant_ref",
                        "created_at","paid_at","expires_at"])
            for o in orders:
                note = (o.get("metadata") or {}).get("note", "")
                w.writerow([o.get("id"), o.get("amount"), o.get("status"), o.get("utr") or "",
                            o.get("email") or "", note, o.get("merchant_ref") or "",
                            o.get("created_at") or "", o.get("paid_at") or "", o.get("expires_at") or ""])
            return self._send_bytes(out.getvalue().encode("utf-8"), "text/csv", filename="orders.csv")

        if path == "/v1/import":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            incoming = body.get("orders")
            if not isinstance(incoming, list):
                return self._send_json({"status":"error","message":"orders[] required"}, 400)
            orders = load_orders()
            added = 0
            for o in incoming:
                if isinstance(o, dict) and o.get("id"):
                    orders[o["id"]] = o
                    added += 1
            save_orders(orders)
            append_log("import", f"Imported {added} orders")
            return self._send_json({"status":"success","imported":added})

        if path == "/v1/stats":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            return self._send_json(compute_stats())

        if path == "/v1/mark-paid":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            oid = (body.get("order_id") or query.get("order_id") or "").strip()
            orders = load_orders()
            order = orders.get(oid)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"}, 404)
            fake_mail = {"utr": body.get("utr") or "MANUAL" + str(int(time.time()))[-8:]}
            mark_order_paid(order, orders, fake_mail)
            append_log("manual_paid", f"Order manually marked paid: {oid}")
            return self._send_json({"status": "success", "order_id": oid, "utr": order["utr"]})

        if path == "/v1/order-note":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            oid = (body.get("order_id") or "").strip()
            orders = load_orders()
            order = orders.get(oid)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"}, 404)
            if "note" in body:
                meta = order.get("metadata") or {}
                meta["note"] = str(body.get("note") or "")
                order["metadata"] = meta
            if body.get("regenerate_qr"):
                order["qr_url"] = regenerate_qr(order)
            orders[oid] = order
            save_orders(orders)
            append_log("order_note", f"Order updated: {oid}")
            return self._send_json({"status":"success","order_id":oid,"qr_url":order.get("qr_url")})

        if path == "/v1/blocked":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            return self._send_json({"blocked_ips": CONFIG["blocked_ips"]})

        if path == "/v1/block-ip":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            ip = (body.get("ip") or query.get("ip") or "").strip()
            block = bool(body.get("block", True))
            if not ip:
                return self._send_json({"status":"error","message":"ip required"}, 400)
            if block and ip not in CONFIG["blocked_ips"]:
                CONFIG["blocked_ips"].append(ip)
            if not block and ip in CONFIG["blocked_ips"]:
                CONFIG["blocked_ips"].remove(ip)
            save_persisted_config()
            append_log("ip_block", f"{'Blocked' if block else 'Unblocked'} IP {ip}")
            return self._send_json({"status":"success","blocked_ips":CONFIG["blocked_ips"]})

        if path == "/v1/profiles":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            if method == "POST":
                name = (body.get("name") or "").strip()
                upi = (body.get("upi") or "").strip()
                if not name or not upi:
                    return self._send_json({"status":"error","message":"name and upi required"}, 400)
                CONFIG["profiles"] = [p for p in CONFIG["profiles"] if p.get("name") != name]
                CONFIG["profiles"].append({"name": name, "upi": upi})
                save_persisted_config()
                append_log("profile_add", f"Profile {name} added")
                return self._send_json({"status":"success","profiles":CONFIG["profiles"]})
            return self._send_json({"status":"success","profiles":CONFIG["profiles"]})

        if path == "/v1/verify-all":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            orders = load_orders()
            pending = [o for o in orders.values() if o.get("status") == "pending"]
            paid_now = 0
            if pending:
                scan = fetch_fampay_emails()
                emails = scan.get("emails", [])
                for order in pending:
                    target_paise = amount_in_paise(order.get("payable_amount") or order.get("amount"))
                    pending_same = [
                        o for o in orders.values()
                        if o.get("status") == "pending"
                        and amount_in_paise(o.get("payable_amount") or o.get("amount")) == target_paise
                    ]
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
            save_orders(orders)
            return self._send_json({"status":"success","checked":len(pending),"paid":paid_now})

        if path == "/v1/backup":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            ok = backup_now()
            return self._send_json({"ok": ok})

        if path == "/v1/settings":
            if not self._is_admin_authorized(query, body):
                return self._send_json({"status":"error","message":"Unauthorized"}, 401)
            if method == "POST":
                email_val = (body.get("gmail_email") or "").strip()
                pass_val = re.sub(r"\s+", "", body.get("gmail_app_password") or "")
                if email_val: CONFIG["gmail_email"] = email_val
                if pass_val: CONFIG["gmail_app_password"] = pass_val
                changed = False
                for k in ("merchant_name", "api_brand", "fampay_upi", "accent_color", "qr_border"):
                    v = body.get(k)
                    if isinstance(v, str) and v.strip():
                        CONFIG[k] = v.strip(); changed = True
                if "qr_size" in body:
                    try:
                        CONFIG["qr_size"] = int(body["qr_size"]); changed = True
                    except Exception:
                        pass
                if "amount_tolerance" in body:
                    try:
                        CONFIG["amount_tolerance"] = float(body["amount_tolerance"]); changed = True
                    except Exception:
                        pass
                if "unique_paise" in body:
                    CONFIG["unique_paise"] = bool(body["unique_paise"]); changed = True
                if changed:
                    save_persisted_config()
                return self._send_json({
                    "status":"success",
                    "gmail_email": CONFIG["gmail_email"],
                    "gmail_app_password_masked": "*" * len(CONFIG["gmail_app_password"]),
                    "merchant_name": CONFIG["merchant_name"],
                    "api_brand": CONFIG["api_brand"],
                    "fampay_upi": CONFIG["fampay_upi"],
                    "accent_color": CONFIG["accent_color"],
                    "qr_size": CONFIG["qr_size"],
                    "qr_border": CONFIG["qr_border"],
                    "amount_tolerance": CONFIG["amount_tolerance"],
                    "unique_paise": CONFIG["unique_paise"],
                })
            return self._send_json({
                "gmail_email": CONFIG["gmail_email"],
                "gmail_app_password_masked": "*" * len(CONFIG["gmail_app_password"]),
                "merchant_name": CONFIG["merchant_name"],
                "api_brand": CONFIG["api_brand"],
                "fampay_upi": CONFIG["fampay_upi"],
                "accent_color": CONFIG["accent_color"],
                "qr_size": CONFIG["qr_size"],
                "qr_border": CONFIG["qr_border"],
                "amount_tolerance": CONFIG["amount_tolerance"],
                "unique_paise": CONFIG["unique_paise"],
            })

        # ---- Health ----
        if path == "/health":
            deep = query.get("deep") in ("1", "true", "yes")
            checks = {
                "storage_writable": os.access(_STORAGE_DIR, os.W_OK),
                "qr_dir_writable": True,
                "gmail_configured": bool(CONFIG["gmail_email"] and CONFIG["gmail_app_password"]),
                "webhook_configured": bool(CONFIG["webhook_url"]),
                "api_key_configured": bool(CONFIG["api_key"]),
            }
            try:
                os.makedirs(CONFIG["qr_dir"], exist_ok=True)
                checks["qr_dir_writable"] = os.access(CONFIG["qr_dir"], os.W_OK)
            except Exception:
                checks["qr_dir_writable"] = False
            if deep:
                scan = fetch_fampay_emails()
                checks["imap_connected"] = bool(scan.get("debug", {}).get("connected"))
            return self._send_json({
                "status":"ok",
                "provider":"fampay",
                "mode":"standalone_python",
                "auto_verify":{
                    "running": _AUTO_STATS["running"],
                    "seconds": CONFIG["auto_verify_seconds"],
                    "cycles": _AUTO_STATS["cycles"],
                },
                "fampay_upi": CONFIG["fampay_upi"],
                "gmail": CONFIG["gmail_email"],
                "smtp_enabled": CONFIG["smtp_enabled"],
                "api_by": CONFIG["api_brand"],
                "checks": checks,
                "timestamp": now_iso(),
            })

        # ---- Action routing ----
        action = (query.get("action") or body.get("action") or "").lower()
        if not action:
            if "/check" in path: action = "check"
            elif "/verify" in path: action = "verify"
            elif "/create" in path: action = "create"
            elif query.get("order_id") or body.get("order_id"): action = "check"
            else: action = "create"

        orders = load_orders()

        if action in ("check", "verify"):
            order_id = (query.get("order_id") or body.get("order_id") or query.get("id") or "").strip()
            if not order_id:
                return self._send_json({"status":"error","message":"order_id parameter is required"},400)
            order = orders.get(order_id) or reconstruct_serverless_order(order_id)
            if not order:
                return self._send_json({"status":"error","message":"Order not found"},404)
            orders[order_id] = order
            if order.get("status") == "pending" and int(time.time()) > int(order.get("expires_ts", 0)):
                order["status"] = "expired"
                orders[order_id] = order
                save_orders(orders)
            verify_debug = None
            if order.get("status") == "pending":
                res = verify_order_against_mailbox(order, orders)
                verify_debug = res.get("debug")
            return self._send_json({
                "status": order["status"],
                "order_id": order["id"],
                "amount": float(order["amount"]),
                "payable_amount": float(order["payable_amount"]),
                "provider":"fampay",
                "utr": order.get("utr"),
                "time": order.get("created_at"),
                "paid_at": order.get("paid_at"),
                "debug": verify_debug,
                "api_by": CONFIG["api_brand"],
            })

        # ---- Create Order ----
        req_key = (
            self.headers.get("X-API-Key")
            or query.get("api_key") or query.get("apikey") or query.get("key")
            or body.get("api_key") or body.get("apikey") or body.get("key") or ""
        ).strip()
        auth_hdr = self.headers.get("Authorization", "")
        if not req_key and auth_hdr.lower().startswith("bearer "):
            req_key = auth_hdr[7:].strip()
        is_ui = (self.headers.get("Sec-Fetch-Site") in ("same-origin","same-site")) or same_origin_ok(self) or (
            not req_key and path.startswith("/v1/create"))
        if CONFIG["api_key"] and req_key != CONFIG["api_key"] and not is_ui:
            if not check_session(extract_token(self, query, body)):
                return self._send_json({"status":"error","code":"INVALID_API_KEY",
                    "message":"Valid X-API-Key or api_key/apikey parameter is required."},401)

        ip = client_ip(self)
        if not allow_ip(ip):
            append_log("rate_limited", f"Rate limit / blocked IP: {ip}")
            return self._send_json({"status":"error","code":"RATE_LIMITED",
                "message":"Too many requests or IP blocked."}, 429)

        try:
            base_amount = round(float(body.get("amount") or query.get("amount") or 0), 2)
        except Exception:
            base_amount = 0.0
        if base_amount < 1.0:
            return self._send_json({"status":"error","message":"Invalid amount. Minimum amount is ₹1.00"},400)

        try:
            discount = float(body.get("discount") or 0)
            fee = float(body.get("fee") or 0)
        except Exception:
            discount = fee = 0.0

        metadata = body.get("metadata") if isinstance(body.get("metadata"), dict) else {}
        email_val = (body.get("email") or "").strip()
        if isinstance(body.get("note"), str) and body["note"].strip():
            metadata["note"] = body["note"].strip()
        if isinstance(body.get("redirect"), str) and body["redirect"].strip():
            metadata["redirect"] = body["redirect"].strip()
        merchant_ref = (body.get("merchant_ref") or query.get("merchant_ref") or "").strip()
        profile_name = (body.get("profile") or query.get("profile") or "").strip() or None

        new_order = build_new_order(
            base_amount, profile_name=profile_name, email_val=email_val,
            metadata=metadata, merchant_ref=merchant_ref,
            discount=discount, fee=fee,
        )
        orders[new_order["id"]] = new_order
        save_orders(orders)
        append_log("created", f"Order created: {new_order['id']}",
                   {"amount": new_order["amount"], "base": base_amount})

        proto = self.headers.get("X-Forwarded-Proto", "http")
        host = self.headers.get("Host", f"localhost:{CONFIG['port']}")
        base_url = CONFIG["public_base_url"].rstrip("/") if CONFIG["public_base_url"] else f"{proto}://{host}"
        pay_page_url = f"{base_url}/pay?order_id={quote(new_order['id'])}"
        check_url = f"{base_url}/v1/check?order_id={quote(new_order['id'])}"

        return self._send_json({
            "status":"success",
            "order_id": new_order["id"],
            "amount": new_order["amount"],
            "payable_amount": new_order["amount"],
            "base_amount": new_order["base_amount"],
            "discount": new_order["discount"],
            "fee": new_order["fee"],
            "provider":"fampay",
            "upi_id": new_order["upi_id"],
            "upi_link": new_order["upi_link"],
            "qr_url": new_order["qr_url"],
            "pay_page_url": pay_page_url,
            "check_status_url": check_url,
            "merchant_ref": new_order["merchant_ref"],
            "expires_at": new_order["expires_at"],
            "api_by": CONFIG["api_brand"],
        }, 201)


FamPayAPIHandler = handler

if __name__ == "__main__":
    if CONFIG["public_base_url"].startswith("http://"):
        print("WARNING: PUBLIC_BASE_URL is http:// — use HTTPS in production.")
    start_workers()
    server = HTTPServer(("0.0.0.0", CONFIG["port"]), handler)
    print("=" * 68)
    print("  FamPay UPI Payment Gateway — LEFT MENU EDITION (v2.1)")
    print("=" * 68)
    print(f"  Admin UI   : http://localhost:{CONFIG['port']}/")
    print(f"  Pay Page   : http://localhost:{CONFIG['port']}/pay?order_id=ord_...")
    print(f"  Receipt    : http://localhost:{CONFIG['port']}/receipt?order_id=ord_...")
    print(f"  API Docs   : http://localhost:{CONFIG['port']}/docs")
    print(f"  Create API : http://localhost:{CONFIG['port']}/v1/create?amount=100")
    print(f"  UPI ID     : {CONFIG['fampay_upi']}")
    print(f"  Admin      : {CONFIG['admin_user']} / {CONFIG['admin_pass']}")
    print("=" * 68)
    server.serve_forever()
