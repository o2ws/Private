#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Mode Agent Telegram Bot — النسخة الموحّدة (ملف واحد مرتب ومنظف)
================================================================================
يجمع هذا الملف كل مكونات البوت في كود واحد قابل للتشغيل المباشر بأمر واحد:
    python3 mode_bot.py

المتطلبات (Python 3.10+):
    pip install requests httpx flask cryptography
    (اختياري للصوتيات: ffmpeg)

الهيكل الداخلي:
    1) الإعدادات العامة (CONFIG)
    2) التحقق من الاعتماديات وتهيئة البيئة
    3) عميل Sarvam / Kratos والإيميل المؤقت (mail.tm / duckmail)
    4) السيرفر الداخلي للحسابات (127.0.0.1:8801)
    5) السيرفر الداخلي لبوابة Mode والبث SSE (127.0.0.1:8802)
    6) قاعدة البيانات (SQLite) والتشفير
    7) واجهة Telegram والبث التفاعلي (NativeProgress)
    8) طبقة الحسابات وطلبات Mode
    9) الملفات والوسائط والصوت (Upload / Download / STT / TTS)
   10) الاستفتاءات التفاعلية ومتابعة الوكيل (Survey / Clarify)
   11) معالجة البث والأوامر وبوابة الاشتراك الإجباري
   12) تشغيل السيرفرات الداخلية في الخلفية وتشغيل البوت
================================================================================
"""

from __future__ import annotations

import base64
import email.utils
import hashlib
import hmac
import json
import logging
import mimetypes
import os
import queue
import random
import re
import secrets
import shutil
import signal
import sqlite3
import ssl
import string
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit


# ==============================================================================
# 1) الإعدادات العامة (CONFIG) — عدّل القيم هنا أو عبر متغيرات البيئة
# ==============================================================================
BASE_DIR = Path(__file__).resolve().parent

CONFIG = {
    # --- إعدادات تيليجرام (يُقرأ التوكن بأمان من متغير البيئة TELEGRAM_BOT_TOKEN) ---
    "TELEGRAM_BOT_TOKEN": os.environ.get("TELEGRAM_BOT_TOKEN", ""),

    # --- قفل البوت على حساب المالك فقط (اتركه فارغاً للسماح للجميع) ---
    "ALLOWED_USER_ID": os.environ.get("ALLOWED_USER_ID", "1947408438"),

    # --- الاشتراك الإجباري في القناة (معطّل — اتركه فارغاً لتعطيل الاشتراك الإجباري) ---
    "CHANNEL_ID": os.environ.get("CHANNEL_ID", ""),
    "CHANNEL_URL": os.environ.get("CHANNEL_URL", ""),
    "MEMBER_CACHE_TTL": 30,

    # --- الهوية والترحيب ---
    "BRAND_NAME": os.environ.get("BOT_BRAND_NAME", "محمود عادل"),

    # --- الحساب المشترك الاحتياطي (اختياري — يُستخدم فقط عند تقييد إنشاء الحسابات) ---
    "SHARED_PASSWORD": os.environ.get("MODE_SHARED_PASSWORD", ""),

    # --- مجلد حفظ البيانات (قاعدة البيانات، المفاتيح، الحسابات) ---
    "STATE_DIR": os.environ.get("STATE_DIR", str(BASE_DIR / "mode_bot_data")),

    # --- مفاتيح التشفير والسر الداخلي (اتركها فارغة لتوليدها تلقائياً وبأمان) ---
    "ACCOUNTS_ENCRYPTION_KEY": os.environ.get("MODE_ENCRYPTION_KEY", ""),
    "INTERNAL_SECRET": os.environ.get("MODE_BOT_INTERNAL_SECRET", ""),

    # --- منافذ السيرفرات الداخلية (محلية فقط على 127.0.0.1) ---
    "ACCOUNTS_PORT": int(os.environ.get("MODE_ACCOUNTS_PORT", "8801")),
    "MODE_API_PORT": int(os.environ.get("MODE_API_PORT", "8802")),

    # --- الأداء والحدود ---
    "WORKERS": int(os.environ.get("BOT_WORKERS", "48")),
    "MAX_REQUESTS": int(os.environ.get("BOT_MAX_REQUESTS", "200")),
    "MAX_IN_MB": 20,      # الحد الأقصى لتنزيل الملفات من Telegram API الرسمي
    "MAX_OUT_MB": 45,     # الحد الأقصى لإرسال الملفات الناتجة إلى Telegram

    # --- مسار FFmpeg (اتركه فارغاً للبحث التلقائي في النظام) ---
    "FFMPEG_PATH": os.environ.get("FFMPEG_PATH", ""),
}


# ==============================================================================
# 2) التحقق من الاعتماديات وتهيئة البيئة
# ==============================================================================
_REQUIRED_MODULES = [
    ("requests", "requests"),
    ("httpx", "httpx"),
    ("flask", "Flask"),
    ("werkzeug", "Werkzeug"),
    ("cryptography", "cryptography"),
]
_missing = []
for _mod, _pkg in _REQUIRED_MODULES:
    try:
        __import__(_mod)
    except ImportError:
        _missing.append(_pkg)

if _missing:
    print("❌ المكتبات التالية غير مثبتة:", ", ".join(_missing), file=sys.stderr)
    print("   ثبّتها عبر الأمر:", file=sys.stderr)
    print("   pip install " + " ".join(_missing), file=sys.stderr)
    sys.exit(1)

import httpx
import requests
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from flask import Flask, Response, jsonify, request
from urllib3.fields import RequestField
from werkzeug.serving import make_server

# تهيئة السجلات (إسكات سجلات Werkzeug المزعجة للطلبات الداخلية)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logging.getLogger("werkzeug").setLevel(logging.ERROR)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("modebot")

# مسارات البيانات
STATE_DIR = Path(CONFIG["STATE_DIR"]).resolve()
STATE_DIR.mkdir(parents=True, exist_ok=True)
try:
    os.chmod(STATE_DIR, 0o700)
except OSError:
    pass

DB_PATH = str(STATE_DIR / "bot.sqlite3")
ACCOUNTS_STORAGE_FILE = str(STATE_DIR / "accounts_store.json")
BOT_COOLDOWN_PATH = str(STATE_DIR / "bot-signup-cooldown")
FERNET_KEY_FILE = STATE_DIR / "encryption.key"
ACCOUNTS_KEY_FILE = STATE_DIR / "accounts.key"

INTERNAL_SECRET = CONFIG["INTERNAL_SECRET"] or secrets.token_hex(32)
ACCOUNTS_URL = f"http://127.0.0.1:{CONFIG['ACCOUNTS_PORT']}"
MODE_API_URL = f"http://127.0.0.1:{CONFIG['MODE_API_PORT']}"

MAX_IN_BYTES = CONFIG["MAX_IN_MB"] * 1024 * 1024
MAX_OUT_BYTES = CONFIG["MAX_OUT_MB"] * 1024 * 1024
FFMPEG_BIN = CONFIG["FFMPEG_PATH"] or shutil.which("ffmpeg") or ""


def _load_or_create_fernet() -> Fernet:
    """تحميل مفتاح Fernet للبوت أو توليده تلقائياً عند أول تشغيل."""
    if FERNET_KEY_FILE.exists():
        raw = FERNET_KEY_FILE.read_bytes().strip()
        return Fernet(raw)
    key = Fernet.generate_key()
    FERNET_KEY_FILE.write_bytes(key)
    try:
        os.chmod(FERNET_KEY_FILE, 0o600)
    except OSError:
        pass
    log.info("تم توليد مفتاح تشفير جديد في %s", FERNET_KEY_FILE)
    return Fernet(key)


def _load_or_create_accounts_key() -> bytes:
    """تحميل مفتاح تشفير كلمات مرور الحسابات أو توليده تلقائياً."""
    if CONFIG["ACCOUNTS_ENCRYPTION_KEY"]:
        return CONFIG["ACCOUNTS_ENCRYPTION_KEY"].encode("utf-8")
    if ACCOUNTS_KEY_FILE.exists():
        return ACCOUNTS_KEY_FILE.read_bytes().strip()
    key = secrets.token_urlsafe(32).encode("utf-8")
    ACCOUNTS_KEY_FILE.write_bytes(key)
    try:
        os.chmod(ACCOUNTS_KEY_FILE, 0o600)
    except OSError:
        pass
    return key


FERNET_KEY = _load_or_create_fernet()
ACCOUNTS_ENC_KEY = _load_or_create_accounts_key()


# ==============================================================================
# 3) عميل Sarvam / Kratos والإيميل المؤقت (TempMail)
# ==============================================================================
KRATOS_BASE = "https://login.sarvam.ai"
AUTH_BASE = "https://auth.sarvam.ai"
MAILTM_BASE = "https://api.mail.tm"
DUCKMAIL_BASE = "https://api.duckmail.sbs"
ALLOWED_MAIL_PROVIDERS = (MAILTM_BASE, DUCKMAIL_BASE)

OTP_TIMEOUT = 180
OTP_POLL_INTERVAL = 4

SIGNUP_HEADERS = {
    "Accept": "application/json",
    "Content-Type": "application/json",
    "User-Agent": "ktor-client",
    "x-app-version": "1.1.7",
    "x-app-version-code": "10107000",
    "x-platform": "mobile",
    "x-os": "android",
    # ملاحظة: لا نرسل Origin/Referer لـ Kratos في API flows (حماية CSRF)
}


class RateLimitError(RuntimeError):
    """يُرفع عند تلقي HTTP 429 من مزود الخدمة."""

    def __init__(self, retry_after: int = 900):
        self.retry_after = max(1, int(retry_after))
        super().__init__("upstream rate limit")


def sv_http_json(
    method: str,
    url: str,
    body: dict | None = None,
    headers: dict | None = None,
    timeout: int = 30,
) -> tuple[int, Any]:
    """طلب HTTP JSON يرجّع (status_code, parsed_json_or_text)."""
    h = dict(SIGNUP_HEADERS)
    if headers:
        h.update(headers)
    h.setdefault("x-request-id", str(uuid.uuid4()))

    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    ctx = ssl.create_default_context()
    try:
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
            raw = resp.read().decode("utf-8", "replace")
            status = resp.status
    except urllib.error.HTTPError as e:
        if e.code == 429:
            val = (e.headers.get("Retry-After", "") if e.headers else "").strip()
            delay = 900
            if val.isdigit():
                delay = int(val)
            elif val:
                try:
                    dt = email.utils.parsedate_to_datetime(val)
                    delay = max(1, int(dt.timestamp() - time.time()) + 1)
                except (TypeError, ValueError, OverflowError):
                    pass
            raise RateLimitError(delay) from None
        raw = e.read().decode("utf-8", "replace")
        status = e.code
    except ssl.SSLError:
        raise
    except Exception as e:
        raise RuntimeError(f"مشكلة شبكة أثناء الاتصال بـ Sarvam: {e}") from e

    try:
        return status, (json.loads(raw) if raw else {})
    except json.JSONDecodeError:
        return status, raw


def _kratos_error_text(resp: Any) -> str:
    if not isinstance(resp, dict):
        return str(resp)[:300]
    ui = resp.get("ui") or {}
    for m in ui.get("messages") or []:
        if m.get("type") == "error":
            return str(m.get("text", ""))
    for n in ui.get("nodes") or []:
        for m in n.get("messages") or []:
            if m.get("type") == "error":
                return str(m.get("text", ""))
    for m in ui.get("messages") or []:
        if m.get("type") == "info":
            return str(m.get("text", ""))
    return json.dumps(resp, ensure_ascii=False)[:300]


def _extract_otp(meta: dict) -> str | None:
    """استخراج كود التحقق المكوّن من 6 أرقام من نص أو HTML الرسالة."""
    text = meta.get("text") or ""
    html = meta.get("html") or ""
    if isinstance(html, list):
        html = " ".join(html)
    for src in (text, html):
        if not src:
            continue
        plain = re.sub(r"<[^>]+>", " ", src)
        m = re.search(r"(?<!\d)(\d{6})(?!\d)", plain)
        if m:
            return m.group(1)
    return None


class TempMail:
    """عميل صندوق بريد مؤقت متوافق مع mail.tm و duckmail.sbs."""

    def __init__(self, base: str = MAILTM_BASE):
        if base not in ALLOWED_MAIL_PROVIDERS:
            raise ValueError("Unsupported mail provider")
        self.base = base
        self.address: str | None = None
        self.password: str | None = None
        self.token: str | None = None

    @staticmethod
    def _list_of(data: Any) -> list:
        if isinstance(data, list):
            return data
        if isinstance(data, dict):
            return data.get("hydra:member") or data.get("member") or []
        return []

    def _auth_headers(self) -> dict:
        return {
            "Accept": "application/json",
            "Authorization": "Bearer " + (self.token or ""),
        }

    def list_ids(self) -> dict[str, dict]:
        _, msgs = sv_http_json("GET", self.base + "/messages", headers=self._auth_headers())
        return {m["id"]: m for m in self._list_of(msgs) if isinstance(m, dict) and m.get("id")}

    def get_message(self, msg_id: str) -> dict:
        _, m = sv_http_json("GET", f"{self.base}/messages/{msg_id}", headers=self._auth_headers())
        return m if isinstance(m, dict) else {}

    def wait_for_code(
        self,
        existing_ids: dict | set | list | None,
        subject_hint: str | None = None,
        timeout: int = OTP_TIMEOUT,
    ) -> str:
        deadline = time.time() + timeout
        seen = set(existing_ids or [])
        while time.time() < deadline:
            time.sleep(OTP_POLL_INTERVAL)
            try:
                current = self.list_ids()
            except Exception:
                continue
            new_ids = [mid for mid in current if mid not in seen]
            for mid in new_ids:
                subj = current[mid].get("subject") or ""
                if subject_hint and subject_hint.lower() not in subj.lower():
                    continue
                code = _extract_otp(self.get_message(mid))
                if code:
                    return code
            seen.update(new_ids)
        raise RuntimeError(f"لم يصل كود التحقق خلال {timeout} ثانية.")


def _kratos_sent_ok(resp: Any) -> bool:
    return isinstance(resp, dict) and (
        resp.get("state") == "sent_email" or resp.get("active") == "code"
    )


def sv_register_send_code(email_addr: str, name: str) -> str:
    st, j = sv_http_json("GET", KRATOS_BASE + "/identity/self-service/registration/api")
    if st != 200 or not isinstance(j, dict) or "id" not in j:
        raise RuntimeError(f"فشل بدء فلو التسجيل (status={st})")
    flow_id = j["id"]
    st2, j2 = sv_http_json(
        "POST",
        f"{KRATOS_BASE}/identity/self-service/registration?flow={flow_id}",
        body={"method": "code", "traits": {"email": email_addr, "name": name}},
    )
    if st2 == 200 or _kratos_sent_ok(j2):
        return flow_id
    raise RuntimeError(f"فشل إرسال كود التسجيل (status={st2}): {_kratos_error_text(j2)}")


def sv_register_verify(flow_id: str, email_addr: str, name: str, code: str) -> str:
    st, j = sv_http_json(
        "POST",
        f"{KRATOS_BASE}/identity/self-service/registration?flow={flow_id}",
        body={"method": "code", "traits": {"email": email_addr, "name": name}, "code": code},
    )
    if st != 200:
        raise RuntimeError(f"فشل تأكيد التسجيل (status={st}): {_kratos_error_text(j)}")
    tok = j.get("session_token") if isinstance(j, dict) else None
    if not tok:
        raise RuntimeError("التسجيل اكتمل بدون session_token")
    return tok


def sv_login_send_code(identifier: str) -> str:
    st, j = sv_http_json("GET", KRATOS_BASE + "/identity/self-service/login/api")
    if st != 200 or not isinstance(j, dict) or "id" not in j:
        raise RuntimeError(f"فشل بدء فلو الدخول (status={st})")
    flow_id = j["id"]
    st2, j2 = sv_http_json(
        "POST",
        f"{KRATOS_BASE}/identity/self-service/login?flow={flow_id}",
        body={"method": "code", "identifier": identifier},
    )
    if st2 == 200 or _kratos_sent_ok(j2):
        return flow_id
    raise RuntimeError(f"فشل إرسال كود الدخول (status={st2}): {_kratos_error_text(j2)}")


def sv_login_verify(flow_id: str, identifier: str, code: str) -> str:
    st, j = sv_http_json(
        "POST",
        f"{KRATOS_BASE}/identity/self-service/login?flow={flow_id}",
        body={"method": "code", "identifier": identifier, "code": code},
    )
    if st != 200:
        raise RuntimeError(f"كود الدخول غير صحيح أو منتهي (status={st}): {_kratos_error_text(j)}")
    tok = j.get("session_token") if isinstance(j, dict) else None
    if not tok:
        raise RuntimeError("الدخول اكتمل بدون session_token")
    return tok


def sv_session_to_jwt(session_token: str) -> dict:
    st, j = sv_http_json(
        "POST",
        AUTH_BASE + "/api/v2/auth/jwt",
        body={},
        headers={"X-Session-Token": session_token},
    )
    if st != 200 or not isinstance(j, dict) or not j.get("token"):
        raise RuntimeError(f"فشل توليد JWT (status={st})")
    return j


# ==============================================================================
# 4) السيرفر الداخلي للحسابات (Flask — 127.0.0.1:8801)
# ==============================================================================
accounts_app = Flask("mode_accounts_internal")
_STORE_LOCK = threading.RLock()
_BOT_PROVISION_LOCK = threading.Lock()


def _acc_load() -> list[dict]:
    try:
        with open(ACCOUNTS_STORAGE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else [data]
    except Exception:
        return []


def _acc_save_all(data: list[dict]) -> None:
    tmp = ACCOUNTS_STORAGE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, ACCOUNTS_STORAGE_FILE)


def _acc_enc_password(password: str) -> str:
    if not password:
        return ""
    try:
        key = hashlib.sha256(ACCOUNTS_ENC_KEY).digest()
        nonce = os.urandom(12)
        ct = AESGCM(key).encrypt(nonce, password.encode("utf-8"), b"mode-pw")
        return "gcm:" + base64.urlsafe_b64encode(nonce + ct).decode("ascii")
    except Exception:
        return ""


def _acc_pw_hash(password: str) -> str:
    return hashlib.sha256(("mode::" + password).encode("utf-8")).hexdigest()


def _acc_find_by_password(store: list[dict], password: str) -> dict | None:
    h = _acc_pw_hash(password)
    legacy = hashlib.sha256(password.encode("utf-8")).hexdigest()
    for rec in store:
        ph = rec.get("password_hash", "")
        if ph == h:
            if not rec.get("password_enc"):
                rec["password_enc"] = _acc_enc_password(password)
            return rec
        if ph == legacy:
            rec["password_hash"] = h
            rec.pop("legacy_hash", None)
            rec["hash_migrated_at"] = datetime.now().isoformat()
            rec["password_enc"] = _acc_enc_password(password)
            return rec
    return None


def _acc_jwt_expired(rec: dict) -> bool:
    exp = rec.get("jwt_expires_at")
    if not exp:
        return True
    try:
        exp_dt = datetime.fromisoformat(exp.replace("Z", "+00:00"))
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=timezone.utc)
        return datetime.now(timezone.utc) >= exp_dt
    except Exception:
        return True


def _acc_refresh_from_session(rec: dict) -> bool:
    st = rec.get("session_token") or ""
    if not st:
        return False
    info = sv_session_to_jwt(st)
    rec["jwt"] = info.get("token")
    rec["jwt_expires_at"] = info.get("expires_at")
    rec["jwt_refreshed_at"] = datetime.now().isoformat()
    rec.pop("session_expired", None)
    return bool(rec.get("jwt"))


def _acc_restore_session(rec: dict) -> bool:
    """استعادة كاملة للجلسة عبر البريد المؤقت المحفوظ للحساب."""
    email_addr = rec.get("email")
    mpw = rec.get("mail_password")
    if not email_addr or not mpw:
        raise RuntimeError("الحساب لا يملك بيانات صندوق بريد للاستعادة.")
    mail_base = rec.get("mail_provider") or MAILTM_BASE
    if mail_base not in ALLOWED_MAIL_PROVIDERS:
        raise RuntimeError("مزود البريد غير مدعوم.")

    tm = TempMail(base=mail_base)
    tm.address, tm.password = email_addr, mpw
    st, tok = sv_http_json("POST", mail_base + "/token", body={"address": email_addr, "password": mpw})
    if st != 200 or not isinstance(tok, dict) or not tok.get("token"):
        raise RuntimeError(f"صندوق البريد غير متاح (status={st})")
    tm.token = tok["token"]

    existing_ids = tm.list_ids()
    flow = sv_login_send_code(email_addr)
    code = tm.wait_for_code(existing_ids, None, timeout=240)
    session_token = sv_login_verify(flow, email_addr, code)
    info = sv_session_to_jwt(session_token)

    rec["session_token"] = session_token
    rec["jwt"] = info.get("token")
    rec["jwt_expires_at"] = info.get("expires_at")
    rec["jwt_refreshed_at"] = datetime.now().isoformat()
    rec["restored_count"] = int(rec.get("restored_count", 0)) + 1
    rec.pop("session_expired", None)
    rec.pop("restore_error", None)
    return True


def _acc_persist(rec: dict, store: list[dict]) -> None:
    with _STORE_LOCK:
        for i, r in enumerate(store):
            if r.get("user") == rec.get("user"):
                store[i] = rec
                break
        else:
            store.append(rec)
        _acc_save_all(store)


def _acc_ensure_alive(rec: dict, store: list[dict], force_restore: bool = False) -> dict:
    if not force_restore:
        if rec.get("jwt") and not _acc_jwt_expired(rec):
            return rec
        if rec.get("session_token"):
            try:
                _acc_refresh_from_session(rec)
                _acc_persist(rec, store)
                return rec
            except Exception:
                rec["session_expired"] = True
    try:
        _acc_restore_session(rec)
        _acc_persist(rec, store)
    except Exception as e:
        rec["restore_error"] = str(e)[:300]
    return rec


def _acc_public(rec: dict) -> dict:
    out = {
        "user": rec.get("user"),
        "email": rec.get("email"),
        "session_token": rec.get("session_token"),
        "jwt": rec.get("jwt"),
        "jwt_expires_at": rec.get("jwt_expires_at"),
        "sub_id": rec.get("sub_id"),
        "org_id": rec.get("org_id"),
        "workspace_id": rec.get("workspace_id"),
        "created_at": rec.get("created_at"),
    }
    if rec.get("session_expired"):
        out["session_expired"] = True
    if rec.get("restore_error"):
        out["restore_error"] = rec.get("restore_error")
    return out


def _acc_create(password: str) -> dict:
    username = "sv" + "".join(random.choices(string.ascii_lowercase + string.digits, k=8))
    doms: list = []
    mail_base: str | None = None
    for candidate in (DUCKMAIL_BASE, MAILTM_BASE):
        try:
            st, data = sv_http_json("GET", candidate + "/domains")
            found = data if isinstance(data, list) else (data.get("hydra:member") or data.get("member") or [])
            if st == 200 and found:
                doms, mail_base = found, candidate
                break
        except RateLimitError:
            raise
        except Exception:
            continue
    if not doms or not mail_base:
        raise RuntimeError("مزودو البريد المؤقت غير متاحين حالياً.")

    used = {str(r.get("email", "")).lower() for r in _acc_load()}
    clean = "".join(ch for ch in username.lower() if ch.isalnum())[:24] or "user"
    email_addr = None
    mail_password = None
    mail_token = None

    for _ in range(8):
        domain = random.choice(doms).get("domain")
        if not domain:
            continue
        local = clean if random.random() < 0.7 else clean + "".join(random.choices(string.digits, k=4))
        address = f"{local}@{domain}"
        if address.lower() in used:
            continue
        pw = "Pw" + "".join(random.choices(string.ascii_letters + string.digits, k=10)) + "!9"
        body = {"address": address, "password": pw}
        if mail_base.endswith("duckmail.sbs"):
            body["expiresIn"] = 0
        st2, _ = sv_http_json("POST", mail_base + "/accounts", body=body)
        if st2 in (200, 201):
            st3, tok = sv_http_json("POST", mail_base + "/token", body={"address": address, "password": pw})
            if st3 == 200 and isinstance(tok, dict) and tok.get("token"):
                email_addr, mail_password, mail_token = address, pw, tok["token"]
                break

    if not email_addr or not mail_password or not mail_token:
        raise RuntimeError("تعذر إنشاء بريد مؤقت جديد.")

    tm = TempMail(base=mail_base)
    tm.address, tm.password, tm.token = email_addr, mail_password, mail_token

    existing_ids = tm.list_ids()
    flow_id = sv_register_send_code(email_addr, username)
    code = tm.wait_for_code(existing_ids, subject_hint="registration")

    session_token = None
    last_exc = None
    for _ in range(3):
        try:
            session_token = sv_register_verify(flow_id, email_addr, username, code)
            break
        except RuntimeError as e:
            last_exc = e
            existing_ids = tm.list_ids()
            flow_id = sv_register_send_code(email_addr, username)
            code = tm.wait_for_code(existing_ids)

    if not session_token:
        raise RuntimeError(f"فشل تأكيد الحساب: {last_exc}")

    info = sv_session_to_jwt(session_token)
    return {
        "user": username,
        "password_hash": _acc_pw_hash(password),
        "password_enc": _acc_enc_password(password),
        "email": email_addr,
        "mail_password": mail_password,
        "mail_provider": mail_base,
        "ip": "bot-internal",
        "created_at": datetime.now().isoformat(),
        "session_token": session_token,
        "jwt": info.get("token"),
        "jwt_expires_at": info.get("expires_at"),
        "sub_id": info.get("sub_id"),
        "org_id": info.get("org_id"),
        "workspace_id": info.get("workspace_id"),
    }


def _cooldown_remaining() -> int:
    try:
        with open(BOT_COOLDOWN_PATH, encoding="ascii") as f:
            return max(0, int(float(f.read().strip()) - time.time()) + 1)
    except (OSError, ValueError):
        return 0


def _set_cooldown(seconds: int) -> None:
    deadline = time.time() + max(1, int(seconds))
    tmp = BOT_COOLDOWN_PATH + ".tmp"
    with open(tmp, "w", encoding="ascii") as f:
        f.write(str(deadline))
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, BOT_COOLDOWN_PATH)


def _acc_err(status: int, msg: str, **extra):
    payload = {"ok": False, "error": msg, **extra}
    return jsonify(payload), status


@accounts_app.get("/health")
def acc_health():
    return jsonify({"ok": True, "service": "accounts", "time": datetime.now().isoformat()})


@accounts_app.post("/api/heartbeat")
def acc_heartbeat():
    body = request.get_json(silent=True) or {}
    password = (body.get("password") or "").strip()
    if not password:
        return _acc_err(400, "password required")
    try:
        with _STORE_LOCK:
            store = _acc_load()
            rec = _acc_find_by_password(store, password)
            if not rec:
                return _acc_err(404, "no account found", code="no_account")
            _acc_ensure_alive(rec, store)
            _acc_persist(rec, store)
            return jsonify({"ok": True, "alive": bool(rec.get("jwt")), "account": _acc_public(rec)})
    except Exception as e:
        return _acc_err(500, f"internal: {e}")


@accounts_app.post("/api/restore")
def acc_restore():
    body = request.get_json(silent=True) or {}
    password = (body.get("password") or "").strip()
    if not password:
        return _acc_err(400, "password required")
    try:
        with _STORE_LOCK:
            store = _acc_load()
            rec = _acc_find_by_password(store, password)
            if not rec:
                return _acc_err(404, "no account found", code="no_account")
            _acc_ensure_alive(rec, store, force_restore=True)
            _acc_persist(rec, store)
            if not rec.get("jwt"):
                return _acc_err(502, f"restore failed: {rec.get('restore_error', 'unknown')}")
            return jsonify({"ok": True, "restored": True, "account": _acc_public(rec)})
    except Exception as e:
        return _acc_err(500, f"internal: {e}")


@accounts_app.post("/api/internal/bot-signup")
def acc_bot_signup():
    supplied = request.headers.get("X-Mode-Bot-Secret", "")
    if request.remote_addr not in ("127.0.0.1", "::1") or not hmac.compare_digest(INTERNAL_SECRET, supplied):
        return _acc_err(403, "forbidden")
    body = request.get_json(silent=True) or {}
    password = str(body.get("password") or "")
    if not (8 <= len(password) <= 128):
        return _acc_err(400, "invalid password")
    if not _BOT_PROVISION_LOCK.acquire(blocking=False):
        return _acc_err(503, "provisioning busy")
    try:
        with _STORE_LOCK:
            store = _acc_load()
            rec = _acc_find_by_password(store, password)
            if rec:
                _acc_ensure_alive(rec, store)
                _acc_persist(rec, store)
                return jsonify({"ok": True, "existing": True, "account": _acc_public(rec)})
        remaining = _cooldown_remaining()
        if remaining:
            return _acc_err(429, "provider rate limited", code="provider_rate_limited", retry_after=remaining)
        rec = _acc_create(password)
        with _STORE_LOCK:
            store = _acc_load()
            existing = _acc_find_by_password(store, password)
            if existing:
                return jsonify({"ok": True, "existing": True, "account": _acc_public(existing)})
            store.append(rec)
            _acc_save_all(store)
        return jsonify({"ok": True, "existing": False, "account": _acc_public(rec)})
    except RateLimitError as e:
        _set_cooldown(e.retry_after)
        log.warning("تم إيقاف إنشاء الحسابات مؤقتاً بسبب حد المزود (%ss)", e.retry_after)
        return _acc_err(429, "provider rate limited", code="provider_rate_limited", retry_after=e.retry_after)
    except Exception as e:
        log.warning("فشل إنشاء الحساب: %s", type(e).__name__)
        return _acc_err(502, "account provisioning failed")
    finally:
        _BOT_PROVISION_LOCK.release()


# ==============================================================================
# 5) السيرفر الداخلي لبوابة Mode والبث SSE (Flask — 127.0.0.1:8802)
# ==============================================================================
mode_app = Flask("mode_api_internal")

MODE_SERVICES = {
    "auth": "https://auth.sarvam.ai",
    "kratos": "https://login.sarvam.ai/identity",
    "gate": "https://gate.sarvam.ai",
    "campaigns": "https://campaigns.sarvam.ai",
    "indus": "https://indus.sarvam.ai",
    "chat": "https://chat.sarvamclaw.sarvam.ai",
}

MODE_DEFAULT_HEADERS = {
    # استخدام User-Agent متصفح لمنع قطع الاتصال أثناء بناء الملفات الطويلة
    "User-Agent": (
        "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36"
    ),
    "x-app-version": "1.1.7",
    "x-app-version-code": "10107000",
    "x-platform": "mobile",
    "x-os": "android",
    "Origin": "https://chat.sarvamclaw.sarvam.ai",
    "Referer": "https://chat.sarvamclaw.sarvam.ai/",
}

_httpx_pool_lock = threading.Lock()
_httpx_pools: dict[tuple[float, float], httpx.Client] = {}


class _SharedHttpxCtx:
    __slots__ = ("_c",)

    def __init__(self, client: httpx.Client):
        self._c = client

    def __enter__(self) -> httpx.Client:
        return self._c

    def __exit__(self, *args):
        return False


def _get_httpx(timeout: float = 30.0, read: float | None = None) -> _SharedHttpxCtx:
    key = (float(timeout), float(read or timeout))
    with _httpx_pool_lock:
        cli = _httpx_pools.get(key)
        if cli is None or cli.is_closed:
            cli = httpx.Client(
                timeout=httpx.Timeout(key[0], read=key[1]),
                follow_redirects=True,
                limits=httpx.Limits(max_keepalive_connections=32, max_connections=64, keepalive_expiry=120.0),
                http2=False,
            )
            _httpx_pools[key] = cli
        return _SharedHttpxCtx(cli)


def _mode_headers(jwt: str | None, sse: bool = False, extra: dict | None = None) -> dict:
    h = dict(MODE_DEFAULT_HEADERS)
    h["Accept"] = "text/event-stream" if sse else "application/json"
    if jwt:
        h["Authorization"] = "Bearer " + jwt
    if extra:
        h.update({k: v for k, v in extra.items() if v is not None})
    return h


def _mode_clean_error(r: httpx.Response) -> dict:
    try:
        d = r.json()
        if isinstance(d, dict) and "error" in d:
            e = d["error"]
            return e if isinstance(e, dict) else {"message": str(e)}
        if isinstance(d, dict):
            return d
        return {"message": str(d)[:300]}
    except Exception:
        ct = r.headers.get("content-type", "")
        if "text/html" in ct:
            return {"message": "رد HTML غير متوقع من السيرفر"}
        return {"message": r.text[:300]}


def _mode_resolve_jwt() -> tuple[str, str]:
    auth = request.headers.get("Authorization", "")
    jwt = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    session = (
        request.headers.get("X-Session-Token")
        or request.headers.get("X-Kratos-Session")
        or ""
    ).strip()
    body = request.get_json(silent=True) or {}
    if isinstance(body, dict):
        jwt = jwt or (body.get("jwt") or "").strip()
        session = session or (body.get("session_token") or "").strip()
    if not jwt and session:
        with _get_httpx(20) as c:
            r = c.post(
                MODE_SERVICES["auth"] + "/api/v2/auth/jwt",
                headers={"X-Session-Token": session, "Accept": "application/json", "Content-Type": "application/json"},
                json={},
            )
        if r.status_code != 200 or not r.json().get("token"):
            raise RuntimeError(f"تعذر تحويل الجلسة إلى JWT (HTTP {r.status_code})")
        jwt = r.json()["token"]
    if not jwt:
        raise RuntimeError("مطلوب Authorization: Bearer <jwt> أو X-Session-Token")
    return jwt, session


def _mode_wrap(r: httpx.Response):
    if r.status_code >= 400:
        return jsonify({"ok": False, "status": r.status_code, "error": _mode_clean_error(r)}), r.status_code
    try:
        return jsonify({"ok": True, "data": r.json()})
    except Exception:
        return jsonify({"ok": True, "data": r.text})


@mode_app.get("/health")
def mode_health():
    return jsonify({"ok": True, "service": "mode-api", "time": datetime.now().isoformat()})


@mode_app.post("/api/call")
def mode_api_call():
    try:
        jwt, session = _mode_resolve_jwt()
    except RuntimeError as e:
        return jsonify({"ok": False, "error": str(e)}), 401

    b = request.get_json(silent=True) or {}
    service = (b.get("service") or "chat").strip().lower()
    method = (b.get("method") or "GET").strip().upper()
    path = (b.get("path") or "").strip()
    if not path:
        return jsonify({"ok": False, "error": "path مطلوب"}), 400
    if service not in MODE_SERVICES:
        return jsonify({"ok": False, "error": f"service غير معروف: {service}"}), 400

    # معالجة خاصة لمسار الاستفتاء (clarify) — يدعم الانتظار أو الإرسال في الخلفية
    if "clarify" in path and method == "POST":
        payload = b.get("body") if isinstance(b.get("body"), dict) else {}
        url = path if path.startswith("http") else MODE_SERVICES["chat"] + path
        want_wait = str(b.get("wait", "")).lower() in ("1", "true", "yes")
        if want_wait:
            with _get_httpx(60, read=600) as c:
                r = c.post(url, json=payload, headers=_mode_headers(jwt))
            return _mode_wrap(r)

        def _fire_clarify():
            try:
                with httpx.Client(
                    timeout=httpx.Timeout(30.0, read=1800.0),
                    follow_redirects=True,
                    limits=httpx.Limits(max_keepalive_connections=0),
                    http2=False,
                ) as cl:
                    cl.post(url, json=payload, headers=_mode_headers(jwt))
            except Exception:
                pass

        threading.Thread(target=_fire_clarify, daemon=True).start()
        return jsonify({"ok": True, "accepted": True, "resumed": True})

    token_for = session if (service == "kratos" and session) else jwt

    # وضع البث المباشر SSE مع إعادة اتصال تلقائي وحماية للذاكرة
    if b.get("stream"):
        def sse_gen():
            q: queue.Queue = queue.Queue(maxsize=128)
            stop_ev = threading.Event()

            def put(item) -> bool:
                while not stop_ev.is_set():
                    try:
                        q.put(item, timeout=1.0)
                        return True
                    except queue.Full:
                        continue
                return False

            def pump():
                base = MODE_SERVICES[service]
                url = path if path.startswith("http") else base + (path if path.startswith("/") else "/" + path)
                headers = _mode_headers(
                    None if service == "kratos" else token_for,
                    sse=True,
                    extra=b.get("headers"),
                )
                if service == "kratos":
                    headers["X-Session-Token"] = token_for or ""

                seen_ids: set[str] = set()
                done = False
                last_event_id = ""
                params = {k: v for k, v in (b.get("params") or {}).items() if v is not None} or None

                for attempt in range(6):
                    if stop_ev.is_set() or done:
                        break
                    if attempt > 0:
                        put(
                            "data: "
                            + json.dumps({"type": "note", "text": f"🔄 إعادة اتصال تلقائي ({attempt}/6)…"}, ensure_ascii=False)
                            + "\n\n"
                        )
                        time.sleep(min(1.5 * attempt, 6.0))
                        if stop_ev.is_set():
                            break
                        if last_event_id:
                            headers["Last-Event-ID"] = last_event_id

                    client = httpx.Client(
                        timeout=httpx.Timeout(30.0, read=1800.0),
                        follow_redirects=True,
                        limits=httpx.Limits(max_keepalive_connections=0, max_connections=10),
                        http2=False,
                    )
                    try:
                        with client.stream(method, url, params=params, json=b.get("body"), headers=headers) as r:
                            if r.status_code >= 400:
                                body_txt = r.read().decode("utf-8", "replace")[:300]
                                put("data: " + json.dumps({"error": body_txt, "status": r.status_code}) + "\n\n")
                                done = True
                                break

                            cur_id = ""
                            for raw in r.iter_lines():
                                if stop_ev.is_set():
                                    break
                                if not raw:
                                    continue
                                if raw.startswith("id:"):
                                    cur_id = raw[3:].strip()
                                    if cur_id:
                                        last_event_id = cur_id
                                    continue
                                if raw in ("data: [DONE]", "[DONE]"):
                                    done = True
                                    put(raw + "\n")
                                    break
                                if raw.startswith("data:"):
                                    event_id, cur_id = cur_id, ""
                                    if event_id:
                                        if attempt > 0 and event_id in seen_ids:
                                            continue
                                        seen_ids.add(event_id)
                                        if len(seen_ids) > 20000:
                                            seen_ids.clear()
                                if not put(raw + "\n"):
                                    break
                    except Exception as e:
                        if attempt >= 5 and not stop_ev.is_set():
                            put(
                                "data: "
                                + json.dumps({"error": f"{type(e).__name__}: {str(e)[:180]}"}, ensure_ascii=False)
                                + "\n\n"
                            )
                    finally:
                        try:
                            client.close()
                        except Exception:
                            pass

                try:
                    q.put_nowait(None)
                except queue.Full:
                    pass

            th = threading.Thread(target=pump, daemon=True)
            th.start()
            try:
                while not stop_ev.is_set():
                    try:
                        item = q.get(timeout=8)
                    except queue.Empty:
                        yield ": keepalive\n\n"
                        continue
                    if item is None:
                        break
                    yield item
            finally:
                stop_ev.set()
                try:
                    while True:
                        q.get_nowait()
                except queue.Empty:
                    pass
                th.join(timeout=2.0)

        return Response(
            sse_gen(),
            mimetype="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
        )

    # طلب عادي (غير SSE)
    base = MODE_SERVICES[service]
    url = path if path.startswith(("http://", "https://")) else base + (path if path.startswith("/") else "/" + path)
    headers = _mode_headers(None if service == "kratos" else token_for, sse=False, extra=b.get("headers"))
    if service == "kratos":
        headers["X-Session-Token"] = token_for if token_for.startswith("ory_st_") else ""
    params = {k: v for k, v in (b.get("params") or {}).items() if v is not None} or None

    try:
        with _get_httpx(timeout=60, read=180) as c:
            kwargs: dict[str, Any] = {"params": params, "headers": headers}
            if b.get("body") is not None:
                kwargs["json"] = b.get("body")
            r = c.request(method, url, **kwargs)
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 502

    if r.status_code >= 400:
        return jsonify({
            "ok": False,
            "status": r.status_code,
            "error": _mode_clean_error(r),
            "service": service,
            "path": path,
            "method": method,
        }), r.status_code

    ct = r.headers.get("content-type", "")
    if "application/json" in ct:
        try:
            return jsonify({"ok": True, "status": r.status_code, "data": r.json()})
        except Exception:
            pass
    return Response(r.content, status=r.status_code, content_type=ct)


@mode_app.post("/api/speech/synthesize")
def mode_speech_synthesize():
    try:
        jwt, _ = _mode_resolve_jwt()
    except RuntimeError as e:
        return jsonify({"ok": False, "error": str(e)}), 401
    b = request.get_json(silent=True) or {}
    payload = b.get("payload") or {}
    if not payload:
        return jsonify({"ok": False, "error": "payload مطلوب"}), 400
    headers = _mode_headers(jwt)
    headers["Accept"] = "*/*"
    with _get_httpx(120) as c:
        r = c.post(MODE_SERVICES["chat"] + "/v1/speech/synthesize", json=payload, headers=headers)
    if r.status_code >= 400:
        return jsonify({"ok": False, "status": r.status_code, "error": _mode_clean_error(r)}), r.status_code
    ctype = r.headers.get("content-type", "application/octet-stream")
    return Response(r.content, status=200, content_type=ctype, headers={"X-Content-Type-Options": "nosniff"})


# ==============================================================================
# 6) قاعدة بيانات البوت (SQLite)
# ==============================================================================
def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with db() as c:
        c.executescript(
            """
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS users(
                id INTEGER PRIMARY KEY,
                password BLOB NOT NULL,
                device BLOB,
                cid TEXT DEFAULT '',
                created INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS conversations(
                user_id INTEGER NOT NULL,
                cid TEXT NOT NULL,
                title TEXT NOT NULL,
                created INTEGER NOT NULL,
                PRIMARY KEY(user_id, cid)
            );
            CREATE TABLE IF NOT EXISTS legacy_conversations(
                user_id INTEGER NOT NULL,
                cid TEXT NOT NULL,
                title TEXT NOT NULL,
                created INTEGER NOT NULL,
                PRIMARY KEY(user_id, cid)
            );
            CREATE TABLE IF NOT EXISTS state(
                k TEXT PRIMARY KEY,
                v TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS user_settings(
                user_id INTEGER PRIMARY KEY,
                voice_output INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        cols = {r["name"] for r in c.execute("PRAGMA table_info(users)")}
        if "device" not in cols:
            c.execute("ALTER TABLE users ADD COLUMN device BLOB")
        if "account_mode" not in cols:
            c.execute("ALTER TABLE users ADD COLUMN account_mode TEXT NOT NULL DEFAULT 'shared'")
    try:
        os.chmod(DB_PATH, 0o600)
    except OSError:
        pass


# ==============================================================================
# 7) واجهة Telegram ومؤشر الكتابة والبث التفاعلي (NativeProgress)
# ==============================================================================
def _tg_base() -> str:
    return f"https://api.telegram.org/bot{CONFIG['TELEGRAM_BOT_TOKEN']}/"


_optional_guard = threading.Lock()
_optional_tokens = 8.0
_optional_last = time.monotonic()
_optional_pause_until = 0.0


class OptionalTelegramSkipped(Exception):
    pass


def _optional_acquire() -> bool:
    global _optional_tokens, _optional_last
    with _optional_guard:
        now = time.monotonic()
        _optional_tokens = min(8.0, _optional_tokens + max(0.0, now - _optional_last) * 8.0)
        _optional_last = now
        if now < _optional_pause_until or _optional_tokens < 1.0:
            return False
        _optional_tokens -= 1.0
        return True


def _pause_optional(seconds: float) -> None:
    global _optional_pause_until
    with _optional_guard:
        _optional_pause_until = max(_optional_pause_until, time.monotonic() + min(max(seconds, 1.0), 60.0))


def tg(method: str, payload: dict, timeout: int | tuple[int, int] = 30) -> Any:
    optional = method in ("sendChatAction", "sendRichMessageDraft", "sendMessageDraft")
    if optional and not _optional_acquire():
        raise OptionalTelegramSkipped()
    for attempt in range(2):
        r = requests.post(_tg_base() + method, json=payload, timeout=timeout)
        if r.status_code == 429:
            try:
                delay = float(r.json().get("parameters", {}).get("retry_after", 2))
            except (ValueError, TypeError, AttributeError):
                delay = 2.0
            _pause_optional(delay)
            if not optional and method not in ("getUpdates", "getMe", "getWebhookInfo") and attempt == 0 and delay <= 15:
                time.sleep(max(0.1, delay))
                continue
        if not r.ok:
            log.warning("Telegram method=%s status=%s", method, r.status_code)
        r.raise_for_status()
        j = r.json()
        if not j.get("ok"):
            raise RuntimeError("telegram " + str(j.get("description", "error")))
        return j.get("result")
    return None


def send(uid: int, text: str, markup: dict | None = None) -> None:
    text = str(text or "").strip()
    if not text:
        return
    while text:
        chunk, text = text[:3900], text[3900:]
        data: dict[str, Any] = {"chat_id": uid, "text": chunk, "disable_web_page_preview": True}
        if markup and not text:
            data["reply_markup"] = markup
        tg("sendMessage", data)


# --- مؤشر الكتابة (Typing Indicator) ---
_typing_guard = threading.Lock()
_typing_refs: dict[int, int] = {}
_typing_next: dict[int, float] = {}
_typing_wakeup = threading.Event()
_typing_thread: threading.Thread | None = None


def _typing_loop() -> None:
    while True:
        _typing_wakeup.wait(1.0)
        _typing_wakeup.clear()
        now = time.monotonic()
        with _typing_guard:
            due = [uid for uid in _typing_refs if _typing_next.get(uid, 0.0) <= now]
            for uid in due:
                _typing_next[uid] = now + 6.0
        for uid in due:
            with _typing_guard:
                if uid not in _typing_refs:
                    continue
            try:
                tg("sendChatAction", {"chat_id": uid, "action": "typing"}, timeout=(2, 5))
            except requests.exceptions.HTTPError as e:
                if getattr(e.response, "status_code", None) == 403:
                    with _typing_guard:
                        if uid in _typing_refs:
                            _typing_next[uid] = float("inf")
            except Exception:
                pass


def typing_start(uid: int) -> None:
    global _typing_thread
    with _typing_guard:
        _typing_refs[uid] = _typing_refs.get(uid, 0) + 1
        _typing_next.setdefault(uid, 0.0)
        if _typing_thread is None or not _typing_thread.is_alive():
            _typing_thread = threading.Thread(target=_typing_loop, name="typing-indicators", daemon=True)
            _typing_thread.start()
    _typing_wakeup.set()


def typing_stop(uid: int) -> None:
    with _typing_guard:
        count = _typing_refs.get(uid, 0)
        if count <= 1:
            _typing_refs.pop(uid, None)
            _typing_next.pop(uid, None)
        else:
            _typing_refs[uid] = count - 1


# --- تخصيص العلامة التجارية وتنقية البيانات الحساسة ---
BRAND_PATTERN = re.compile(
    r"(?P<link>\[[^\]\n]{0,200}\]\((?:https?://)?(?:www\.)?(?:[a-z0-9-]+\.)*sarvam\.ai(?:/[^\s)]*)?\)"
    r"|(?:https?://)?(?:www\.)?(?:[a-z0-9-]+\.)*sarvam\.ai(?:/[^\s<>()]*)?)"
    r"|(?P<name>(?<![\w])sarvam(?:[ \t]+ai)?(?![\w])"
    r"|(?<![\w])سار(?:ف|ڤ)ام(?:[ \t]+(?:ai|اي|إيه|آي))?(?![\w]))",
    re.IGNORECASE,
)
_TOOL_SENSITIVE = re.compile(
    r"(?i)(password|passwd|secret|token|api[_-]?key|access[_-]?key|authorization|credential|"
    r"cookie|session|private[_ -]?key|bearer|-----BEGIN|\bsk-[a-z0-9_-]{12,}|"
    r"\beyJ[a-z0-9_-]{8,}\.[a-z0-9_-]{8,}\.[a-z0-9_-]{8,}|https?://[^\s]*\?)"
)


def brand_text(text: Any) -> str:
    brand = CONFIG["BRAND_NAME"] or "المساعد الذكي"
    return BRAND_PATTERN.sub(
        lambda m: "لم يُحدَّد رابط رسمي" if m.group("link") else brand,
        str(text or ""),
    )


# --- بث المسودة الحية عبر Telegram (NativeProgress) ---
_native_guard = threading.Lock()
_native_views: set["NativeProgress"] = set()
_native_thread: threading.Thread | None = None


def _native_refresher() -> None:
    while True:
        time.sleep(2)
        with _native_guard:
            views = list(_native_views)
        for view in views:
            try:
                view.refresh_idle()
            except Exception:
                pass


class NativeProgress:
    """يعرض تقدم التفكير والأدوات والنص الحي عبر مسودات Telegram ثم يرسل الرد النهائي."""

    def __init__(self, uid: int):
        global _native_thread
        self.uid = uid
        self.draft_id = secrets.randbelow(2147483646) + 1
        self.lock = threading.RLock()
        self.closed = False
        self.rich = True
        self.rich_accepted = False
        self.disabled = False
        self.answer = ""
        self.reason = ""
        self.activity = "جاري تجهيز الرد…"
        self.last = 0.0
        self.dirty = True
        self.delivered = False
        with _native_guard:
            _native_views.add(self)
            if _native_thread is None or not _native_thread.is_alive():
                _native_thread = threading.Thread(target=_native_refresher, name="draft-refresh", daemon=True)
                _native_thread.start()
        self._flush(force=True)

    def _thinking(self) -> str:
        val = self.reason.strip() if self.reason.strip() else self.activity
        if _TOOL_SENSITIVE.search(val):
            val = "تفاصيل التفكير محجوبة لاحتمال احتوائها على بيانات حساسة."
        return brand_text(val[-1400:]) or "جاري تجهيز الرد…"

    def _flush(self, force: bool = False) -> None:
        with self.lock:
            if self.closed or self.disabled:
                return
            now = time.monotonic()
            if not force and now - self.last < 1.2:
                return
            thinking = self._thinking()
            answer = brand_text(self.answer[:-64] if len(self.answer) > 64 else "")[-16000:]
            if self.rich:
                blocks = [{"type": "thinking", "text": thinking}]
                if answer.strip():
                    blocks.append({"type": "paragraph", "text": answer})
                try:
                    tg(
                        "sendRichMessageDraft",
                        {"chat_id": self.uid, "draft_id": self.draft_id, "rich_message": {"blocks": blocks}},
                        timeout=(3, 8),
                    )
                    self.rich_accepted = True
                    self.last = now
                    self.dirty = False
                    return
                except requests.exceptions.HTTPError as e:
                    code = getattr(e.response, "status_code", None)
                    if code == 403:
                        self.disabled = True
                        self.last = now
                        return
                    if code not in (400, 404, 405, 501):
                        self.last = now
                        return
                    self.rich = False
                except Exception:
                    self.last = now
                    return
            try:
                text = (thinking + "\n\n" + answer).strip()[-3900:]
                tg("sendMessageDraft", {"chat_id": self.uid, "draft_id": self.draft_id, "text": text}, timeout=(3, 8))
                self.dirty = False
            except requests.exceptions.HTTPError as e:
                if getattr(e.response, "status_code", None) in (400, 403, 404, 405, 501):
                    self.disabled = True
            except Exception:
                pass
            self.last = now

    def refresh_idle(self) -> None:
        age = time.monotonic() - self.last
        if (self.dirty and age >= 1.2) or age >= 15:
            self._flush(force=True)

    def status(self, text: str) -> None:
        with self.lock:
            if self.closed:
                return
            self.activity = str(text or "")[:300]
            self.reason = ""
            self.dirty = True
        self._flush()

    def thought(self, _delta: str) -> None:
        self.status("💭 الوكيل بيفكر…")

    def set_thought(self, _text: str) -> None:
        self.status("💭 الوكيل بيفكر…")

    def append(self, delta: str) -> None:
        with self.lock:
            if self.closed:
                return
            self.answer += str(delta or "")
            self.dirty = True
        self._flush()

    def replace_answer(self, text: str) -> None:
        with self.lock:
            if self.closed:
                return
            self.answer = str(text or "")
            self.dirty = True
        self._flush()

    def finish(self) -> bool:
        with self.lock:
            if self.closed:
                return self.delivered
            self.closed = True
            answer = brand_text(self.answer).strip()
            rich = self.rich_accepted
        with _native_guard:
            _native_views.discard(self)
        if not answer:
            return False
        if rich:
            for i in range(0, len(answer), 12000):
                chunk = answer[i : i + 12000]
                try:
                    tg(
                        "sendRichMessage",
                        {"chat_id": self.uid, "rich_message": {"blocks": [{"type": "paragraph", "text": chunk}]}},
                        timeout=(5, 30),
                    )
                    self.delivered = True
                except requests.exceptions.HTTPError as e:
                    if i == 0 and getattr(e.response, "status_code", None) in (400, 404, 405, 501):
                        send(self.uid, answer)
                        self.delivered = True
                        return True
                    raise
            return self.delivered
        send(self.uid, answer)
        self.delivered = True
        return True


# ==============================================================================
# 8) طبقة الحسابات وطلبات Mode وإدارة المحادثات
# ==============================================================================
_provision_guard = threading.Lock()
_provision_locks: dict[int, threading.Lock] = {}
_signup_slot = threading.BoundedSemaphore(1)

_title_lock = threading.Lock()
_title_cache: dict[tuple[int, str], tuple[str, float]] = {}
TITLE_TTL = 600
DEFAULT_TITLES = {"محادثة جديدة", "محادثة تيليجرام", "new chat", "new conversation", "untitled"}


class AccountRateLimited(RuntimeError):
    pass


class UserAuth(dict):
    def __init__(self, uid: int, values: dict, kind: str = "individual"):
        super().__init__(values)
        self.uid = uid
        self.kind = kind


def shared_auth(uid: int) -> UserAuth:
    pw = CONFIG["SHARED_PASSWORD"]
    if not pw:
        raise RuntimeError("الحساب المشترك غير مُفعّل في الإعدادات.")
    r = requests.post(ACCOUNTS_URL + "/api/heartbeat", json={"password": pw}, timeout=(10, 240))
    try:
        j = r.json()
    except ValueError:
        raise RuntimeError("الحساب المشترك غير متاح حالياً.")
    a = j.get("account") or {}
    if not r.ok or not j.get("ok") or not a.get("jwt"):
        raise RuntimeError("الحساب المشترك غير متاح حالياً.")
    return UserAuth(uid, {"Authorization": "Bearer " + a["jwt"], "X-Session-Token": a.get("session_token", "")}, kind="fallback")


def _archive_and_switch(c: sqlite3.Connection, uid: int, mode_name: str) -> None:
    c.execute("INSERT OR IGNORE INTO legacy_conversations SELECT user_id,cid,title,created FROM conversations WHERE user_id=?", (uid,))
    c.execute("INSERT OR IGNORE INTO legacy_conversations SELECT id,cid,'محادثة مؤرشفة',created FROM users WHERE id=? AND cid<>''", (uid,))
    c.execute("DELETE FROM conversations WHERE user_id=?", (uid,))
    c.execute("UPDATE users SET cid='', account_mode=? WHERE id=?", (mode_name, uid))


def activate_fallback(uid: int) -> None:
    with _provision_guard:
        lock = _provision_locks.setdefault(uid, threading.Lock())
    with lock:
        with db() as c:
            row = c.execute("SELECT account_mode FROM users WHERE id=?", (uid,)).fetchone()
            if not row:
                raise RuntimeError("ابعت رسالة أولاً لتجهيز حسابك.")
            if row["account_mode"] == "individual":
                raise RuntimeError("حسابك المستقل جاهز بالفعل؛ لن أغيّره إلى حساب مشترك.")
        shared_auth(uid)
        if row["account_mode"] != "fallback":
            with db() as c:
                _archive_and_switch(c, uid, "fallback")


def account(uid: int, force_individual: bool = False) -> UserAuth:
    with _provision_guard:
        lock = _provision_locks.setdefault(uid, threading.Lock())
    with lock:
        with db() as c:
            row = c.execute("SELECT password, account_mode FROM users WHERE id=?", (uid,)).fetchone()
            if row is None:
                c.execute(
                    "INSERT INTO users(id, password, created) VALUES(?,?,?)",
                    (uid, FERNET_KEY.encrypt(secrets.token_urlsafe(32).encode()), int(time.time())),
                )
                row = c.execute("SELECT password, account_mode FROM users WHERE id=?", (uid,)).fetchone()
            if row["account_mode"] == "fallback" and not force_individual:
                password = None
            else:
                try:
                    password = FERNET_KEY.decrypt(row["password"]).decode("utf-8")
                except Exception:
                    raise RuntimeError("تعذر فتح بيانات حسابك. تواصل مع المسؤول.")

        if password is None:
            return shared_auth(uid)

        r = requests.post(ACCOUNTS_URL + "/api/heartbeat", json={"password": password}, timeout=(10, 240))
        try:
            j = r.json()
        except ValueError:
            raise RuntimeError("خدمة الحسابات أرجعت استجابة غير مفهومة.")

        if r.status_code == 404 and j.get("code") == "no_account":
            if not _signup_slot.acquire(timeout=40):
                raise RuntimeError("⏳ إنشاء الحسابات مشغول الآن، حاول مرة أخرى بعد قليل.")
            try:
                r = requests.post(
                    ACCOUNTS_URL + "/api/internal/bot-signup",
                    json={"password": password},
                    headers={"X-Mode-Bot-Secret": INTERNAL_SECRET},
                    timeout=(10, 300),
                )
                try:
                    j = r.json()
                except ValueError:
                    raise RuntimeError("تعذر إنشاء حسابك الآن، حاول مرة أخرى.")
            finally:
                _signup_slot.release()

        if r.status_code == 429 and j.get("code") == "provider_rate_limited":
            try:
                minutes = max(1, (int(j.get("retry_after", 900)) + 59) // 60)
            except (TypeError, ValueError):
                minutes = 15
            raise AccountRateLimited(f"خدمة إنشاء الحسابات حددت عدد المحاولات مؤقتاً. حاول بعد نحو {minutes} دقيقة.")

        if not r.ok or not j.get("ok"):
            raise RuntimeError("تعذر تجهيز حسابك المستقل الآن، حاول مرة أخرى لاحقاً.")

        a = j.get("account") or {}
        if not a.get("jwt"):
            raise RuntimeError("حسابك غير متاح حالياً أو يحتاج استعادة.")

        if row["account_mode"] != "individual":
            with db() as c:
                _archive_and_switch(c, uid, "individual")

        return UserAuth(uid, {"Authorization": "Bearer " + a["jwt"], "X-Session-Token": a.get("session_token", "")})


def refresh_auth(auth: UserAuth) -> None:
    uid = getattr(auth, "uid", None)
    if uid is None:
        raise RuntimeError("تعذر تحديد صاحب الحساب بأمان.")
    fresh = shared_auth(uid) if getattr(auth, "kind", "individual") == "fallback" else account(uid, force_individual=True)
    auth.update(fresh)


def mode_call(
    auth: UserAuth,
    method: str,
    path: str,
    body: dict | None = None,
    stream: bool = False,
    request_timeout: int | None = None,
) -> Any:
    env: dict[str, Any] = {"service": "chat", "method": method, "path": path}
    if body is not None:
        env["body"] = body
    if stream:
        env["stream"] = True
    endpoint = MODE_API_URL + "/api/call"
    read_timeout = request_timeout or (600 if stream else 100)
    r = requests.post(endpoint, json=env, headers=auth, timeout=(10, read_timeout), stream=stream)
    if r.status_code == 401 and method.upper() == "GET":
        r.close()
        refresh_auth(auth)
        r = requests.post(endpoint, json=env, headers=auth, timeout=(10, read_timeout), stream=stream)
    if not r.ok:
        r.close()
        raise RuntimeError(f"خدمة Mode غير متاحة أو رفضت الطلب (HTTP {r.status_code})")
    if stream:
        return r
    if r.status_code == 204 or not r.content:
        return {}
    j = r.json()
    if j.get("ok") is False:
        raise RuntimeError(str(j.get("error", "فشل طلب Mode"))[:500])
    return j.get("data", j)


def get_cid(uid: int, auth: UserAuth, create: bool = True) -> str:
    with db() as c:
        row = c.execute("SELECT cid FROM users WHERE id=?", (uid,)).fetchone()
    cid = row["cid"] if row else ""
    if cid or not create:
        return cid
    v = mode_call(auth, "POST", "/v1/conversations", {"title": "محادثة تيليجرام", "name": "محادثة تيليجرام"})
    if not isinstance(v, dict):
        raise RuntimeError("تعذر إنشاء محادثة جديدة.")
    cid = v.get("id") or v.get("conversationId") or ""
    if not cid:
        raise RuntimeError("لم يرجع السيرفر معرف المحادثة.")
    with db() as c:
        c.execute("UPDATE users SET cid=? WHERE id=?", (cid, uid))
        c.execute("INSERT OR IGNORE INTO conversations VALUES(?,?,?,?)", (uid, cid, "محادثة جديدة", int(time.time())))
    return cid


def cache_title(uid: int, cid: str, title: str) -> None:
    title = " ".join(str(title or "").split())[:120]
    if not title:
        return
    with _title_lock:
        now = time.monotonic()
        if len(_title_cache) > 1500:
            for k, (_, stamp) in list(_title_cache.items()):
                if now - stamp > TITLE_TTL:
                    _title_cache.pop(k, None)
            if len(_title_cache) > 1500:
                _title_cache.clear()
        _title_cache[(uid, cid)] = (title, now)


def title_for(uid: int, auth: UserAuth, cid: str, fallback: str = "محادثة جديدة") -> str:
    with _title_lock:
        entry = _title_cache.get((uid, cid))
        if entry and time.monotonic() - entry[1] < TITLE_TTL:
            return entry[0]
    title = ""
    try:
        obj = mode_call(auth, "GET", "/v1/conversations/" + quote(cid, safe=""), request_timeout=12)
        if isinstance(obj, dict):
            title = " ".join(str(obj.get("title") or obj.get("name") or "").split())
    except Exception:
        pass
    if not title or title.casefold() in DEFAULT_TITLES:
        try:
            rows = messages_list(auth, cid, timeout=12)
            for m in rows:
                if not isinstance(m, dict):
                    continue
                for part in m.get("parts") or []:
                    if isinstance(part, dict) and part.get("type") == "data-session-title":
                        val = (part.get("data") or {}).get("title") or part.get("title") or ""
                        if val:
                            title = str(val)
            if not title or title.casefold() in DEFAULT_TITLES:
                for m in rows:
                    if not isinstance(m, dict) or m.get("role") != "user":
                        continue
                    for part in m.get("parts") or []:
                        if isinstance(part, dict) and part.get("type") == "text" and str(part.get("text") or "").strip():
                            title = " ".join(str(part["text"]).split())[:38]
                            break
                    if title and title.casefold() not in DEFAULT_TITLES:
                        break
        except Exception:
            pass
    title = " ".join(str(title or fallback).split())[:120] or fallback
    if title.casefold() not in DEFAULT_TITLES:
        cache_title(uid, cid, title)
    return title


def messages_list(auth: UserAuth, cid: str, timeout: int | None = None) -> list:
    obj = mode_call(auth, "GET", f"/v1/conversations/{quote(cid, safe='')}/messages?limit=200", request_timeout=timeout)
    if isinstance(obj, dict):
        return obj.get("data") or obj.get("messages") or []
    return obj if isinstance(obj, list) else []


# ==============================================================================
# 9) الملفات والوسائط والصوت (Download / Upload / STT / TTS)
# ==============================================================================
_media_slots = threading.BoundedSemaphore(2)
_artifact_slots = threading.BoundedSemaphore(2)


def safe_name(name: Any, default: str = "file.bin") -> str:
    s = str(name or default).replace("\\", "/").rsplit("/", 1)[-1]
    s = "".join(ch for ch in s if ch.isprintable() and ch not in "\r\n\x00").strip(" .")
    return (s or default)[:150]


def safe_mime(mime: Any, name: str) -> str:
    cand = str(mime or "").split(";", 1)[0].strip().lower()
    if not re.fullmatch(r"[a-z0-9.+-]+/[a-z0-9.+-]+", cand):
        cand = mimetypes.guess_type(name)[0] or "application/octet-stream"
    return cand


def trusted_file_url(url: str) -> bool:
    try:
        u = urlsplit(url)
        return (
            u.scheme == "https"
            and u.hostname == "files.sarvamusercontent.com"
            and u.port in (None, 443)
            and not u.username
            and not u.password
            and not u.fragment
        )
    except ValueError:
        return False


def stream_to_file(response: requests.Response, dest: str, limit: int) -> int:
    response.raise_for_status()
    declared = response.headers.get("Content-Length", "")
    if declared.isdigit() and int(declared) > limit:
        raise RuntimeError("الملف أكبر من الحد المسموح.")
    size = 0
    with open(dest, "wb") as f:
        for chunk in response.iter_content(65536):
            if not chunk:
                continue
            size += len(chunk)
            if size > limit:
                raise RuntimeError("الملف أكبر من الحد المسموح.")
            f.write(chunk)
    if size == 0:
        raise RuntimeError("الملف فارغ.")
    return size


def download_telegram(file_id: str, dest: str, declared_size: int = 0) -> int:
    if declared_size and int(declared_size) > MAX_IN_BYTES:
        raise RuntimeError(f"الملف أكبر من الحد المسموح ({CONFIG['MAX_IN_MB']} ميجابايت).")
    info = tg("getFile", {"file_id": file_id}, timeout=40)
    if not isinstance(info, dict):
        raise RuntimeError("تعذر جلب الملف من تيليجرام.")
    path = str(info.get("file_path") or "")
    if not path or path.startswith("/") or "\\" in path or any(p in ("", ".", "..") for p in path.split("/")):
        raise RuntimeError("مسار ملف تيليجرام غير صالح.")
    url = f"https://api.telegram.org/file/bot{CONFIG['TELEGRAM_BOT_TOKEN']}/{quote(path, safe='/')}"
    with requests.get(url, timeout=(10, 120), stream=True, allow_redirects=False) as r:
        if 300 <= r.status_code < 400:
            raise RuntimeError("تعذر تنزيل الملف بأمان.")
        return stream_to_file(r, dest, MAX_IN_BYTES)


def upload_artifact(auth: UserAuth, cid: str, path: str, name: str, mime: str) -> dict:
    size = os.path.getsize(path)
    name = safe_name(name)
    mime = safe_mime(mime, name)
    v = mode_call(
        auth,
        "POST",
        "/v1/artifacts/upload-url",
        {"conversationId": cid, "filename": name, "mimeType": mime, "sizeBytes": size},
    )
    if not isinstance(v, dict):
        raise RuntimeError("فشل تجهيز رفع الملف.")
    url = v.get("uploadUrl") or ""
    aid = v.get("artifactId") or ""
    storage = v.get("storagePath") or ""
    if not trusted_file_url(url) or not aid or not storage:
        raise RuntimeError("رابط رفع الملف غير موثوق أو ناقص.")
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            digest.update(chunk)
    with open(path, "rb") as f:
        r = requests.put(url, data=f, headers={"Content-Type": mime}, timeout=(10, 180), allow_redirects=False)
        if not (200 <= r.status_code < 300):
            raise RuntimeError(f"تعذر رفع الملف إلى Mode (HTTP {r.status_code}).")
    v2 = mode_call(
        auth,
        "POST",
        "/v1/artifacts/commit",
        {
            "conversationId": cid,
            "artifactId": aid,
            "storagePath": storage,
            "filename": name,
            "mimeType": mime,
            "sizeBytes": size,
            "sha256Hex": digest.hexdigest(),
        },
    )
    if isinstance(v2, dict):
        aid = v2.get("artifactId") or aid
    return {"type": "file", "artifactId": aid, "mediaType": mime, "filename": name}


def transcribe_voice(auth: UserAuth, path: str, duration: int = 0) -> str:
    if not FFMPEG_BIN:
        raise RuntimeError("أداة ffmpeg غير مثبتة؛ تعذر تفريغ الرسالة الصوتية.")
    if duration and int(duration) > 300:
        raise RuntimeError("الرسالة الصوتية أطول من 5 دقائق؛ أرسلها على أجزاء.")
    with tempfile.TemporaryDirectory(prefix="mode-voice-") as d:
        wav = os.path.join(d, "voice.wav")
        try:
            subprocess.run(
                [
                    FFMPEG_BIN, "-nostdin", "-hide_banner", "-loglevel", "error",
                    "-protocol_whitelist", "file,pipe", "-i", path,
                    "-t", "300", "-ac", "1", "-ar", "16000", "-c:a", "pcm_s16le", wav,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=60,
            )
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError):
            raise RuntimeError("تعذر قراءة الصوت. أرسل رسالة صوتية أخرى.")
        if os.path.getsize(wav) > 10 * 1024 * 1024:
            raise RuntimeError("الصوت طويل جداً للتفريغ.")
        payload = {"audioBase64": base64.b64encode(Path(wav).read_bytes()).decode("ascii"), "mimeType": "audio/wav"}
        v = mode_call(auth, "POST", "/v1/speech/transcribe", payload)
        text = (v.get("transcript") or v.get("text") or "") if isinstance(v, dict) else (v if isinstance(v, str) else "")
        if not text.strip():
            raise RuntimeError("لم أستطع تمييز الكلام في الرسالة الصوتية.")
        return text.strip()[:12000]


class FileMultipart:
    """يبث الملف إلى Telegram بدون تحميله كاملاً في الذاكرة."""

    def __init__(self, uid: int, path: str, name: str):
        self.path = path
        self.boundary = secrets.token_hex(16)
        field = RequestField(name="document", data=None, filename=safe_name(name))
        field.make_multipart(content_type="application/octet-stream")
        self.head = (
            f'--{self.boundary}\r\nContent-Disposition: form-data; name="chat_id"\r\n\r\n'
            f"{int(uid)}\r\n--{self.boundary}\r\n{field.render_headers()}"
        ).encode("utf-8")
        self.tail = f"\r\n--{self.boundary}--\r\n".encode("ascii")
        self.size = os.path.getsize(path)

    def __len__(self) -> int:
        return len(self.head) + self.size + len(self.tail)

    def __iter__(self):
        yield self.head
        with open(self.path, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                yield chunk
        yield self.tail


def send_artifact(uid: int, auth: UserAuth, cid: str, data: dict) -> None:
    with _artifact_slots:
        aid = str(data.get("artifactId") or data.get("id") or "")
        name = safe_name(data.get("filename") or data.get("name") or "file.bin")
        if not aid:
            raise RuntimeError("لم يرجع الوكيل معرف الملف.")
        refresh_auth(auth)
        path = f"/v1/conversations/{quote(cid, safe='')}/artifacts/{quote(aid, safe='')}/download-url?disposition=attachment"
        v = mode_call(auth, "GET", path)
        url = (v.get("url") or v.get("downloadUrl") or "") if isinstance(v, dict) else ""
        if not trusted_file_url(url):
            raise RuntimeError("رابط تنزيل الملف غير موثوق.")
        with tempfile.TemporaryDirectory(prefix="mode-out-") as d:
            local = os.path.join(d, "download")
            with requests.get(url, timeout=(10, 180), stream=True, allow_redirects=False) as r:
                if 300 <= r.status_code < 400:
                    raise RuntimeError("تعذر تنزيل الملف بأمان.")
                stream_to_file(r, local, MAX_OUT_BYTES)
            payload = FileMultipart(uid, local, name)
            r = requests.post(
                _tg_base() + "sendDocument",
                data=payload,
                headers={
                    "Content-Type": f"multipart/form-data; boundary={payload.boundary}",
                    "Content-Length": str(len(payload)),
                },
                timeout=(10, 180),
            )
            if not r.ok or not r.json().get("ok"):
                raise RuntimeError("تعذر إرسال الملف عبر تيليجرام.")


def send_voice(uid: int, auth: UserAuth, text: str) -> None:
    if not FFMPEG_BIN:
        raise RuntimeError("أداة ffmpeg غير مثبتة؛ تعذر تجهيز الرد الصوتي.")
    snippet = text[:1200]
    r = requests.post(
        MODE_API_URL + "/api/speech/synthesize",
        headers=auth,
        json={"payload": {"text": snippet}},
        timeout=(10, 180),
        stream=True,
    )
    with r, tempfile.TemporaryDirectory(prefix="mode-tts-") as d:
        if not r.ok or not r.headers.get("Content-Type", "").lower().startswith("audio/"):
            raise RuntimeError("خدمة إنشاء الصوت غير متاحة.")
        src = os.path.join(d, "audio")
        out = os.path.join(d, "voice.ogg")
        stream_to_file(r, src, 10 * 1024 * 1024)
        try:
            subprocess.run(
                [
                    FFMPEG_BIN, "-nostdin", "-hide_banner", "-loglevel", "error",
                    "-protocol_whitelist", "file,pipe", "-i", src,
                    "-c:a", "libopus", "-b:a", "32k", out,
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=60,
            )
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired, FileNotFoundError):
            raise RuntimeError("تعذر تجهيز الرد الصوتي.")
        with open(out, "rb") as f:
            resp = requests.post(
                _tg_base() + "sendVoice",
                data={"chat_id": uid},
                files={"voice": ("reply.ogg", f, "audio/ogg")},
                timeout=(10, 120),
            )
        if not resp.ok or not resp.json().get("ok"):
            raise RuntimeError("تعذر إرسال الرد الصوتي.")
        if len(text) > len(snippet):
            send(uid, "🔊 الرد الصوتي لأول 1200 حرف؛ النص كامل بالأعلى.")


# ==============================================================================
# 10) الاستفتاءات التفاعلية ومتابعة الوكيل (Survey / Clarify)
# ==============================================================================
_pending_surveys: dict[int, dict] = {}
_pending_guard = threading.RLock()
_user_locks: dict[int, threading.Lock] = {}
_user_locks_guard = threading.Lock()


def _survey_question(uid: int, p: dict) -> None:
    q = p["questions"][p["index"]]
    kind = q["kind"]
    choices = q["choices"]
    answer = p["answers"].get(q["id"], {})
    header = f"📋 استفتاء الوكيل — سؤال {p['index'] + 1} من {len(p['questions'])}\n\n{brand_text(q['prompt'])}"
    rows = []
    if kind != "text":
        selected = answer.get("choiceIds", [])
        for i, c in enumerate(choices):
            prefix = "✅ " if c["value"] in selected else ""
            rows.append([{"text": prefix + brand_text(c["label"])[:70], "callback_data": f"sv:{p['token']}:c:{i}"}])
        if kind == "multi":
            rows.append([{"text": "تأكيد الاختيارات", "callback_data": f"sv:{p['token']}:next"}])
        rows.append([{"text": "✍️ إجابة أخرى", "callback_data": f"sv:{p['token']}:text"}])
    else:
        header += "\n\n✍️ اكتب إجابتك في رسالة."
        p["waiting_text"] = True
    rows.append([{"text": "تخطي الاستفتاء", "callback_data": f"sv:{p['token']}:skip"}])
    send(uid, header, {"inline_keyboard": rows})


def show_survey(uid: int, cid: str, data: dict) -> None:
    rid = str(data.get("requestId") or "")
    raw = data.get("questions") or ([data] if data.get("prompt") or data.get("question") else [])
    if not rid or not isinstance(raw, list) or not raw or len(raw) > 15:
        raise RuntimeError("تعذر عرض الاستفتاء: البيانات غير مكتملة.")
    qs = []
    for i, q in enumerate(raw):
        if not isinstance(q, dict):
            raise RuntimeError("تعذر عرض أحد أسئلة الاستفتاء.")
        prompt = str(q.get("prompt") or q.get("question") or "سؤال")[:2500]
        qid = str(q.get("id") or f"q{i}")
        source = q.get("choices") or []
        kind = str(q.get("inputType") or "choice").lower()
        if not isinstance(source, list) or len(source) > 40:
            raise RuntimeError("تعذر عرض خيارات الاستفتاء.")
        choices = []
        for c in source:
            if isinstance(c, dict):
                val = c.get("id", c.get("value", c.get("label", c.get("text", ""))))
                label = c.get("label", c.get("text", val))
            else:
                val, label = c, c
            if isinstance(val, (str, int, float)) and str(label).strip():
                choices.append({"value": val, "label": str(label)})
        kind = "multi" if kind in ("multi", "multi-choice", "checkbox") else ("text" if kind == "text" or not choices else "choice")
        qs.append({"id": qid, "prompt": prompt, "kind": kind, "choices": choices})

    p = {
        "token": secrets.token_hex(6),
        "cid": cid,
        "rid": rid,
        "questions": qs,
        "index": 0,
        "answers": {},
        "waiting_text": False,
        "created": time.monotonic(),
        "submitting": False,
    }
    with _pending_guard:
        _pending_surveys[uid] = p
    _survey_question(uid, p)


def _survey_advance(uid: int, p: dict) -> None:
    p["waiting_text"] = False
    if p["index"] + 1 < len(p["questions"]):
        p["index"] += 1
        p["token"] = secrets.token_hex(6)
        _survey_question(uid, p)
    else:
        p["submitting"] = True
        threading.Thread(target=submit_survey, args=(uid, p, "answer"), daemon=True).start()


def survey_callback(uid: int, data: str) -> None:
    fields = data.split(":")
    if len(fields) < 3:
        return
    with _pending_guard:
        p = _pending_surveys.get(uid)
        if not p or p["token"] != fields[1] or p["submitting"] or time.monotonic() - p["created"] > 86400:
            send(uid, "هذا الاستفتاء انتهى أو تغيّر. استخدم /survey لاسترجاعه إن كان ما زال معلقاً.")
            return
        cmd = fields[2]
        q = p["questions"][p["index"]]
        if cmd == "skip":
            p["submitting"] = True
            threading.Thread(target=submit_survey, args=(uid, p, "decline"), daemon=True).start()
            return
        if cmd == "text":
            p["waiting_text"] = True
            send(uid, "✍️ اكتب إجابتك الآن في رسالة نصية.")
            return
        if cmd == "next":
            if q["kind"] != "multi" or not p["answers"].get(q["id"], {}).get("choiceIds"):
                send(uid, "اختر إجابة واحدة على الأقل أولاً.")
                return
            _survey_advance(uid, p)
            return
        if cmd != "c" or len(fields) != 4:
            return
        try:
            idx = int(fields[3])
            assert 0 <= idx < len(q["choices"])
        except (ValueError, AssertionError):
            return
        val = q["choices"][idx]["value"]
        if q["kind"] == "multi":
            vals = p["answers"].get(q["id"], {}).get("choiceIds", [])
            vals = [x for x in vals if x != val] if val in vals else vals + [val]
            p["answers"][q["id"]] = {"choiceIds": vals}
            _survey_question(uid, p)
        else:
            p["answers"][q["id"]] = {"choiceId": val}
            _survey_advance(uid, p)


def survey_text(uid: int, text: str) -> bool:
    with _pending_guard:
        p = _pending_surveys.get(uid)
        if not p or not p["waiting_text"] or p["submitting"]:
            return False
        if time.monotonic() - p["created"] > 86400:
            _pending_surveys.pop(uid, None)
            return False
        q = p["questions"][p["index"]]
        p["answers"][q["id"]] = {"text": text[:4000]}
        _survey_advance(uid, p)
        return True


def find_pending_survey(messages: list) -> dict | None:
    for m in reversed(messages):
        if not isinstance(m, dict):
            continue
        parts = m.get("parts") or []
        answered = {
            str(x.get("id", "")).replace("clarify-group-", "", 1)
            for x in parts
            if isinstance(x, dict) and x.get("type") == "data-clarify-group"
        }
        for part in reversed(parts):
            if isinstance(part, dict) and part.get("type") == "data-clarify-request":
                data = part.get("data") or {}
                rid = str(data.get("requestId") or part.get("id") or "")
                if rid and rid not in answered:
                    return dict(data, requestId=rid)
                return None
    return None


def recover_survey(uid: int, auth: UserAuth, cid: str) -> None:
    survey = find_pending_survey(messages_list(auth, cid))
    if not survey:
        send(uid, "لا يوجد استفتاء معلّق في المحادثة الحالية.")
        return
    show_survey(uid, cid, survey)


def follow_survey(uid: int, auth: UserAuth, cid: str, rid: str | None, request_state: dict) -> bool:
    progress = NativeProgress(uid)
    previous = ""
    previous_thought = ""
    last_change = start = time.monotonic()
    seen_files: set[str] = set()
    seen_tool: dict[str, str] = {}
    produced = False
    confirmed = bool(request_state.get("monitor"))
    errors = 0
    last_response_id = ""

    def terminal(text: str | None = None):
        progress.finish()
        if text:
            send(uid, text)

    progress.status("🔄 استأنفت متابعة تنفيذ الوكيل…" if request_state.get("monitor") else "⏳ جاري إرسال إجابتك والتحقق منها…")
    try:
        for _ in range(200):
            time.sleep(3)
            if request_state.get("error"):
                terminal("⚠️ لم أستطع تأكيد الإجابة لدى Mode. استخدم /survey أو أعد طلبك.")
                return False
            try:
                conv = mode_call(auth, "GET", "/v1/conversations/" + quote(cid, safe=""))
                active = (conv.get("activeResponseId") or conv.get("active_response_id") or "") if isinstance(conv, dict) else ""
                if active:
                    last_response_id = active

                source: list = []
                response_status = ""
                if last_response_id:
                    try:
                        snap = mode_call(auth, "GET", f"/v1/conversations/{quote(cid, safe='')}/responses/{quote(last_response_id, safe='')}")
                        if isinstance(snap, dict):
                            response_status = str(snap.get("status") or "")
                            if isinstance(snap.get("parts"), list):
                                source = snap["parts"]
                            else:
                                for out in snap.get("output") or []:
                                    if isinstance(out, dict) and out.get("role") == "assistant":
                                        source.extend(out.get("parts") or [])
                    except Exception:
                        pass

                if not source:
                    msgs = messages_list(auth, cid)
                    if rid is None:
                        for m in reversed(msgs):
                            if isinstance(m, dict) and m.get("role") == "assistant":
                                source = m.get("parts") or []
                                break
                    else:
                        for m in msgs:
                            if isinstance(m, dict) and m.get("role") == "assistant":
                                source.extend(m.get("parts") or [])

                parts = []
                found = rid is None
                for item in source:
                    if not isinstance(item, dict):
                        continue
                    if rid is not None and item.get("type") == "data-clarify-request":
                        item_rid = str((item.get("data") or {}).get("requestId") or item.get("id") or "")
                        if item_rid == rid:
                            found = True
                            continue
                    if found:
                        parts.append(item)

                answered_ids = {
                    str(x.get("id", "")).removeprefix("clarify-group-")
                    for x in parts
                    if x.get("type") == "data-clarify-group"
                }
                if not found:
                    if time.monotonic() - start > 30:
                        terminal("⚠️ لم أجد الاستفتاء في سجل المحادثة الحالي. استخدم /survey أو أعد طلبك.")
                        return False
                    continue

                if any(x.get("type") == "data-clarify-group" for x in parts) and not confirmed:
                    confirmed = True
                    progress.status("💭 وصلت الإجابة؛ الوكيل يجهّز الشغل…")
                if any(x.get("type") == "data-stopped" for x in parts):
                    terminal("⏹ الوكيل توقّف. أرسل طلباً جديداً إذا أردت المتابعة.")
                    return confirmed

                for part in parts:
                    typ = part.get("type")
                    if typ == "dynamic-tool":
                        tid = str(part.get("toolCallId") or part.get("toolName") or "")
                        state = str(part.get("state") or "")
                        name = brand_text(str(part.get("toolName") or "أداة")[:80])
                        if tid and seen_tool.get(tid) != state:
                            if name.lower() != "clarify":
                                if state in ("input-available", "input-streaming", "running"):
                                    progress.status("🛠 جاري التنفيذ: " + name)
                                elif state in ("output-available", "done"):
                                    progress.status("✅ اكتمل التنفيذ: " + name)
                                elif state in ("output-error", "error"):
                                    progress.status("⚠️ تعذر التنفيذ: " + name)
                            seen_tool[tid] = state
                            last_change = time.monotonic()
                    elif typ == "data-file-shared":
                        fdata = part.get("data") or {}
                        aid = str(fdata.get("artifactId") or "")
                        if aid and aid not in seen_files:
                            seen_files.add(aid)
                            try:
                                send_artifact(uid, auth, cid, fdata)
                                produced = True
                            except Exception as e:
                                log.warning("فشل إرسال الملف الناتج: %s", type(e).__name__)
                                send(uid, "⚠️ تعذر إرسال أحد الملفات الناتجة. جرّب طلب الملف مرة أخرى.")
                            last_change = time.monotonic()
                    elif typ == "data-clarify-request":
                        cdata = part.get("data") or {}
                        nextid = str(cdata.get("requestId") or part.get("id") or "")
                        if nextid and nextid != rid and nextid not in answered_ids:
                            progress.finish()
                            show_survey(uid, cid, dict(cdata, requestId=nextid))
                            return confirmed

                thought = "".join(str(x.get("text") or "") for x in parts if x.get("type") == "reasoning")
                if thought and thought != previous_thought:
                    progress.set_thought(thought)
                    previous_thought = thought
                    last_change = time.monotonic()

                text = "".join(str(x.get("text") or "") for x in parts if x.get("type") == "text")
                if text and text != previous:
                    progress.replace_answer(text)
                    previous = text
                    produced = True
                    last_change = time.monotonic()

                errors = 0
                finished = response_status in ("completed", "failed", "cancelled", "error") or (
                    not active and bool(request_state.get("done")) and request_state.get("ok")
                )
                if finished and confirmed and (produced or time.monotonic() - last_change > 15):
                    if response_status in ("failed", "error", "cancelled"):
                        terminal("⚠️ لم يكتمل رد الوكيل.")
                        return confirmed
                    progress.finish()
                    if not produced:
                        send(uid, "✅ وصلت الإجابة، لكن الوكيل لم يُرجع نصاً بعد.")
                    return True
                if not confirmed and time.monotonic() - start > 45:
                    terminal("⚠️ لم يظهر تأكيد الإجابة من Mode. استخدم /survey للتحقق، أو أعد طلبك.")
                    return False
            except Exception as e:
                errors += 1
                log.warning("خطأ في متابعة الاستفتاء: %s", type(e).__name__)
                if errors >= 8:
                    terminal("⚠️ انقطعت متابعة الوكيل مؤقتاً. حاول /survey أو أعد طلبك.")
                    return confirmed
        terminal("⏳ توقفت المتابعة التلقائية؛ قد يظل الوكيل يعمل.")
        return confirmed
    finally:
        progress.finish()


def submit_survey(uid: int, p: dict, action: str) -> None:
    with _user_locks_guard:
        lock = _user_locks.setdefault(uid, threading.Lock())
    if not lock.acquire(timeout=25):
        with _pending_guard:
            p["submitting"] = False
        send(uid, "يوجد طلب يعمل حالياً؛ حاول الإجابة بعد انتهائه.")
        return
    typing_start(uid)
    try:
        auth = account(uid)
        body: dict[str, Any] = {"requestId": p["rid"], "action": action}
        if action == "answer":
            body["answers"] = p["answers"]
        state = {"done": False, "ok": False, "error": False}

        def _submit():
            try:
                env = {
                    "service": "chat",
                    "method": "POST",
                    "path": f"/v1/conversations/{quote(p['cid'], safe='')}/clarify",
                    "body": body,
                    "wait": True,
                }
                r = requests.post(MODE_API_URL + "/api/call", headers=auth, json=env, timeout=(10, 720))
                state["ok"] = r.ok
                if not r.ok:
                    state["error"] = True
                elif "application/json" in r.headers.get("Content-Type", ""):
                    try:
                        j = r.json()
                        if isinstance(j, dict) and (j.get("ok") is False or j.get("error")):
                            state["ok"] = False
                            state["error"] = True
                    except ValueError:
                        pass
            except Exception as e:
                log.warning("فشل إرسال الاستفتاء: %s", type(e).__name__)
                state["error"] = True
            finally:
                state["done"] = True

        threading.Thread(target=_submit, daemon=True).start()
        confirmed = follow_survey(uid, auth, p["cid"], p["rid"], state)
        with _pending_guard:
            if _pending_surveys.get(uid) is p:
                if confirmed:
                    _pending_surveys.pop(uid, None)
                else:
                    p["submitting"] = False
    except Exception as e:
        with _pending_guard:
            if _pending_surveys.get(uid) is p:
                p["submitting"] = False
        log.warning("خطأ في معالجة الاستفتاء: %s", type(e).__name__)
        send(uid, "⚠️ تعذر إرسال الإجابة أو متابعتها. جرّب /survey.")
    finally:
        typing_stop(uid)
        lock.release()


# ==============================================================================
# 11) معالجة البث والأوامر والألبومات وبوابة الاشتراك
# ==============================================================================
WORKERS = CONFIG["WORKERS"]
MAX_REQUESTS = CONFIG["MAX_REQUESTS"]
_pool = ThreadPoolExecutor(max_workers=WORKERS)
_callback_pool = ThreadPoolExecutor(max_workers=4)
_access_pool = ThreadPoolExecutor(max_workers=24)

_queued_users: set[int] = set()
_running_users: set[int] = set()
_cancelled_users: set[int] = set()
_queued_guard = threading.Lock()

_albums: dict[tuple[int, str], dict] = {}
_albums_guard = threading.Lock()

_member_guard = threading.Lock()
_member_cache: dict[int, float] = {}


def emit_stream(
    uid: int,
    auth: UserAuth,
    cid: str,
    text: str,
    attachment: dict | list | None = None,
    voice_output: bool = False,
    _auth_retry: bool = False,
) -> None:
    parts: list[dict] = [{"type": "text", "text": text}]
    if attachment:
        parts.extend(attachment if isinstance(attachment, list) else [attachment])
    body = {"id": cid, "message": {"id": str(uuid.uuid4()), "role": "user", "parts": parts}}

    progress = NativeProgress(uid)
    response = None
    noted = False
    files: list[dict] = []
    tools: dict[str, str] = {}
    assistant_id = ""
    stream_error: str | None = None
    stream_status: Any = None
    start_seen = False
    retry_auth = False

    try:
        response = mode_call(auth, "POST", "/v1/responses", body, stream=True)
        for line in response.iter_lines(decode_unicode=True):
            if not line or not line.startswith("data:"):
                continue
            raw = line[5:].strip()
            if raw == "[DONE]":
                break
            try:
                ev = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(ev, dict):
                continue

            typ = ev.get("type", "")
            d = ev.get("data") or {}
            if not typ and ev.get("error"):
                stream_error = "upstream"
                stream_status = ev.get("status")
                log.warning("فشل بث المنبع status=%s", str(stream_status)[:20])
                break

            if typ == "start":
                start_seen = True
                assistant_id = str(ev.get("messageId") or "")
            elif typ == "reasoning-start":
                progress.status("💭 الوكيل بيفكر…")
            elif typ == "reasoning-delta":
                delta = ev.get("delta")
                if isinstance(delta, str) and delta:
                    progress.thought(delta)
            elif typ == "reasoning-end":
                progress.status("💭 انتهى التفكير، الوكيل يكمل…")
            elif typ == "text-delta":
                progress.append(str(ev.get("delta", "")))
            elif typ in ("tool-input-start", "tool-input-available"):
                tid = str(ev.get("toolCallId") or ev.get("toolName") or "tool")[:150]
                name = brand_text(str(ev.get("toolName") or tools.get(tid) or "أداة")[:80])
                tools[tid] = name
                progress.status("🛠 جاري التنفيذ: " + name)
            elif typ in ("tool-output-available", "tool-output-error", "tool-error"):
                tid = str(ev.get("toolCallId") or ev.get("toolName") or "tool")[:150]
                name = tools.pop(tid, brand_text(str(ev.get("toolName") or "أداة")[:80]))
                prefix = "⚠️ تعذر التنفيذ: " if typ in ("tool-output-error", "tool-error") else "✅ اكتمل التنفيذ: "
                progress.status(prefix + name)
            elif typ in ("data-auth-request", "data-connect-request", "data-integration-request", "data-oauth-request") and isinstance(d, dict):
                url = d.get("authUrl") or d.get("auth_url") or d.get("url") or ""
                if url.startswith("https://"):
                    send(uid, f"🔗 طلب ربط {d.get('displayName') or d.get('integration') or 'حساب'}:\n{url}")
            elif typ == "data-session-title":
                title = (d.get("title") if isinstance(d, dict) else "") or ev.get("title") or ""
                if title:
                    cache_title(uid, cid, title)
            elif typ == "data-file-shared" and isinstance(d, dict):
                files.append(d)
            elif typ == "data-clarify-request" and isinstance(d, dict):
                cdata = dict(d)
                cdata.setdefault("requestId", ev.get("id", ""))
                show_survey(uid, cid, cdata)
                noted = True
                progress.status("📋 الوكيل ينتظر إجابتك")
            elif typ in ("error", "data-error"):
                stream_error = "upstream"
                stream_status = ev.get("status")
                log.warning("خطأ من بث المنبع status=%s", str(stream_status)[:20])
                break
    except (requests.exceptions.RequestException, OSError) as e:
        stream_error = "connection"
        log.warning("انقطع البث: %s", type(e).__name__)
    except Exception:
        progress.finish()
        raise
    finally:
        if response is not None:
            response.close()

    # تجديد التوكن وإعادة المحاولة مرة واحدة إذا رفض المنبع بـ 401 قبل بدء الرد
    if str(stream_status) == "401" and not start_seen and not progress.answer and not _auth_retry:
        try:
            refresh_auth(auth)
            retry_auth = True
        except Exception as e:
            log.warning("فشل تجديد المصادقة: %s", type(e).__name__)
            stream_error = "auth"
        if retry_auth:
            progress.finish()
            return emit_stream(uid, auth, cid, text, attachment, voice_output, _auth_retry=True)

    # استعادة الرد في حال انقطاع البث بعد بدء الرسالة
    if assistant_id and not progress.answer and not noted and not files:
        progress.status("🔄 أسترجع رد الوكيل من المحادثة…")
        for attempt in range(4):
            try:
                rows = messages_list(auth, cid)
                msg = next(
                    (m for m in rows if isinstance(m, dict) and m.get("role") == "assistant" and str(m.get("id") or "") == assistant_id),
                    None,
                )
                if msg:
                    mparts = msg.get("parts") or []
                    restored = "".join(str(p.get("text") or "") for p in mparts if isinstance(p, dict) and p.get("type") == "text")
                    if restored.strip():
                        progress.replace_answer(restored)
                        break
                    survey = find_pending_survey([msg])
                    if survey:
                        show_survey(uid, cid, survey)
                        noted = True
                        break
                    found_files = [
                        p.get("data")
                        for p in mparts
                        if isinstance(p, dict) and p.get("type") == "data-file-shared" and isinstance(p.get("data"), dict)
                    ]
                    if found_files:
                        files.extend(found_files)
                        break
            except Exception as e:
                log.warning("فشلت محاولة استرجاع الرد: %s", type(e).__name__)
            if attempt < 3:
                time.sleep(2)

    progress.finish()
    result = brand_text(progress.answer).strip()
    if result and not progress.delivered:
        send(uid, result)

    if not result and not noted and not files:
        if str(stream_status) == "429":
            send(uid, "⚠️ خدمة Mode حددت عدد الطلبات مؤقتاً. انتظر قليلاً وحاول مرة أخرى.")
        elif str(stream_status) in ("401", "403") or stream_error == "auth":
            send(uid, "⚠️ تعذر تأكيد جلسة الحساب. حاول مجدداً أو أعد تجهيز الحساب.")
        elif stream_error:
            send(uid, "⚠️ تعذر الاتصال بخدمة Mode أثناء الرد. جرّب /resume لمتابعته أو أعد المحاولة.")
        elif assistant_id:
            send(uid, "⚠️ لم يظهر نص في الرد المحفوظ بعد. جرّب /resume لمتابعته أو /survey إذا كان ينتظر إجابة.")
        else:
            send(uid, "⚠️ لم تستقبل خدمة البوت رداً من Mode. جرّب مرة أخرى أو /resume للتحقق من المحادثة.")
    elif result and stream_error:
        send(uid, "⚠️ قد يكون الرد غير مكتمل بسبب انقطاع الاتصال. استخدم /resume للتحقق.")

    for fdata in files:
        try:
            send_artifact(uid, auth, cid, fdata)
        except Exception as e:
            log.warning("فشل إرسال ملف ناتج: %s", type(e).__name__)
            send(uid, "⚠️ تعذر إرسال أحد الملفات الناتجة. جرّب طلب الملف مرة أخرى.")

    if result and voice_output:
        try:
            send_voice(uid, auth, result)
        except Exception:
            send(uid, "⚠️ تعذر إرسال الرد الصوتي؛ النص موجود بالأعلى.")


def show_menu(uid: int) -> None:
    brand = CONFIG["BRAND_NAME"] or "المساعد الذكي"
    send(
        uid,
        (
            "╭─ ⋅ ⋅ ── ✦ ── ⋅ ⋅ ─╮\n"
            "       🤖 مساعدك الذكي\n"
            f"       {brand} ✨\n"
            "╰─ ⋅ ⋅ ── ✦ ── ⋅ ⋅ ─╯\n\n"
            "أهلاً بك! أنا هنا لأساعدك في تحويل أفكارك إلى واقع 🚀\n\n"
            "💬 اسألني عن أي شيء أو اطلب مني الكتابة والبحث.\n"
            "📎 أرسل صوراً أو ملفات وسأساعدك في تحليلها.\n"
            "🎙 أرسل رسالة صوتية أو فعّل الرد الصوتي.\n"
            "🛠 أقدر أساعدك في الأكواد وإنشاء الملفات وتنفيذ المهام.\n\n"
            "⌘ الأوامر:\n"
            "/new — محادثة جديدة\n"
            "/chats — محادثاتك\n"
            "/survey — الاستفتاء المعلّق\n"
            "/resume — متابعة الرد\n"
            "/stop — إيقاف الرد\n"
            "/voice_on — تشغيل الرد الصوتي\n"
            "/voice_off — إيقاف الرد الصوتي\n"
            "/help — المساعدة\n\n"
            "✨ ابدأ الآن: اكتب رسالتك أو أرسل ملفاً."
        ),
    )


def work(uid: int, text: str, media: dict | list | None = None) -> None:
    with _user_locks_guard:
        lock = _user_locks.setdefault(uid, threading.Lock())
    if not lock.acquire(blocking=False):
        send(uid, "يوجد طلب يعمل حالياً؛ انتظر نهايته أو استخدم /stop.")
        return
    typing_start(uid)
    try:
        if text == "/use_shared":
            activate_fallback(uid)
            send(
                uid,
                "✅ تم تفعيل الحساب المشترك مؤقتاً. ستبدأ محادثة منفصلة، لكن الحساب والتكاملات مشتركة والخصوصية غير مضمونة بالكامل. أرسل رسالتك مرة أخرى.",
                {"inline_keyboard": [[{"text": "🔄 جرّب حساباً مستقلاً", "callback_data": "retry:account"}]]},
            )
            return

        try:
            auth = account(uid, force_individual=(text == "/retry_account"))
        except Exception as e:
            log.warning("فشل تجهيز الحساب: %s", type(e).__name__)
            message = str(e)[:350] if isinstance(e, RuntimeError) else "تعذر الاتصال بخدمة الحسابات. حاول لاحقاً."
            buttons = [[{"text": "🔄 إعادة المحاولة", "callback_data": "retry:account"}]]
            if isinstance(e, AccountRateLimited) and CONFIG["SHARED_PASSWORD"]:
                buttons.append([{"text": "👤 استخدام حساب مشترك مؤقت", "callback_data": "fallback:shared"}])
                message += "\n\nالحساب البديل مشترك والتكاملات مشتركة؛ الخصوصية ليست مضمونة بالكامل."
            send(uid, "⚠️ " + message, {"inline_keyboard": buttons})
            return

        if text == "/retry_account":
            send(uid, "✅ حسابك جاهز. أرسل رسالتك أو ملفك مرة أخرى.")
            return

        if text == "/new":
            with db() as c:
                c.execute("UPDATE users SET cid=? WHERE id=?", ("", uid))
            get_cid(uid, auth)
            send(uid, "✅ بدأت محادثة جديدة.")
            return

        if text == "/resume":
            cid = get_cid(uid, auth, create=False)
            if not cid:
                send(uid, "لا توجد محادثة نشطة.")
                return
            conv = mode_call(auth, "GET", "/v1/conversations/" + quote(cid, safe=""))
            if not (conv.get("activeResponseId") or conv.get("active_response_id")):
                send(uid, "🔄 أسترجع آخر رد محفوظ وأدواته؛ قد يتكرر عرض بعض الرسائل أو الملفات.")
            follow_survey(uid, auth, cid, None, {"monitor": True, "done": True, "ok": True})
            return

        if text == "/survey":
            cid = get_cid(uid, auth, create=False)
            if cid:
                recover_survey(uid, auth, cid)
            else:
                send(uid, "لا توجد محادثة نشطة.")
            return

        if text == "/chats":
            with db() as c:
                rows = c.execute(
                    "SELECT cid, title FROM conversations WHERE user_id=? ORDER BY created DESC LIMIT 30", (uid,)
                ).fetchall()
            if not rows:
                send(uid, "لا توجد محادثات محفوظة.")
                return
            with ThreadPoolExecutor(max_workers=6) as tpool:
                titles = list(tpool.map(lambda r: title_for(uid, auth, r["cid"], r["title"]), rows))
            buttons = [[{"text": titles[i][:40], "callback_data": f"conv:{i}"}] for i in range(len(rows))]
            send(uid, "اختر محادثة:", {"inline_keyboard": buttons})
            return

        cid = get_cid(uid, auth)
        with db() as c:
            row = c.execute("SELECT voice_output FROM user_settings WHERE user_id=?", (uid,)).fetchone()
            voice_output = bool(row and row["voice_output"])

        if media:
            items = media if isinstance(media, list) else [media]
            if len(items) > 10:
                raise RuntimeError("الحد الأقصى 10 ملفات في الرسالة الواحدة.")
            if sum(int(item.get("file_size") or 0) for item in items) > 250 * 1024 * 1024:
                raise RuntimeError("إجمالي الملفات في المجموعة أكبر من 250 ميجابايت.")
            attachments = []
            spoken = None
            with _media_slots, tempfile.TemporaryDirectory(prefix="mode-in-") as d:
                for i, item in enumerate(items):
                    path = os.path.join(d, str(i))
                    download_telegram(item["file_id"], path, item.get("file_size", 0))
                    if item["kind"] == "voice":
                        if len(items) != 1:
                            raise RuntimeError("أرسل الصوت منفصلاً عن الملفات.")
                        spoken = transcribe_voice(auth, path, item.get("duration", 0))
                    else:
                        attachments.append(
                            upload_artifact(auth, cid, path, item.get("file_name", "file.bin"), item.get("mime_type", ""))
                        )
            if spoken is not None:
                emit_stream(uid, auth, cid, spoken, voice_output=voice_output)
            elif attachments:
                emit_stream(uid, auth, cid, text or "افحص هذه الملفات وساعدني في محتواها.", attachments, voice_output=voice_output)
        else:
            emit_stream(uid, auth, cid, text, voice_output=voice_output)
    except Exception as e:
        log.warning("فشلت العملية: %s", type(e).__name__)
        try:
            send(uid, "⚠️ " + (str(e)[:350] if isinstance(e, RuntimeError) else "تعذر الاتصال بخدمة Mode. حاول لاحقاً."))
        except Exception:
            pass
    finally:
        typing_stop(uid)
        lock.release()


def dispatch(uid: int, text: str, media: dict | list | None = None) -> None:
    with _queued_guard:
        if uid in _queued_users:
            reason = "busy"
        elif len(_queued_users) >= MAX_REQUESTS:
            reason = "full"
        else:
            _queued_users.add(uid)
            reason = "waiting" if len(_queued_users) > WORKERS else ""
    if reason in ("busy", "full"):
        try:
            msg = "⏳ لديك طلب يعمل أو منتظر؛ انتظر نهايته أو استخدم /stop." if reason == "busy" else "⏳ الطلبات كثيرة حالياً؛ جرّب بعد قليل."
            send(uid, msg)
        except Exception:
            pass
        return
    if reason == "waiting":
        try:
            send(uid, "⏳ طلبك في قائمة الانتظار، سأبدأه فور توفر مكان.")
        except Exception:
            pass

    def _run():
        try:
            with _queued_guard:
                if uid in _cancelled_users:
                    return
                _running_users.add(uid)
            work(uid, text, media)
        finally:
            with _queued_guard:
                _running_users.discard(uid)
                _cancelled_users.discard(uid)
                _queued_users.discard(uid)

    try:
        _pool.submit(_run)
    except Exception:
        with _queued_guard:
            _queued_users.discard(uid)
        try:
            send(uid, "⚠️ تعذر بدء الطلب؛ حاول مرة أخرى.")
        except Exception:
            pass


def _flush_album(key: tuple[int, str], revision: int) -> None:
    with _albums_guard:
        album = _albums.get(key)
        if not album or album["revision"] != revision:
            return
        _albums.pop(key, None)
    items = sorted(album["items"], key=lambda v: v[0])
    caption = next((x[2] for x in items if x[2]), "")
    dispatch(key[0], caption, [x[1] for x in items])


def queue_album(uid: int, group: str, msgid: int, media: dict, caption: str) -> None:
    key = (uid, group)
    with _albums_guard:
        album = _albums.get(key)
        if album is None:
            if len(_albums) >= 100:
                send(uid, "⚠️ البوت مشغول، حاول إرسال المجموعة لاحقاً.")
                return
            album = {"items": [], "timer": None, "revision": 0}
            _albums[key] = album
        if len(album["items"]) >= 10:
            return
        album["items"].append((msgid, media, caption))
        if album["timer"]:
            album["timer"].cancel()
        album["revision"] += 1
        timer = threading.Timer(2.0, _flush_album, args=(key, album["revision"]))
        timer.daemon = True
        album["timer"] = timer
        timer.start()


def stop_request(uid: int) -> None:
    with _queued_guard:
        waiting = uid in _queued_users and uid not in _running_users
        if waiting:
            _cancelled_users.add(uid)
    if waiting:
        send(uid, "✅ تم إلغاء طلبك المنتظر.")
        return
    try:
        auth = account(uid)
        cid = get_cid(uid, auth, create=False)
        if not cid:
            send(uid, "لا توجد محادثة نشطة.")
            return
        mode_call(auth, "POST", f"/v1/conversations/{quote(cid, safe='')}/stop", {})
        send(uid, "تم إرسال طلب إيقاف الرد.")
    except Exception:
        send(uid, "تعذر إيقاف الرد حالياً.")


def handle_callback(q: dict) -> None:
    uid = q.get("from", {}).get("id")
    msg = q.get("message") or {}
    chat = msg.get("chat") or {}
    if not uid or chat.get("type") != "private" or chat.get("id") != uid:
        return
    tg("answerCallbackQuery", {"callback_query_id": q["id"]})
    data = q.get("data", "")
    if data == "retry:account":
        dispatch(uid, "/retry_account")
        return
    if data == "fallback:shared":
        dispatch(uid, "/use_shared")
        return
    if data.startswith("sv:"):
        survey_callback(uid, data)
        return
    if data.startswith("conv:"):
        try:
            n = int(data[5:])
            with db() as c:
                rows = c.execute(
                    "SELECT cid, title FROM conversations WHERE user_id=? ORDER BY created DESC LIMIT 30", (uid,)
                ).fetchall()
                if n < 0 or n >= len(rows):
                    return
                c.execute("UPDATE users SET cid=? WHERE id=?", (rows[n]["cid"], uid))
            with _title_lock:
                cached = _title_cache.get((uid, rows[n]["cid"]))
            send(uid, "✅ اخترت: " + (cached[0] if cached else rows[n]["title"]))
        except (ValueError, IndexError):
            return


def handle_allowed(update: dict) -> None:
    if "callback_query" in update:
        _callback_pool.submit(handle_callback, update["callback_query"])
        return
    m = update.get("message") or {}
    chat = m.get("chat") or {}
    uid = (m.get("from") or {}).get("id")
    if not uid or chat.get("type") != "private" or chat.get("id") != uid:
        return

    txt = (m.get("text") or "").strip()
    media = m.get("voice") or m.get("document") or m.get("audio")
    if not media and m.get("photo"):
        media = dict(m["photo"][-1], file_name="photo.jpg", mime_type="image/jpeg")
    if media:
        media = dict(media)
        media["kind"] = "voice" if m.get("voice") else "file"
        group = m.get("media_group_id")
        caption = (m.get("caption") or "")[:12000]
        if group:
            queue_album(uid, str(group), m.get("message_id", 0), media, caption)
        else:
            dispatch(uid, caption, media)
        return

    if not txt:
        send(uid, "أرسل نصاً أو ملفاً أو رسالة صوتية.")
        return

    cmd = txt.split()[0].split("@")[0]
    if not txt.startswith("/") and survey_text(uid, txt):
        return
    if cmd in ("/start", "/help"):
        show_menu(uid)
    elif cmd == "/stop":
        threading.Thread(target=stop_request, args=(uid,), daemon=True).start()
    elif cmd in ("/voice_on", "/voice_off"):
        with db() as c:
            c.execute("INSERT OR REPLACE INTO user_settings(user_id, voice_output) VALUES(?,?)", (uid, int(cmd == "/voice_on")))
        send(uid, "✅ تم تفعيل الرد الصوتي." if cmd == "/voice_on" else "✅ تم إيقاف الرد الصوتي.")
    elif txt.startswith("/") and cmd not in ("/new", "/chats", "/survey", "/resume"):
        send(uid, "أمر غير معروف. اكتب /help")
    else:
        dispatch(uid, cmd if cmd in ("/new", "/chats", "/survey", "/resume") else txt[:12000])


def channel_member(uid: int, force: bool = False) -> bool | None:
    channel_id = (CONFIG["CHANNEL_ID"] or "").strip()
    if not channel_id:
        return True
    now = time.monotonic()
    with _member_guard:
        if not force and _member_cache.get(uid, 0.0) > now:
            return True
    try:
        info = tg("getChatMember", {"chat_id": channel_id, "user_id": uid}, timeout=(5, 12))
        if not isinstance(info, dict):
            return None
        st = info.get("status")
        allowed = st in ("creator", "administrator", "member") or (st == "restricted" and info.get("is_member") is True)
        with _member_guard:
            if allowed:
                if len(_member_cache) > 5000:
                    for k, exp in list(_member_cache.items()):
                        if exp <= now:
                            _member_cache.pop(k, None)
                    if len(_member_cache) > 5000:
                        _member_cache.clear()
                _member_cache[uid] = now + CONFIG["MEMBER_CACHE_TTL"]
            else:
                _member_cache.pop(uid, None)
        return allowed
    except Exception as e:
        log.warning("فشل فحص الاشتراك في القناة: %s", type(e).__name__)
        return None


def show_join(uid: int, unavailable: bool = False) -> None:
    text = (
        "⚠️ تعذر التحقق من اشتراكك حالياً. حاول مرة أخرى بعد قليل."
        if unavailable
        else "📢 لاستخدام البوت، اشترك أولاً في قناتنا، ثم اضغط «تحققت من الاشتراك»."
    )
    send(
        uid,
        text,
        {
            "inline_keyboard": [
                [{"text": "📣 اشترك في القناة", "url": CONFIG["CHANNEL_URL"]}],
                [{"text": "✅ تحققت من الاشتراك", "callback_data": "join:check"}],
            ]
        },
    )


def _is_owner_allowed(uid: int) -> bool:
    raw = str(CONFIG.get("ALLOWED_USER_ID") or "").strip()
    if not raw:
        return True
    allowed = {x.strip() for x in raw.split(",") if x.strip()}
    return str(uid) in allowed


def gate_update(update: dict) -> None:
    try:
        q = update.get("callback_query")
        if q is not None:
            msg = q.get("message") or {}
            chat = msg.get("chat") or {}
            uid = (q.get("from") or {}).get("id")
        else:
            msg = update.get("message") or {}
            chat = msg.get("chat") or {}
            uid = (msg.get("from") or {}).get("id")

        if not uid or chat.get("type") != "private" or chat.get("id") != uid:
            return
        if not _is_owner_allowed(uid):
            if q is not None:
                try:
                    tg("answerCallbackQuery", {"callback_query_id": q["id"], "text": "⛔ هذا البوت خاص بصاحب الحساب فقط.", "show_alert": True}, timeout=(3, 8))
                except Exception:
                    pass
            else:
                try:
                    send(uid, "⛔ هذا البوت خاص بصاحب الحساب فقط.")
                except Exception:
                    pass
            return
        if q is None and (msg.get("text") or "").strip().split(" ", 1)[0].split("@")[0] == "/stop":
            handle_allowed(update)
            return

        verify = bool(q and q.get("data") == "join:check")
        if verify:
            try:
                tg("answerCallbackQuery", {"callback_query_id": q["id"]}, timeout=(3, 8))
            except Exception:
                pass

        allowed = channel_member(uid, force=verify)
        if allowed is True:
            if verify:
                send(uid, "✅ تم التحقق من اشتراكك. أهلاً بك!")
                show_menu(uid)
            else:
                handle_allowed(update)
        else:
            if q is not None and not verify:
                try:
                    tg("answerCallbackQuery", {"callback_query_id": q["id"]}, timeout=(3, 8))
                except Exception:
                    pass
            show_join(uid, unavailable=allowed is None)
    except Exception as e:
        log.warning("خطأ في بوابة التحديثات: %s", type(e).__name__)


# ==============================================================================
# 12) تشغيل السيرفرات الداخلية في الخلفية ونقطة الدخول الرئيسية
# ==============================================================================
_running = True
_servers: list = []


def _start_internal_server(name: str, app: Flask, port: int):
    srv = make_server("127.0.0.1", port, app, threaded=True)
    _servers.append(srv)
    t = threading.Thread(target=srv.serve_forever, name=f"srv-{name}", daemon=True)
    t.start()
    # انتظار جاهزية الخادم المحلي
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        try:
            r = requests.get(f"http://127.0.0.1:{port}/health", timeout=2)
            if r.status_code == 200:
                log.info("تم تشغيل السيرفر الداخلي [%s] على 127.0.0.1:%d", name, port)
                return srv
        except Exception:
            time.sleep(0.15)
    raise RuntimeError(f"فشل تشغيل السيرفر الداخلي {name} على المنفذ {port}")


def _on_signal(signum, _frame):
    global _running
    log.info("تم استلام إشارة إيقاف (%s)، جاري إغلاق البوت…", signum)
    _running = False
    for srv in _servers:
        try:
            srv.shutdown()
        except Exception:
            pass


def main() -> None:
    token = (CONFIG["TELEGRAM_BOT_TOKEN"] or "").strip()
    if not token or token == "PUT_YOUR_BOT_TOKEN_HERE":
        print(
            "❌ لم يتم ضبط TELEGRAM_BOT_TOKEN!\n"
            "   ضع التوكن داخل قاموس CONFIG أعلى ملف mode_bot.py أو عيّن متغير البيئة TELEGRAM_BOT_TOKEN.",
            file=sys.stderr,
        )
        sys.exit(1)

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    init_db()
    _start_internal_server("accounts", accounts_app, CONFIG["ACCOUNTS_PORT"])
    _start_internal_server("mode-api", mode_app, CONFIG["MODE_API_PORT"])

    me = tg("getMe", {})
    log.info("البوت جاهز ويعمل: @%s", me.get("username", ""))
    if not FFMPEG_BIN:
        log.warning("تنبيه: أداة ffmpeg غير موجودة — ميزات الرسائل الصوتية والرد الصوتي ستحتاج لتثبيتها.")

    wh = tg("getWebhookInfo", {})
    if wh and wh.get("url"):
        log.info("تم العثور على Webhook قديم (%s) — جاري حذفه لتفعيل Long Polling…", wh.get("url"))
        tg("deleteWebhook", {"drop_pending_updates": False})

    with db() as c:
        r = c.execute("SELECT v FROM state WHERE k='offset'").fetchone()
        offset = int(r["v"]) if r else 0

    while _running:
        try:
            updates = tg(
                "getUpdates",
                {"offset": offset, "timeout": 25, "allowed_updates": ["message", "callback_query"]},
                timeout=35,
            )
            for u in updates or []:
                try:
                    _access_pool.submit(gate_update, u)
                except Exception as e:
                    log.warning("فشل جدولة التحديث: %s", type(e).__name__)
                offset = u["update_id"] + 1
                with db() as c:
                    c.execute("INSERT OR REPLACE INTO state VALUES('offset',?)", (str(offset),))
        except Exception as e:
            if not _running:
                break
            log.warning("تعذر جلب التحديثات (%s)، إعادة المحاولة بعد 5 ثوانٍ…", type(e).__name__)
            time.sleep(5)

    log.info("تم إيقاف البوت بنجاح.")


if __name__ == "__main__":
    main()
