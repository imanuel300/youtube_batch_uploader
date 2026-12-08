"""כלים משותפים: לוגים, אימות YouTube, טעינת נתוני האתר, CSV."""
import json
import logging
import os
import pickle
import shutil
import sys

import pandas as pd
import requests
from google.auth.transport.requests import Request
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

import config

# קונסולת Windows: הדפסת עברית ואימוג'י בלי קריסה
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass


def get_logger(name="ginzei"):
    logger = logging.getLogger(name)
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        fmt = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
        fh = logging.FileHandler(config.LOG_FILE, encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        logger.addHandler(fh)
        logger.addHandler(sh)
    return logger


log = get_logger()


class QuotaExceeded(Exception):
    """נגמרה המכסה היומית (API או מגבלת העלאות של הערוץ)."""


QUOTA_REASONS = {"quotaExceeded", "uploadLimitExceeded", "dailyLimitExceeded"}
# מגבלת קצב קצרת טווח (HTTP 429). מחכים וממשיכים, לא עוצרים את כל הריצה מיד
RATE_REASONS = {"rateLimitExceeded", "RATE_LIMIT_EXCEEDED", "userRateLimitExceeded"}


class RateLimited(Exception):
    """יוטיוב ביקש להאט (429)."""


def http_error_reason(e: HttpError) -> str:
    try:
        data = json.loads(e.content.decode("utf-8"))
        errs = data.get("error", {}).get("errors", [])
        if errs:
            return errs[0].get("reason", "")
    except Exception:
        pass
    return ""


def raise_if_quota(e: HttpError):
    reason = http_error_reason(e)
    if reason in QUOTA_REASONS:
        raise QuotaExceeded(reason) from e
    if reason in RATE_REASONS or e.resp.status == 429:
        raise RateLimited(reason or "429") from e


def call_with_backoff(fn, waits=(60, 180, 600, 1200)):
    """מריץ קריאת API. אם יוטיוב מחזיר 429, מחכה ומנסה שוב. אחרי כל הניסיונות זורק QuotaExceeded."""
    import time
    for attempt in range(len(waits) + 1):
        try:
            return fn()
        except HttpError as e:
            try:
                raise_if_quota(e)
            except RateLimited as rl:
                if attempt >= len(waits):
                    raise QuotaExceeded(f"rate limit: {rl}") from e
                log.warning("🐢 יוטיוב ביקש להאט (%s). ממתין %d שניות...", rl, waits[attempt])
                time.sleep(waits[attempt])
                continue
            raise


# ---------------- YouTube auth ----------------

def authenticate(readonly=False):
    """OAuth לערוץ היעד. בחלון ההתחברות יש לבחור בערוץ 'גנזי חיים'.

    readonly=True: קריאה בלבד, מכל חשבון/ערוץ (מספיק לבניית הרשימה, לא להעלאה).
    """
    token_file = config.READONLY_TOKEN_FILE if readonly else config.TOKEN_FILE
    scopes = config.READONLY_SCOPES if readonly else config.SCOPES
    creds = None
    if os.path.exists(token_file):
        with open(token_file, "rb") as f:
            creds = pickle.load(f)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            log.info("🔄 מרענן טוקן...")
            creds.refresh(Request())
        else:
            log.info("🌐 פותח דפדפן להתחברות. בחר חשבון, ואחריו את הערוץ 'גנזי חיים - שיעורים של הרב יואל חקון'")
            flow = InstalledAppFlow.from_client_secrets_file(config.CREDENTIALS_FILE, scopes)
            creds = flow.run_local_server(
                port=0,
                prompt="select_account consent",  # תמיד להציג בחירת חשבון
                authorization_prompt_message=(
                    "\nאם הדפדפן נפתח עם החשבון הלא נכון, העתק את הקישור הזה לחלון גלישה בסתר "
                    "או לפרופיל הדפדפן של החשבון הנכון:\n{url}\n"
                ),
            )
        with open(token_file, "wb") as f:
            pickle.dump(creds, f)

    youtube = build("youtube", "v3", credentials=creds, cache_discovery=False)
    if readonly:
        log.info("✅ מחובר (קריאה בלבד)")
        return youtube

    # הגנה: לוודא שהטוקן שייך לערוץ היעד ולא לערוץ אחר
    me = youtube.channels().list(part="snippet", mine=True).execute()
    items = me.get("items", [])
    if not items or items[0]["id"] != config.TARGET_CHANNEL_ID:
        got = items[0]["id"] if items else "none"
        title = items[0]["snippet"]["title"] if items else ""
        os.remove(token_file)  # טוקן של ערוץ לא נכון נמחק אוטומטית
        raise SystemExit(
            f"❌ הטוקן שייך לערוץ {got} ({title}) ולא לערוץ היעד {config.TARGET_CHANNEL_ID}.\n"
            f"הטוקן נמחק. הרץ שוב והתחבר תוך בחירת ערוץ 'גנזי חיים'."
        )
    log.info("✅ מחובר לערוץ: %s", items[0]["snippet"]["title"])
    return youtube


# ---------------- site data ----------------

def _load_js_object(url):
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    text = r.content.decode("utf-8")
    body = text[text.index("=") + 1:].strip()
    if body.endswith(";"):
        body = body[:-1]
    return json.loads(body)


def load_site_data():
    log.info("⬇️ טוען נתונים מהאתר...")
    return _load_js_object(config.SITE_LESSONS_JS), _load_js_object(config.SITE_MEDIA_JS)


# ---------------- CSV ----------------

def read_csv(path):
    # כל העמודות כטקסט, כדי שמזהים כמו "0123" לא יהפכו למספרים
    return pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")


def write_csv(df, path):
    tmp = path + ".tmp"
    df.to_csv(tmp, index=False, encoding="utf-8-sig")  # BOM כדי שאקסל יציג עברית
    os.replace(tmp, path)


# ---------------- ffmpeg ----------------

def ensure_ffmpeg():
    """מחזיר תיקייה שמכילה ffmpeg.exe (מתוך imageio-ffmpeg אם אין ffmpeg במערכת)."""
    if shutil.which("ffmpeg"):
        return None  # yt-dlp ימצא לבד
    os.makedirs(config.BIN_DIR, exist_ok=True)
    target = os.path.join(config.BIN_DIR, "ffmpeg.exe" if os.name == "nt" else "ffmpeg")
    if not os.path.exists(target):
        import imageio_ffmpeg
        shutil.copy2(imageio_ffmpeg.get_ffmpeg_exe(), target)
    return config.BIN_DIR
