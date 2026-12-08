"""
שלב 1: בניית רשימת העבודה.

קורא את נתוני האתר (lessons.js + media.js), מושך מה-API את הכותרת, התיאור, התגיות
והקטגוריה המקוריים של כל סרטון, ובונה:
  ginzei_videos.csv    - שורה לכל סרטון (כולל התיאור החדש לבדיקה)
  ginzei_playlists.csv - שורה לכל פלייליסט

הרצה חוזרת בטוחה: עמודות הסטטוס (new_video_id, playlist_item_id וכו') נשמרות.
"""
import collections
import os
import re
import urllib.parse

import pandas as pd

import config
from common import authenticate, load_site_data, log, read_csv, write_csv

STATE_COLS_VIDEOS = ["new_video_id", "playlist_item_id", "status", "error"]
STATE_COLS_PLAYLISTS = ["new_playlist_id"]

URL_RE = re.compile(r"https?://[^\s<>\"']+")
OLD_SITE_URL_RE = re.compile(r"https?://(www\.)?ateretmordechai\.org[^\s<>\"']*")
OLD_SITE_PHRASES = [
    "דפי מקורות וקובץ שמע בעמוד השיעור באתר הישיבה",
    "קישור לשיעור באתר הישיבה:",
]
SITE_LINK_RE = re.compile(r"https?://(www\.)?ginzei-haim\.org(?![\w.-])")


def rewrite_url(url: str) -> str:
    """קישורי PDF מהאחסון הישן (Nextcloud / Rackspace, עם /JH/ בנתיב) → files.ginzei-haim.org."""
    parsed = urllib.parse.urlparse(url)
    if "ginzei-haim.org" in parsed.netloc:
        return url
    marker = "/JH/"
    if marker in parsed.path:
        rel = parsed.path.split(marker, 1)[1]
        return f"{config.FILES_BASE}/{rel}"
    return url


def build_description(src_desc: str) -> str:
    desc = (src_desc or "").replace("\r\n", "\n")
    desc = desc.replace("your- storageshare", "your-storageshare")  # קישור שבור במקור
    # קישורים לאתר הישן של הישיבה (ateretmordechai.org) מוסרים, כי האתר הרשמי הוא גנזי חיים
    desc = OLD_SITE_URL_RE.sub("", desc)
    for phrase in OLD_SITE_PHRASES:
        desc = desc.replace(phrase, "")
    desc = re.sub(r"[ \t]+\n", "\n", desc)
    desc = re.sub(r"\n{3,}", "\n\n", desc).strip()
    desc = URL_RE.sub(lambda m: rewrite_url(m.group(0)), desc)

    if not SITE_LINK_RE.search(desc):
        lines = desc.split("\n")
        idx = next((i for i, l in enumerate(lines) if l.strip().startswith(config.SOURCES_HEADER)), None)
        if idx is not None:
            lines[idx:idx] = [config.SITE_LINE, ""]
        else:
            while lines and not lines[-1].strip():
                lines.pop()
            lines += ["", config.SITE_LINE]
        desc = "\n".join(lines)

    # יוטיוב לא מקבל < > בתיאור, ומגביל ל-5000 תווים
    desc = desc.replace("<", "(").replace(">", ")")
    return desc[:5000]


# ---------------- כותרות ----------------

# "הרב יואל חקון - " / "ר' יואל חקון - " בתחילת הכותרת. כל השיעורים בערוץ של הרב, אז השם מיותר
NAME_PREFIX_RE = re.compile(r"^\s*(?:הרב|רב|ר['׳\"])?\s*יואל\s+חקון\s*(?:שליט\"א)?\s*[-–]\s*")
OLD_UPLOAD_MARK = "באתר הישיבה"  # סרטונים שהועלו בזמנו מהאתר הישן של הישיבה


def clean_title(t: str) -> str:
    t = NAME_PREFIX_RE.sub("", t or "")
    t = re.sub(r"\s{2,}", " ", t).replace("<", "").replace(">", "").strip()
    return t


def build_title(row, old):
    """
    כותרת חדשה בלי שם הרב.
    סרטונים שהועלו מהאתר הישן נחתכו בתחילתם (rabi - cat - title > 100 תווים),
    אז בונים אותם מחדש מהנתונים המלאים באתר הישן: "<נושא> - <כותרת>".
    """
    t = clean_title(row["title"])
    if old and OLD_UPLOAD_MARK in (row.get("description") or ""):
        old_title = (old.get("title") or "").strip()
        sub = (old.get("sub") or "").strip()
        if old_title and old_title.lower() != "nan":
            rebuilt = clean_title(f"{sub} - {old_title}" if sub else old_title)
            t = rebuilt if len(rebuilt) <= 100 else clean_title(old_title)
    return t[:100]


# ---------------- אתר הישיבה הישן (שם הכותרות המלאות) ----------------

OLD_SITE_API = "https://ateretmordechai.com/api/lessons"
OLD_SITE_RABBI_ID = 55  # הרב יואל חקון באתר הישן
OLD_SITE_CACHE = os.path.join(config.BASE_DIR, "old_site_lessons.json")


def load_old_site_lessons():
    """youtube_id → {title, sub, date_he, pdf}. נשמר בקובץ cache כדי לא לטעון שוב."""
    import json
    import requests
    if os.path.exists(OLD_SITE_CACHE):
        with open(OLD_SITE_CACHE, encoding="utf-8") as f:
            return json.load(f)
    result, page = {}, 1
    while True:
        params = {
            "filters[rabbi][id][$eq]": OLD_SITE_RABBI_ID,
            "filters[youtube_id][$ne]": "",
            "pagination[page]": page,
            "pagination[pageSize]": 100,
            "populate[sub_category][fields][0]": "name",
        }
        try:
            r = requests.get(OLD_SITE_API, params=params, timeout=60)
            r.raise_for_status()
        except Exception as e:
            log.warning("⚠️ לא הצלחתי לטעון מהאתר הישן (%s). ממשיך בלי שחזור כותרות", e)
            return {}
        data = r.json()
        for it in data.get("data", []):
            yid = (it.get("youtube_id") or "").strip()
            if not yid:
                continue
            pdf = ""
            if it.get("PdfFileName") and it.get("AudioDir"):
                pdf = f'{it["AudioDir"].rstrip("/")}/{it["PdfFileName"]}'
            result[yid] = {
                "title": it.get("title") or "",
                "sub": ((it.get("sub_category") or {}).get("name") or ""),
                "date_he": it.get("lesson_date_hebrew") or "",
                "pdf": pdf,
            }
        pc = data.get("meta", {}).get("pagination", {}).get("pageCount", 1)
        log.info("📥 אתר הישיבה הישן: עמוד %d/%d", page, pc)
        if page >= pc:
            break
        page += 1
    with open(OLD_SITE_CACHE, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False)
    return result


OLD_DATE_LINE_RE = re.compile(r"^\s*תאריך:.*$", re.M)


def pdf_url(rel_path: str) -> str:
    rel = rel_path.lstrip("/")
    if rel.startswith("JH/"):
        rel = rel[3:]
    return f"{config.FILES_BASE}/{urllib.parse.quote(rel)}"


def enrich_description(desc: str, row, old, media_files):
    """
    בתיאורים שהועלו מהאתר הישן נשאר רק "תאריך: 11/19/2023 9:49".
    מחליפים בתאריך העברי מהאתר הישן ומוסיפים קישור לדפי המקורות אם חסר.
    """
    if OLD_UPLOAD_MARK in (row.get("description") or ""):
        date_he = (old or {}).get("date_he", "").strip()
        desc = OLD_DATE_LINE_RE.sub(f"{date_he}." if date_he else "", desc)
        desc = re.sub(r"\n{3,}", "\n\n", desc).strip()

    has_pdf = ".pdf" in desc.lower()
    if not has_pdf:
        pdfs = (media_files.get(row["source_id"]) or {}).get("p") or []
        if not pdfs and old and old.get("pdf"):
            pdfs = [old["pdf"]]
        if pdfs:
            desc = desc.replace(f"\n{config.SOURCES_HEADER}", "").rstrip()
            desc += f"\n{config.SOURCES_HEADER}\n" + "\n".join(pdf_url(p) for p in pdfs)
    return desc


def fetch_api_metadata(youtube, ids):
    meta = {}
    ids = list(ids)
    for i in range(0, len(ids), 50):
        chunk = ids[i:i + 50]
        resp = youtube.videos().list(
            part="snippet,status,contentDetails", id=",".join(chunk), maxResults=50
        ).execute()
        for it in resp.get("items", []):
            meta[it["id"]] = it
        log.info("📥 מטא-דאטה: %d/%d", min(i + 50, len(ids)), len(ids))
    return meta


def best_thumb(snippet):
    th = snippet.get("thumbnails", {})
    for k in ("maxres", "standard", "high", "medium", "default"):
        if k in th:
            return th[k]["url"]
    return ""


def merge_state(new_df, path, key, cols):
    if not os.path.exists(path):
        for c in cols:
            new_df[c] = ""
        return new_df
    old = read_csv(path)
    keep = [c for c in cols if c in old.columns]
    merged = new_df.merge(old[[key] + keep], on=key, how="left")
    for c in cols:
        if c not in merged.columns:
            merged[c] = ""
        merged[c] = merged[c].fillna("")
    return merged


def main():
    lessons, media = load_site_data()
    media_files = media.get("files", {})
    old_site = load_old_site_lessons()
    log.info("📚 אתר הישיבה הישן: %d שיעורים עם קישור יוטיוב", len(old_site))
    youtube = authenticate()  # אותו טוקן של גנזי חיים; קריאה של סרטונים ציבוריים עובדת מכל ערוץ

    playlists = lessons["playlists"]
    videos_site = lessons["videos"]

    # שורה לכל (פלייליסט, סרטון) לפי הסדר באתר
    rows, seen = [], set()
    for p_order, p in enumerate(playlists):
        for pos, vid in enumerate(p["videoIds"]):
            if vid in seen:
                log.warning("⚠️ סרטון %s מופיע ביותר מפלייליסט אחד, נשמר רק הראשון", vid)
                continue
            seen.add(vid)
            sv = videos_site.get(vid, {})
            rows.append({
                "source_id": vid,
                "playlist_order": p_order,
                "position": pos,
                "site_playlist_id": p["id"],
                "playlist_name": p["name"],
                "category": p.get("category", ""),
                "site_title": sv.get("title", ""),
                "duration": sv.get("duration", ""),
            })

    meta = fetch_api_metadata(youtube, [r["source_id"] for r in rows])

    domains = collections.Counter()
    for r in rows:
        it = meta.get(r["source_id"])
        if not it:
            r.update(source_channel="", on_target="", title=r["site_title"], description="",
                     new_description="", tags="", category_id="", published_at="",
                     default_language="", default_audio_language="", thumb_url="",
                     source_privacy="missing", new_title=clean_title(r["site_title"]), old_site_title="")
            continue
        sn = it["snippet"]
        for u in URL_RE.findall(sn.get("description", "")):
            domains[urllib.parse.urlparse(u).netloc] += 1
        r.update(
            source_channel=it["snippet"]["channelId"],
            on_target="yes" if sn["channelId"] == config.TARGET_CHANNEL_ID else "no",
            title=sn.get("title", ""),
            description=sn.get("description", ""),
            new_description=build_description(sn.get("description", "")),
            tags="|".join(sn.get("tags", [])),
            category_id=sn.get("categoryId", ""),
            published_at=sn.get("publishedAt", ""),
            default_language=sn.get("defaultLanguage", ""),
            default_audio_language=sn.get("defaultAudioLanguage", ""),
            thumb_url=best_thumb(sn),
            source_privacy=it.get("status", {}).get("privacyStatus", ""),
        )
        old = old_site.get(r["source_id"])
        r["new_title"] = build_title(r, old)
        r["new_description"] = enrich_description(r["new_description"], r, old, media_files)
        r["old_site_title"] = (old or {}).get("title", "")

    vdf = merge_state(pd.DataFrame(rows), config.VIDEOS_CSV, "source_id", STATE_COLS_VIDEOS)
    write_csv(vdf, config.VIDEOS_CSV)

    prow = [{
        "site_playlist_id": p["id"],
        "playlist_order": i,
        "name": config.PLAYLIST_NAME_OVERRIDES.get(p["id"], p["name"]),
        "description": p.get("description", ""),
        "category": p.get("category", ""),
        "count": len(p["videoIds"]),
        "skip": "yes" if p["id"] in config.SKIP_PLAYLIST_IDS else "",
    } for i, p in enumerate(playlists)]
    pdf = merge_state(pd.DataFrame(prow), config.PLAYLISTS_CSV, "site_playlist_id", STATE_COLS_PLAYLISTS)
    write_csv(pdf, config.PLAYLISTS_CSV)

    # ---- סיכום ----
    to_copy = vdf[vdf["on_target"] == "no"]
    log.info("=" * 60)
    log.info("📊 פלייליסטים: %d (%d ייפתחו)", len(pdf), (pdf["skip"] != "yes").sum())
    log.info("📊 סרטונים: %d | כבר בגנזי חיים: %d | להעתקה: %d | לא נמצאו ב-API: %d",
             len(vdf), (vdf["on_target"] == "yes").sum(), len(to_copy),
             (vdf["source_privacy"] == "missing").sum())
    log.info("📊 פרטיות במקור (להעתקה): %s", dict(collections.Counter(to_copy["source_privacy"])))
    log.info("🔗 דומיינים בתיאורים המקוריים: %s", dict(domains.most_common()))
    log.info("💾 נשמר: %s, %s", config.VIDEOS_CSV, config.PLAYLISTS_CSV)


if __name__ == "__main__":
    main()
