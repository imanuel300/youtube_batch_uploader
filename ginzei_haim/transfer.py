"""
שלב 3: העתקת הסרטונים לגנזי חיים ושיוך לפלייליסטים.

לכל שורה ב-ginzei_videos.csv (לפי סדר הפלייליסטים באתר):
  1. אם הסרטון כבר בערוץ גנזי חיים → רק שיוך לפלייליסט.
  2. אחרת: הורדה מערוץ המקור (yt-dlp) → העלאה עם הכותרת, התיאור החדש, התגיות והקטגוריה → מחיקת הקובץ המקומי.
  3. הוספה לפלייליסט במיקום הנכון.

הסטטוס נשמר אחרי כל צעד, כך שאפשר לעצור ולהמשיך בכל רגע.

דוגמאות:
  python transfer.py --limit 3              # פיילוט: 3 העלאות
  python transfer.py --ids 41qYZiUvcUQ      # סרטון מסוים
  python transfer.py                        # ריצה רגילה (עד MAX_UPLOADS_PER_RUN העלאות)
"""
import argparse
import os
import time
from datetime import datetime

import requests
import yt_dlp
from googleapiclient.errors import HttpError
from googleapiclient.http import MediaFileUpload
from tqdm import tqdm

import config
from common import (QuotaExceeded, RateLimited, authenticate, call_with_backoff, ensure_ffmpeg,
                    http_error_reason, log, raise_if_quota, read_csv, write_csv)


class LockedPrivate(Exception):
    """הסרטון עלה אבל ננעל כ-Private (פרויקט API שלא עבר Audit)."""


# ---------------- download ----------------

def download_video(source_id, ffmpeg_dir):
    os.makedirs(config.DOWNLOAD_DIR, exist_ok=True)
    for f in os.listdir(config.DOWNLOAD_DIR):
        if f.startswith(source_id + ".") and f.endswith(".mp4"):
            path = os.path.join(config.DOWNLOAD_DIR, f)
            log.info("✅ קובץ קיים: %s", path)
            return path

    opts = {
        "format": config.YTDLP_FORMAT,
        "merge_output_format": "mp4",
        "outtmpl": os.path.join(config.DOWNLOAD_DIR, "%(id)s.%(ext)s"),
        "js_runtimes": {config.YTDLP_JS_RUNTIME: {}},
        "retries": 10,
        "fragment_retries": 10,
        "concurrent_fragment_downloads": 4,
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,  # בלי שורות התקדמות שממלאות את הלוג
    }
    if ffmpeg_dir:
        opts["ffmpeg_location"] = ffmpeg_dir
    if config.YTDLP_COOKIES_BROWSER:
        opts["cookiesfrombrowser"] = (config.YTDLP_COOKIES_BROWSER,)

    log.info("⬇️ מוריד %s", source_id)
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(f"https://www.youtube.com/watch?v={source_id}", download=True)
        path = info["requested_downloads"][0]["filepath"]
    log.info("✅ הורד: %s (%.1f MB, %sp)", os.path.basename(path),
             os.path.getsize(path) / 1048576, info.get("height"))
    return path


# ---------------- upload ----------------

def build_body(row):
    title = (row.get("new_title") or row["title"]).replace("<", "").replace(">", "").strip()[:100]
    tags, total = [], 0
    for t in filter(None, row["tags"].split("|")):
        total += len(t) + 3
        if total > 480:
            break
        tags.append(t)

    snippet = {"title": title, "description": row["new_description"], "tags": tags}
    if row["category_id"]:
        snippet["categoryId"] = row["category_id"]
    if row["default_language"]:
        snippet["defaultLanguage"] = row["default_language"]
    if row["default_audio_language"]:
        snippet["defaultAudioLanguage"] = row["default_audio_language"]

    body = {"snippet": snippet, "status": {
        "privacyStatus": config.PRIVACY_STATUS,
        "selfDeclaredMadeForKids": False,  # "No, it's not made for kids"
    }}
    if config.COPY_RECORDING_DATE and row["published_at"]:
        body["recordingDetails"] = {"recordingDate": row["published_at"]}
    return body


def upload_video(youtube, path, body, max_retries=8):
    media = MediaFileUpload(path, chunksize=8 * 1024 * 1024, resumable=True, mimetype="video/mp4")
    request = youtube.videos().insert(part=",".join(body.keys()), body=body, media_body=media)

    response, retries = None, 0
    with tqdm(total=os.path.getsize(path), unit="B", unit_scale=True, desc="⬆️ Uploading") as bar:
        while response is None:
            try:
                status, response = request.next_chunk()
                if status:
                    bar.update(status.resumable_progress - bar.n)
            except HttpError as e:
                try:
                    raise_if_quota(e)
                except RateLimited:
                    if retries >= max_retries:
                        raise QuotaExceeded("rate limit during upload")
                    retries += 1
                    log.warning("🐢 יוטיוב ביקש להאט באמצע העלאה, ממתין 120 שניות")
                    time.sleep(120)
                    continue
                if e.resp.status in (500, 502, 503, 504) and retries < max_retries:
                    retries += 1
                    wait = min(2 ** retries, 120)
                    log.warning("⚠️ שגיאת שרת %s, ממשיך בעוד %ss", e.resp.status, wait)
                    time.sleep(wait)
                else:
                    raise
            except (ConnectionError, TimeoutError, OSError) as e:
                if retries >= max_retries:
                    raise
                retries += 1
                wait = min(2 ** retries, 120)
                log.warning("⚠️ תקלת רשת (%s), ממשיך מאותה נקודה בעוד %ss", e, wait)
                time.sleep(wait)
        bar.update(bar.total - bar.n)
    return response


def set_thumbnail(youtube, video_id, url):
    if not url:
        return
    try:
        r = requests.get(url, timeout=30)
        r.raise_for_status()
        tmp = os.path.join(config.DOWNLOAD_DIR, f"{video_id}_thumb.jpg")
        with open(tmp, "wb") as f:
            f.write(r.content)
        youtube.thumbnails().set(videoId=video_id, media_body=MediaFileUpload(tmp, mimetype="image/jpeg")).execute()
        os.remove(tmp)
        log.info("🖼️ thumbnail הועתק")
    except HttpError as e:
        raise_if_quota(e)
        log.warning("⚠️ thumbnail נכשל: %s", e)
    except Exception as e:
        log.warning("⚠️ thumbnail נכשל: %s", e)


# ---------------- playlists ----------------

class PlaylistAdder:
    def __init__(self, youtube, df):
        self.youtube = youtube
        self.df = df
        self.existing = {}  # playlist_id → {video_id: item_id}

    def _load(self, playlist_id):
        if playlist_id in self.existing:
            return self.existing[playlist_id]
        items, token = {}, None
        while True:
            resp = call_with_backoff(lambda: self.youtube.playlistItems().list(
                part="snippet", playlistId=playlist_id, maxResults=50, pageToken=token).execute())
            for it in resp.get("items", []):
                items[it["snippet"]["resourceId"]["videoId"]] = it["id"]
            token = resp.get("nextPageToken")
            if not token:
                break
        self.existing[playlist_id] = items
        return items

    def add(self, playlist_id, video_id, row_idx):
        items = self._load(playlist_id)
        if video_id in items:
            return items[video_id]

        # מיקום = כמה סרטונים שקודמים לו באתר כבר נמצאים בפלייליסט
        row = self.df.loc[row_idx]
        same = self.df[(self.df["site_playlist_id"] == row["site_playlist_id"])
                       & (self.df["playlist_item_id"] != "")
                       & (self.df["position"].astype(int) < int(row["position"]))]
        snippet = {"playlistId": playlist_id,
                   "resourceId": {"kind": "youtube#video", "videoId": video_id},
                   "position": len(same)}
        def insert():
            return self.youtube.playlistItems().insert(part="snippet", body={"snippet": snippet}).execute()

        try:
            resp = call_with_backoff(insert)
        except HttpError as e:
            if http_error_reason(e) in ("manualSortRequired", "invalidPlaylistItemPosition"):
                snippet.pop("position")
                resp = call_with_backoff(insert)
            else:
                raise
        items[video_id] = resp["id"]
        time.sleep(1)  # קצב מתון מול יוטיוב
        return resp["id"]


# ---------------- main ----------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=config.MAX_UPLOADS_PER_RUN, help="מקסימום העלאות בריצה")
    ap.add_argument("--ids", nargs="*", help="רק מזהי סרטוני מקור אלה")
    args = ap.parse_args()

    youtube = authenticate()
    ffmpeg_dir = ensure_ffmpeg()

    df = read_csv(config.VIDEOS_CSV)
    pl = read_csv(config.PLAYLISTS_CSV)
    pl_map = {r["site_playlist_id"]: r["new_playlist_id"] for _, r in pl.iterrows() if r["skip"] != "yes"}
    missing_pl = {k for k, v in pl_map.items() if not v}
    if missing_pl:
        log.warning("⚠️ %d פלייליסטים עוד לא נפתחו. הסרטונים שלהם יועלו, והשיוך יושלם בריצה הבאה "
                    "אחרי create_playlists.py", len(missing_pl))

    df = df.sort_values(["playlist_order", "position"], key=lambda s: s.astype(int)).reset_index(drop=True)
    adder = PlaylistAdder(youtube, df)
    uploads = 0
    link_quota_out = False
    stats = {"uploaded": 0, "linked": 0, "errors": 0}

    def save():
        write_csv(df, config.VIDEOS_CSV)

    try:
        for idx, row in df.iterrows():
            if args.ids and row["source_id"] not in args.ids:
                continue
            if row["status"] == "done":
                continue
            if row["source_privacy"] == "missing":
                df.at[idx, "status"] = "missing_source"
                save()
                continue

            target_pl = pl_map.get(row["site_playlist_id"], "")
            sid = row["source_id"]
            log.info("%s\n📹 [%d/%d] %s | %s", "=" * 60, idx + 1, len(df), row["playlist_name"], row["title"])

            try:
                # 1. העלאה (אם צריך)
                if row["on_target"] == "yes":
                    video_id = sid
                elif row["new_video_id"]:
                    video_id = row["new_video_id"]
                else:
                    if uploads >= args.limit:
                        log.info("⏸️ הגענו למגבלת ההעלאות לריצה (%d)", args.limit)
                        break
                    path = download_video(sid, ffmpeg_dir)
                    body = build_body(row)
                    resp = upload_video(youtube, path, body)
                    video_id = resp["id"]
                    uploads += 1
                    stats["uploaded"] += 1
                    df.at[idx, "new_video_id"] = video_id
                    df.at[idx, "error"] = ""
                    save()
                    log.info("✅ הועלה: https://www.youtube.com/watch?v=%s", video_id)

                    try:
                        os.remove(path)
                    except OSError as e:
                        log.warning("⚠️ לא נמחק %s: %s", path, e)

                    got = resp.get("status", {}).get("privacyStatus")
                    if got != config.PRIVACY_STATUS:
                        raise LockedPrivate(got)
                    if config.COPY_THUMBNAIL:
                        set_thumbnail(youtube, video_id, row["thumb_url"])

                # 2. שיוך לפלייליסט
                # להעלאות יש מכסה נפרדת. אם נגמרה המכסה של השיוך, ממשיכים להעלות ומשייכים בריצה הבאה
                linked_now = True
                if target_pl and not row["playlist_item_id"]:
                    if link_quota_out:
                        linked_now = False
                    else:
                        try:
                            item_id = adder.add(target_pl, video_id, idx)
                            df.at[idx, "playlist_item_id"] = item_id
                            stats["linked"] += 1
                            log.info("📂 נוסף לפלייליסט: %s", row["playlist_name"])
                        except QuotaExceeded as e:
                            link_quota_out = True
                            linked_now = False
                            log.warning("⛔ נגמרה המכסה לשיוך לפלייליסטים (%s). ממשיך להעלות, "
                                        "השיוך יושלם בריצה הבאה", e)

                if row["site_playlist_id"] in missing_pl or not linked_now:
                    df.at[idx, "status"] = "waiting_playlist"  # ישויך בריצה הבאה
                else:
                    df.at[idx, "status"] = "done"
                df.at[idx, "error"] = ""
                save()
                if row["on_target"] != "yes":
                    time.sleep(config.SLEEP_BETWEEN_VIDEOS)

            except (QuotaExceeded, LockedPrivate):
                raise
            except Exception as e:
                stats["errors"] += 1
                df.at[idx, "status"] = "error"
                df.at[idx, "error"] = f"{datetime.now():%Y-%m-%d %H:%M} {str(e)[:300]}"
                save()
                log.error("❌ %s: %s", sid, e)

    except QuotaExceeded as e:
        log.warning("⛔ נגמרה המכסה היומית (%s). המכסה מתאפסת בחצות שעון פסיפיק (10:00 בבוקר בישראל).", e)
    except LockedPrivate as e:
        log.error("⛔ הסרטון עלה כ-%s ולא כ-%s. כנראה פרויקט ה-API לא עבר Audit של גוגל, "
                  "ולכן כל העלאה ננעלת כ-Private. עצרתי כדי לא לבזבז מכסה. "
                  "צריך להגיש: https://support.google.com/youtube/contact/yt_api_form", e, config.PRIVACY_STATUS)
    finally:
        save()

    done = (df["status"] == "done").sum()
    log.info("=" * 60)
    log.info("🎉 בריצה הזו: הועלו %d, שויכו לפלייליסט %d, שגיאות %d", stats["uploaded"], stats["linked"], stats["errors"])
    log.info("📊 סה\"כ הושלמו %d/%d", done, len(df))


if __name__ == "__main__":
    main()
