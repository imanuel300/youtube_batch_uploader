"""
שלב 2: פתיחת הפלייליסטים בערוץ גנזי חיים.

אם כבר קיים בערוץ פלייליסט עם אותו שם בדיוק, משתמשים בו ולא פותחים כפול.
עלות: 50 יחידות מכסה לכל פלייליסט חדש.
יוטיוב מגביל קצב יצירת פלייליסטים (429). הסקריפט מאט, ממתין כשצריך,
ואם המגבלה נמשכת הוא עוצר בצורה מסודרת. מריצים שוב מאוחר יותר והוא ממשיך מאיפה שעצר.
"""
import time

from googleapiclient.errors import HttpError

import config
from common import QuotaExceeded, authenticate, call_with_backoff, log, read_csv, write_csv

PAUSE_BETWEEN = 5  # שניות בין יצירת פלייליסטים


def list_my_playlists(youtube):
    result, token = {}, None
    while True:
        resp = youtube.playlists().list(part="snippet", mine=True, maxResults=50, pageToken=token).execute()
        for it in resp.get("items", []):
            result.setdefault(it["snippet"]["title"].strip(), it["id"])
        token = resp.get("nextPageToken")
        if not token:
            return result


def main():
    youtube = authenticate()
    df = read_csv(config.PLAYLISTS_CSV)
    existing = list_my_playlists(youtube)
    log.info("📂 פלייליסטים קיימים בערוץ: %d", len(existing))

    created = reused = 0
    try:
        for idx, row in df.iterrows():
            if row["skip"] == "yes" or row["new_playlist_id"]:
                continue
            title = row["name"].strip()[:150]
            if title in existing:
                df.at[idx, "new_playlist_id"] = existing[title]
                reused += 1
                log.info("♻️ קיים: %s", title)
                write_csv(df, config.PLAYLISTS_CSV)
                continue

            body = {
                "snippet": {"title": title, "description": row["description"][:5000],
                            "defaultLanguage": "he"},
                "status": {"privacyStatus": config.PLAYLIST_PRIVACY},
            }
            try:
                resp = call_with_backoff(
                    lambda: youtube.playlists().insert(part="snippet,status", body=body).execute())
            except HttpError as e:
                log.error("❌ %s: %s", title, e)
                continue
            df.at[idx, "new_playlist_id"] = resp["id"]
            existing[title] = resp["id"]
            created += 1
            log.info("✅ נפתח: %s → %s", title, resp["id"])
            write_csv(df, config.PLAYLISTS_CSV)
            time.sleep(PAUSE_BETWEEN)
    except QuotaExceeded as e:
        log.warning("⛔ יוטיוב חוסם כרגע יצירת פלייליסטים (%s). להריץ שוב מאוחר יותר, ימשיך מאיפה שעצר.", e)
    finally:
        write_csv(df, config.PLAYLISTS_CSV)

    remaining = ((df["skip"] != "yes") & (df["new_playlist_id"] == "")).sum()
    log.info("🎉 נפתחו %d, שומשו קיימים %d, נותרו %d", created, reused, remaining)


if __name__ == "__main__":
    main()
