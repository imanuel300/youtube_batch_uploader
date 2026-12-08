"""
מוריד את "הרב יואל חקון - " מכותרות הסרטונים שכבר נמצאים בערוץ גנזי חיים,
ומסמן אותם "No, it's not made for kids".

שאר השדות (תיאור, תגיות, קטגוריה, פרטיות) נשמרים כמו שהם.
עלות: 50 יחידות מכסה לכל סרטון שמתעדכן. סרטונים שאין בהם מה לשנות מדולגים.

  python update_existing_titles.py --dry-run   # רק מציג מה ישתנה
  python update_existing_titles.py
"""
import argparse
import time

from googleapiclient.errors import HttpError

import config
from build_inventory import clean_title
from common import QuotaExceeded, authenticate, call_with_backoff, log, read_csv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    youtube = authenticate()
    df = read_csv(config.VIDEOS_CSV)
    ids = sorted(set(df.loc[df["on_target"] == "yes", "source_id"]) | set(df["new_video_id"]) - {""})

    videos = {}
    for i in range(0, len(ids), 50):
        resp = youtube.videos().list(part="snippet,status", id=",".join(ids[i:i + 50])).execute()
        for it in resp.get("items", []):
            if it["snippet"]["channelId"] == config.TARGET_CHANNEL_ID:
                videos[it["id"]] = it

    changed = skipped = failed = 0
    try:
        for vid, v in videos.items():
            sn, st = v["snippet"], v["status"]
            new_title = clean_title(sn["title"])[:100]
            kids_ok = st.get("selfDeclaredMadeForKids") is False
            if new_title == sn["title"] and kids_ok:
                skipped += 1
                continue
            log.info("✏️ %s\n   %s\n → %s", vid, sn["title"], new_title)
            if args.dry_run:
                changed += 1
                continue

            snippet = {"title": new_title, "description": sn.get("description", ""),
                       "categoryId": sn["categoryId"], "tags": sn.get("tags", [])}
            for k in ("defaultLanguage", "defaultAudioLanguage"):
                if sn.get(k):
                    snippet[k] = sn[k]
            status = {"privacyStatus": st["privacyStatus"], "selfDeclaredMadeForKids": False,
                      "embeddable": st.get("embeddable", True),
                      "publicStatsViewable": st.get("publicStatsViewable", True),
                      "license": st.get("license", "youtube")}
            if st.get("publishAt"):
                status["publishAt"] = st["publishAt"]
            try:
                call_with_backoff(lambda: youtube.videos().update(
                    part="snippet,status", body={"id": vid, "snippet": snippet, "status": status}).execute())
                changed += 1
            except HttpError as e:
                failed += 1
                log.error("❌ %s: %s", vid, e)
            time.sleep(0.5)
    except QuotaExceeded as e:
        log.warning("⛔ נגמרה המכסה (%s). להריץ שוב מחר, ימשיך מהסרטונים שנשארו.", e)

    log.info("🎉 %s: %d | ללא שינוי: %d | שגיאות: %d",
             "ישתנו" if args.dry_run else "עודכנו", changed, skipped, failed)


if __name__ == "__main__":
    main()
