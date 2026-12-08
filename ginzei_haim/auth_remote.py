"""
התחברות מרחוק: מאפשר לבעלים של הערוץ לאשר מכל מחשב או טלפון, בלי לשבת ליד המחשב הזה.

שלב 1 (כאן):     python auth_remote.py url
    → מדפיס קישור. שולחים אותו לבעלים.
שלב 2 (הבעלים):  פותח את הקישור, מתחבר עם החשבון שלו ומאשר.
    בסוף הדפדפן שלו יעבור לכתובת שמתחילה ב-http://localhost:8765/ ויציג שגיאה
    ("לא ניתן להתחבר"). זה צפוי. הוא מעתיק את הכתובת המלאה משורת הכתובת ושולח אותה.
שלב 3 (כאן):     python auth_remote.py finish "<הכתובת ששלח>"
    → שומר את הטוקן ובודק שהוא שייך לערוץ גנזי חיים.

הקישור משלב 1 תקף רק עד שמריצים שלב 1 שוב.
"""
import json
import os
import pickle
import sys

# הכתובת המוחזרת היא http://localhost, וזה תקין עבור אפליקציית Desktop
os.environ["OAUTHLIB_INSECURE_TRANSPORT"] = "1"

from google_auth_oauthlib.flow import InstalledAppFlow  # noqa: E402
from googleapiclient.discovery import build  # noqa: E402

import config  # noqa: E402
from common import log  # noqa: E402

REDIRECT_URI = "http://localhost:8765/"
STATE_FILE = os.path.join(config.BASE_DIR, "auth_remote_state.json")


def make_flow(**kwargs):
    flow = InstalledAppFlow.from_client_secrets_file(config.CREDENTIALS_FILE, config.SCOPES, **kwargs)
    flow.redirect_uri = REDIRECT_URI
    return flow


def step_url():
    flow = make_flow(autogenerate_code_verifier=True)
    url, state = flow.authorization_url(access_type="offline", prompt="select_account consent")
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump({"state": state, "code_verifier": flow.code_verifier}, f)
    print("\nשלח את הקישור הזה לבעלים של הערוץ:\n")
    print(url)
    print("\nאחרי האישור, הוא צריך להעתיק את הכתובת המלאה (http://localhost:8765/?...) ולשלוח אותה.")


def step_finish(response_url):
    if not os.path.exists(STATE_FILE):
        raise SystemExit("❌ לא נמצא קובץ מצב. הרץ קודם: python auth_remote.py url")
    with open(STATE_FILE, encoding="utf-8") as f:
        saved = json.load(f)

    flow = make_flow(state=saved["state"], code_verifier=saved["code_verifier"])
    flow.fetch_token(authorization_response=response_url.strip())
    creds = flow.credentials

    youtube = build("youtube", "v3", credentials=creds, cache_discovery=False)
    items = youtube.channels().list(part="snippet", mine=True).execute().get("items", [])
    if not items or items[0]["id"] != config.TARGET_CHANNEL_ID:
        got = f'{items[0]["id"]} ({items[0]["snippet"]["title"]})' if items else "ללא ערוץ"
        raise SystemExit(f"❌ האישור ניתן לערוץ {got} ולא לגנזי חיים. צריך להתחבר עם החשבון שבבעלותו הערוץ.")

    with open(config.TOKEN_FILE, "wb") as f:
        pickle.dump(creds, f)
    os.remove(STATE_FILE)
    log.info("✅ נשמר טוקן לערוץ: %s", items[0]["snippet"]["title"])


if __name__ == "__main__":
    if len(sys.argv) >= 2 and sys.argv[1] == "url":
        step_url()
    elif len(sys.argv) >= 3 and sys.argv[1] == "finish":
        step_finish(sys.argv[2])
    else:
        print(__doc__)
