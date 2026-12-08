"""הגדרות פרויקט העברת השיעורים לערוץ גנזי חיים."""
import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# --- ערוצים ---
TARGET_CHANNEL_ID = "UCvrueqpp5TJdrfW6M0zdg7Q"   # @ginzei-haim (יעד)
SOURCE_CHANNEL_ID = "UCjCwvHzEeN0dGO4eaaQi6KQ"   # @hachiem.vehashalom (מקור)

# --- נתוני האתר ---
SITE_URL = "https://ginzei-haim.org"
SITE_LESSONS_JS = f"{SITE_URL}/data/lessons.js"
SITE_MEDIA_JS = f"{SITE_URL}/data/media.js"
FILES_BASE = "https://files.ginzei-haim.org"

# --- OAuth ---
CREDENTIALS_FILE = os.path.join(BASE_DIR, "..", "credentials.json")
TOKEN_FILE = os.path.join(BASE_DIR, "token_ginzei.pickle")
# scope מלא: העלאה + פתיחת פלייליסטים + קריאה
SCOPES = ["https://www.googleapis.com/auth/youtube"]
READONLY_TOKEN_FILE = os.path.join(BASE_DIR, "token_readonly.pickle")
READONLY_SCOPES = ["https://www.googleapis.com/auth/youtube.readonly"]

# --- קבצי עבודה ---
VIDEOS_CSV = os.path.join(BASE_DIR, "ginzei_videos.csv")
PLAYLISTS_CSV = os.path.join(BASE_DIR, "ginzei_playlists.csv")
DOWNLOAD_DIR = os.path.join(BASE_DIR, "downloads")
BIN_DIR = os.path.join(BASE_DIR, "bin")
LOG_FILE = os.path.join(BASE_DIR, "ginzei_transfer.log")

# --- תיאור ---
# השורה שמתווספת לכל תיאור (זהה לנוסח שכבר קיים בסרטונים של ערוץ גנזי חיים)
SITE_LINE = "👍 👍 👍 תתחברו לאתר של כל השיעורים של גנזי חיים לפי הקישור: https://ginzei-haim.org 👍 👍 👍"
# שורת הכותרת של דפי המקורות בתיאור המקורי
SOURCES_HEADER = "דפי מקורות:"

# --- העלאה ---
PRIVACY_STATUS = "public"     # public / unlisted / private
COPY_THUMBNAIL = False        # thumbnails.set עולה 50 יחידות מכסה לכל סרטון
COPY_RECORDING_DATE = True    # תאריך הפרסום המקורי נשמר כ-recordingDate
MAX_UPLOADS_PER_RUN = 100     # מגבלת ברירת מחדל של videos.insert ליום

# פלייליסטים מהאתר שלא נפתחים ביוטיוב (הסרטונים עדיין מועתקים)
SKIP_PLAYLIST_IDS = set()
# שינוי שם לפלייליסט ביוטיוב.
# "more" = קבוצה שהאתר יוצר לסרטונים שאינם בשום פלייליסט → נפתח כפלייליסט כללי
PLAYLIST_NAME_OVERRIDES = {"more": "כללי - שיעורים נוספים"}
PLAYLIST_PRIVACY = "public"

# --- yt-dlp ---
YTDLP_FORMAT = "bv*[ext=mp4][height<=1080]+ba[ext=m4a]/b[ext=mp4]/bv*+ba/b"
# אם יוטיוב חוסם הורדות ("Sign in to confirm you're not a bot"):
# שם דפדפן שמחובר ליוטיוב, למשל "chrome" / "edge" / "firefox". None = בלי עוגיות
YTDLP_COOKIES_BROWSER = None
YTDLP_JS_RUNTIME = "node"
SLEEP_BETWEEN_VIDEOS = 5  # שניות
