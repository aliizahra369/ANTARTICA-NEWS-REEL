#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Antartica News Bot
------------------
Two kinds of runs (RUN_KIND):
  full = YouTube bulletin + Facebook + Instagram Reel      reel = ONLY an Instagram Reel (+ TikTok copy)
Every Reel has 2-4 short stories (REEL_STORIES), half Middle East, half rest of the world.
Pipeline of a full run:
  1. Gemini + Google Search  -> real political news script (JSON)
  2. edge-tts (gTTS fallback)-> narration audio
  3. Pixabay                 -> stock images (gradient fallback)
  4. ffmpeg                  -> 1280x720 slideshow video with audio
  5. YouTube Data API        -> upload
  6. Facebook Page + Instagram Reels + TikTok copy (vertical 9:16, one story, burned-in Arabic subtitles)
  7. archive.json            -> history (committed back by the workflow)

Environment variables:
  GEMINI_API_KEY, PIXABAY_API_KEY
  YOUTUBE_CLIENT_ID, YOUTUBE_CLIENT_SECRET, YOUTUBE_REFRESH_TOKEN
  VIDEO_LANGUAGE   ar | en        (default ar)
  YOUTUBE_PRIVACY  private | unlisted | public   (default private)
  GEMINI_MODEL     optional override of the model name
  INSTAGRAM_USER_ID, INSTAGRAM_PAGE_TOKEN   optional: publish the vertical copy as an Instagram Reel
  INSTAGRAM_ENABLED  1 | 0   (default 1; set 0 to switch Instagram off without removing secrets)
  BULLETIN_MODE    auto | me | world   (auto = by Damascus time: before MODE_SWITCH Middle East, after it great powers)
  MODE_SWITCH      HH:MM Damascus time, default 18:50
  DRY_RUN          1 = build the video but do not upload (saved to output/latest.mp4)
"""
import asyncio
import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import xml.etree.ElementTree as ET
from html import unescape
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parent
ARCHIVE_FILE = ROOT / "archive.json"
OUTPUT_DIR = ROOT / "output"
WORK = Path(tempfile.mkdtemp(prefix="newsbot_"))


def env(name, default=""):
    return (os.environ.get(name) or default).strip()


GEMINI_API_KEY = env("GEMINI_API_KEY")
PIXABAY_API_KEY = env("PIXABAY_API_KEY")
YT_CLIENT_ID = env("YOUTUBE_CLIENT_ID")
YT_CLIENT_SECRET = env("YOUTUBE_CLIENT_SECRET")
YT_REFRESH_TOKEN = env("YOUTUBE_REFRESH_TOKEN")
VIDEO_LANGUAGE = env("VIDEO_LANGUAGE", "ar").lower()
if VIDEO_LANGUAGE not in ("ar", "en"):
    VIDEO_LANGUAGE = "ar"
FB_PAGE_ID = env("FACEBOOK_PAGE_ID")
# The newer page token (made for Instagram) also works for Facebook, so it is used first.
FB_PAGE_TOKEN = env("INSTAGRAM_PAGE_TOKEN") or env("FACEBOOK_PAGE_TOKEN")
FB_ENABLED = bool(FB_PAGE_ID and FB_PAGE_TOKEN)
IG_USER_ID = env("INSTAGRAM_USER_ID")
IG_TOKEN = env("INSTAGRAM_PAGE_TOKEN")
IG_ENABLED = bool(IG_USER_ID and IG_TOKEN) and env("INSTAGRAM_ENABLED", "1") == "1"
GRAPH_VERSION = env("GRAPH_VERSION", "v25.0")
# Public GitHub Pages repo that hosts the Instagram video for a few minutes (Instagram needs a public URL)
REELS_TOKEN = env("REELS_TOKEN")
REELS_REPO = env("REELS_REPO", "aliizahra369/ANTARTICA-REELS")
REELS_PAGES = env("REELS_PAGES", "https://aliizahra369.github.io/ANTARTICA-REELS")
PRIVACY = env("YOUTUBE_PRIVACY", "private").lower()
if PRIVACY not in ("private", "unlisted", "public"):
    PRIVACY = "private"
DRY_RUN = env("DRY_RUN", "0") == "1"
MAKE_VERTICAL = env("MAKE_VERTICAL", "1") == "1"   # also build a 9:16 copy for TikTok
# YouTube Shorts (since 2026-12-31): the Reel is also uploaded to YouTube as a Short.
# The YouTube quota allows about 6 uploads per day, so only the runs in these Berlin hours upload a Short
# (default 09:47, 12:47, 15:17, 17:17, 19:17, 20:17), and never more than SHORTS_MAX per YouTube quota day.
SHORTS_ON = env("SHORTS", "1") == "1"
SHORTS_HOURS = {int(x) for x in re.findall(r"\d+", env("SHORTS_HOURS", "9,12,15,17,19,20"))}
try:
    SHORTS_MAX = int(env("SHORTS_MAX", "6"))
except ValueError:
    SHORTS_MAX = 6
# English subtitles under the Arabic ones in the Reel (cover stays Arabic). SUBTITLES_EN=0 switches them off.
SUBS_EN = env("SUBTITLES_EN", "1") == "1"
# Long YouTube bulletins are OFF since 2026-12-31: a "full" run becomes a Reel run. LONG_VIDEOS=1 brings them back.
LONG_VIDEOS = env("LONG_VIDEOS", "0") == "1"
BULLETIN_MODE = env("BULLETIN_MODE", "auto").lower()   # auto | me | world
if BULLETIN_MODE not in ("auto", "me", "world"):
    BULLETIN_MODE = "auto"
MODE = "world"   # set in main(): "me" = Middle East bulletin, "world" = great powers bulletin
FOCUS = (env("FOCUS") or "").strip()[:200]   # optional editorial focus, e.g. "Iran-US war" or "Syria"
# RUN_KIND: full = YouTube bulletin + Facebook + Instagram Reel, reel = ONLY an Instagram Reel (+ TikTok copy)
RUN_KIND = env("RUN_KIND", "full").lower()
if RUN_KIND not in ("full", "reel"):
    RUN_KIND = "full"
RUN_KIND_ASKED = RUN_KIND
if RUN_KIND == "full" and not LONG_VIDEOS:
    RUN_KIND = "reel"
try:   # number of short stories in every Reel: 2 to 4, half Middle East, half rest of the world
    REEL_N = max(2, min(4, int(env("REEL_STORIES", "2"))))
except ValueError:
    REEL_N = 2
PERSON_IMAGES = set()   # image paths that are portraits of a person named in the story (best covers)
RAW_OF = {}             # prepared 16:9 image -> original downloaded picture (the cover uses the original, uncropped)
RUN_IMAGES = []         # non-portrait images used in this run (saved in archive.json, not reused for ~1 day)
BLOCKED_IMAGES = set()  # non-portrait images already used in the last ~26 hours
RECENT_24 = []          # stories published in the last 24 hours (repeat check)
ALLOW_REPEAT = False    # True only as a last resort, when the model finds no new story after 3 tries

# Newest first. Gemini 2.5 models are being retired, so they are NOT listed.
DEFAULT_MODELS = ["gemini-3.8-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite"]
BAD_MODEL_WORDS = (
    "image", "tts", "live", "audio", "embedding", "native", "transcribe",
    "imagen", "veo", "omni", "robotics", "computer", "learnlm", "lite-preview",
)

VOICES = {"ar": "ar-SA-HamedNeural", "en": "en-US-GuyNeural"}

CHANNEL_NAME = env("CHANNEL_NAME", "Antartica News")
# NAMES_IN_ENGLISH=1: the voice says foreign names (people, outlets, the channel) in English letters,
# so they are pronounced the English way. Arab names stay Arabic. Set "0" in bot.yml for the old way.
# 2026-12-31: OFF by default - the Arabic voice reads Latin letters badly, so ALL names are written in Arabic letters.
NAMES_EN = env("NAMES_IN_ENGLISH", "0") == "1"
CHANNEL_NAME_AR = env("CHANNEL_NAME_AR", "Antartica News" if NAMES_EN else "أنتارتيكا نيوز")
WATERMARK_TEXT = env("WATERMARK_TEXT", CHANNEL_NAME.upper())


def clean_sources(sources, limit=4):
    out = []
    if isinstance(sources, list):
        for x in sources:
            t = re.sub(r"<[^>]+>", "", str(x))
            t = re.sub(r"[<>\[\]]", "", t).strip()
            if t and t.lower() not in [o.lower() for o in out]:
                out.append(t)
            if len(out) >= limit:
                break
    return out


AR_SPOKEN = {
    "dw": "دويتشه فيله", "deutsche welle": "دويتشه فيله", "dw news": "دويتشه فيله",
    "bbc": "بي بي سي", "bbc news": "بي بي سي نيوز",
    "al jazeera": "الجزيرة", "aljazeera": "الجزيرة", "al jazeera english": "الجزيرة",
    "the guardian": "الغارديان", "guardian": "الغارديان",
    "npr": "إن بي آر", "france 24": "فرانس ٢٤", "france24": "فرانس ٢٤",
    "reuters": "رويترز", "associated press": "أسوشيتد برس", "ap": "أسوشيتد برس",
    "afp": "وكالة فرانس برس", "euronews": "يورونيوز",
    "channel news asia": "قناة نيوز آسيا", "cna": "قناة نيوز آسيا",
    "south china morning post": "ساوث تشاينا مورنينغ بوست",
    "the japan times": "جابان تايمز", "japan times": "جابان تايمز", "cnn": "سي إن إن", "bloomberg": "بلومبرغ",
    "bbc arabic": "بي بي سي عربي", "bbc news arabic": "بي بي سي عربي", "dw arabic": "دويتشه فيله عربي",
    "france 24 arabic": "فرانس ٢٤", "euronews arabic": "يورونيوز", "sky news arabia": "سكاي نيوز عربية",
}


ARAB_OUTLETS = {"dw": "Deutsche Welle", "dw news": "Deutsche Welle", "deutsche welle": "Deutsche Welle",
                "dw arabic": "Deutsche Welle", "al jazeera": "الجزيرة", "aljazeera": "الجزيرة", "al jazeera english": "الجزيرة",
                "sky news arabia": "سكاي نيوز عربية", "bbc arabic": "بي بي سي عربي", "bbc news arabic": "بي بي سي عربي"}


def spoken_source(name, lang):
    if lang != "ar":
        return name
    if NAMES_EN:   # English pronunciation; only Arab outlets keep their Arabic name
        return ARAB_OUTLETS.get(name.strip().lower(), name)
    return AR_SPOKEN.get(name.strip().lower(), name)


def intro_outro(lang, sources=None):
    names = clean_sources(sources)
    if lang == "ar":
        names = [spoken_source(x, "ar") for x in names]
        n = CHANNEL_NAME_AR
        src = ("اعتمدت هذه النشرة على تقارير من " + "، ".join(names) + ". ") if names else ""
        if MODE == "me":
            intro = f"مرحباً بكم في {n}، نشرتكم الإخبارية من الشرق الأوسط. إليكم أبرز ما يجري في المنطقة الآن."
        else:
            intro = f"مرحباً بكم في {n}، نشرتكم الإخبارية عن القوى الكبرى في العالم. إليكم أبرز ما يجري الآن."
        outro = (f"{src}كان هذا موجز {n}. شكراً لمتابعتكم. "
                 "إذا أعجبتكم النشرة فاشتركوا في القناة، وفعّلوا جرس التنبيهات، وشاركوا الفيديو مع أصدقائكم، "
                 "وإلى اللقاء في النشرة القادمة.")
        return intro, outro
    n = CHANNEL_NAME
    src = ("This bulletin draws on reporting from " + ", ".join(names) + ". ") if names else ""
    topic = "from the Middle East" if MODE == "me" else "on the world's great powers"
    return (
        f"Welcome to {n}, your news bulletin {topic}. Here is what is happening now.",
        f"{src}That was {n}. Thank you for watching. If you liked this bulletin, please subscribe, "
        "turn on notifications and share the video with your friends. See you in the next bulletin.",
    )


def log(msg):
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


# --------------------------------------------------------------------------
# Archive
# --------------------------------------------------------------------------
def load_archive():
    try:
        data = json.loads(ARCHIVE_FILE.read_text(encoding="utf-8"))
        return data if isinstance(data, list) else []
    except Exception:
        return []


def save_archive(archive):
    ARCHIVE_FILE.write_text(
        json.dumps(archive[-200:], ensure_ascii=False, indent=2), encoding="utf-8"
    )


# --------------------------------------------------------------------------
# 1) Gemini
# --------------------------------------------------------------------------
def candidate_models(client):
    seen = set()
    first = [env("GEMINI_MODEL")] if env("GEMINI_MODEL") else []
    for m in first + DEFAULT_MODELS:
        if m and m not in seen:
            seen.add(m)
            yield m
    # Last resort: ask the API which text models this key can really use.
    try:
        found = []
        for m in client.models.list():
            name = (m.name or "").replace("models/", "")
            low = name.lower()
            actions = getattr(m, "supported_actions", None) or []
            if (
                "generateContent" in actions
                and "flash" in low
                and not any(w in low for w in BAD_MODEL_WORDS)
                and name not in seen
            ):
                found.append(name)
        for name in sorted(found, reverse=True):
            seen.add(name)
            yield name
    except Exception as e:
        log(f"Could not list models: {e}")


def gemini_generate(prompt, use_search=False):
    from google import genai
    from google.genai import types

    client = genai.Client(api_key=GEMINI_API_KEY, http_options=types.HttpOptions(timeout=150000))
    kwargs = {"temperature": 0.5}
    if use_search:
        kwargs["tools"] = [types.Tool(google_search=types.GoogleSearch())]
    config = types.GenerateContentConfig(**kwargs)
    last_err = None
    t0 = time.time()
    busy = {"seen": False}
    for round_no in (1, 2, 3):
        if round_no > 1:
            if time.time() - t0 > 480 or not busy["seen"]:
                break
            wait = 60 if round_no == 2 else 150
            log(f"Gemini is busy - waiting {wait} s, then trying again (round {round_no}/3)")
            time.sleep(wait)
        result = _gemini_round(client, config, prompt, use_search, round_no, busy)
        if isinstance(result, tuple):
            return result
        last_err = result
    raise RuntimeError(f"All Gemini models failed. Last error: {last_err}")


def _gemini_round(client, config, prompt, use_search, round_no, busy):
    """Try the models once. Returns (model, text) or the last exception."""
    last_err = None
    for model in (list(candidate_models(client)) if round_no == 1 else list(DEFAULT_MODELS)):
        try:
            log(f"Gemini: model={model} search={use_search}")
            resp = client.models.generate_content(model=model, contents=prompt, config=config)
            text = (resp.text or "").strip()
            if not text:
                raise RuntimeError("empty response")
            return model, text
        except Exception as e:
            last_err = e
            s = str(e).lower()
            log(f"Gemini error ({model}): {str(e)[:700]}")
            if any(k in s for k in ("503", "unavailable", "429", "overloaded", "resource_exhausted")):
                busy["seen"] = True
            if "api key not valid" in s or "api_key_invalid" in s:
                raise RuntimeError(
                    "GEMINI_API_KEY is invalid. Create a new key in Google AI Studio "
                    "and update the GitHub secret."
                )
            time.sleep(3)  # then simply try the next model
    return last_err


# --------------------------------------------------------------------------
# News feeds (RSS) - gives Gemini real headlines without the paid search tool
# --------------------------------------------------------------------------
# (outlet, region, url) - several regions so each bulletin can cover Europe, the Americas and Asia
FEEDS = [
    ("BBC News", "Europe", "https://feeds.bbci.co.uk/news/world/europe/rss.xml"),
    ("BBC News", "Americas", "https://feeds.bbci.co.uk/news/world/us_and_canada/rss.xml"),
    ("BBC News", "Americas", "https://feeds.bbci.co.uk/news/world/latin_america/rss.xml"),
    ("BBC News", "Asia", "https://feeds.bbci.co.uk/news/world/asia/rss.xml"),
    ("BBC News", "Middle East", "https://feeds.bbci.co.uk/news/world/middle_east/rss.xml"),
    ("BBC News", "Africa", "https://feeds.bbci.co.uk/news/world/africa/rss.xml"),
    ("DW", "Europe", "https://rss.dw.com/rdf/rss-en-world"),
    ("France 24", "Europe", "https://www.france24.com/en/europe/rss"),
    ("Euronews", "Europe", "https://www.euronews.com/rss?format=mrss&level=theme&name=news"),
    ("The Guardian", "Americas", "https://www.theguardian.com/us-news/rss"),
    ("The Guardian", "World", "https://www.theguardian.com/world/rss"),
    ("NPR", "Americas", "https://feeds.npr.org/1004/rss.xml"),
    ("Al Jazeera", "World", "https://www.aljazeera.com/xml/rss/all.xml"),
    ("Channel News Asia", "Asia", "https://www.channelnewsasia.com/api/v1/rss-outbound-feed?_format=xml&category=6511"),
    ("South China Morning Post", "Asia", "https://www.scmp.com/rss/91/feed"),
    ("The Japan Times", "Asia", "https://www.japantimes.co.jp/feed/"),
]


# Middle East bulletin: Syria, Saudi Arabia and the other countries of the region (Lebanon included)
ME_FEEDS = [
    ("BBC News", "Middle East", "https://feeds.bbci.co.uk/news/world/middle_east/rss.xml"),
    ("The Guardian", "Middle East", "https://www.theguardian.com/world/middleeast/rss"),
    ("France 24", "Middle East", "https://www.france24.com/en/middle-east/rss"),
    ("BBC Arabic", "Middle East", "https://feeds.bbci.co.uk/arabic/middleeast/rss.xml"),
    ("France 24 Arabic", "Middle East", "https://www.france24.com/ar/middle-east/rss"),
    ("Sky News Arabia", "Middle East", "https://www.skynewsarabia.com/web/rss"),
    # general feeds: only items that mention the region are kept (region tag "World" = needs keyword check)
    ("Al Jazeera", "World", "https://www.aljazeera.com/xml/rss/all.xml"),
    ("DW Arabic", "World", "https://rss.dw.com/xml/rss-ar-all"),
    ("BBC Arabic", "World", "https://feeds.bbci.co.uk/arabic/rss.xml"),
    ("Euronews Arabic", "World", "https://arabic.euronews.com/rss?format=mrss"),
]
ME_KEYWORDS = (
    "syria", "damascus", "saudi", "riyadh", "iraq", "baghdad", "jordan", "amman", "turkey", "turkiye", "ankara",
    "kuwait", "qatar", "doha", "lebanon", "beirut", "emirates", "uae", "abu dhabi", "dubai", "bahrain", "oman", "yemen", "houthi",
    "egypt", "cairo", "gaza", "palestin", "israel", "west bank", "iran", "tehran", "gulf", "middle east", "hamas",
    "سوري", "دمشق", "السعود", "الرياض", "العراق", "بغداد", "الأردن", "عمان", "تركي", "أنقرة", "الكويت", "قطر", "لبنان", "بيروت",
    "الدوحة", "الإمارات", "أبوظبي", "دبي", "البحرين", "عُمان", "مسقط", "اليمن", "الحوثي", "مصر", "القاهرة", "غزة",
    "فلسطين", "إسرائيل", "الضفة", "إيران", "طهران", "الخليج", "الشرق الأوسط", "حماس",
)
# Great-powers bulletin: USA, China, Russia, EU/Europe, India, Japan ...
WORLD_FEEDS = FEEDS + [
    ("The Guardian", "Russia", "https://www.theguardian.com/world/russia/rss"),
    ("The Guardian", "China", "https://www.theguardian.com/world/china/rss"),
    ("BBC News", "Asia", "https://feeds.bbci.co.uk/news/world/asia/china/rss.xml"),
    ("BBC News", "Europe", "https://feeds.bbci.co.uk/news/business/rss.xml"),
]
LEBANON_WORDS = ("lebanon", "lebanese", "beirut", "لبنان", "لبناني", "بيروت")   # no longer excluded (since 2026-12-15)


def _local(tag):
    return tag.rsplit("}", 1)[-1].lower()


def parse_feed(xml_bytes, source, region="World", limit=6):
    items = []
    root = ET.fromstring(xml_bytes)
    for el in root.iter():
        if _local(el.tag) != "item":
            continue
        d = {_local(c.tag): (c.text or "") for c in el}
        title = unescape(re.sub(r"<[^>]+>", "", d.get("title", ""))).strip()
        desc = unescape(re.sub(r"<[^>]+>", " ", d.get("description", ""))).strip()
        desc = re.sub(r"\s+", " ", desc)[:260]
        if title:
            items.append({"source": source, "region": region, "title": title, "summary": desc})
        if len(items) >= limit:
            break
    return items


def _fetch_one(feed):
    name, region, url = feed
    try:
        r = requests.get(url, timeout=12, headers={"User-Agent": "Mozilla/5.0"})
        if r.status_code == 200:
            return name, region, parse_feed(r.content, name, region), None
        return name, region, [], f"HTTP {r.status_code}"
    except Exception as e:
        return name, region, [], str(e)[:120]


def fetch_headlines(mode="world"):
    from concurrent.futures import ThreadPoolExecutor

    feeds = ME_FEEDS if mode == "me" else WORLD_FEEDS
    allitems = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        for name, region, got, err in ex.map(_fetch_one, feeds):
            if err:
                log(f"RSS {name} [{region}] error: {err}")
            else:
                log(f"RSS {name} [{region}]: {len(got)} items")
                allitems += got
    if mode == "me":
        kept = []
        for h in allitems:
            text = (h["title"] + " " + h["summary"]).lower()
            if h["region"] == "World":                     # general feed: keep only Middle East items
                if not any(w in text for w in ME_KEYWORDS):
                    continue
                h["region"] = "Middle East"
            kept.append(h)
        allitems = kept
    seen, out = set(), []
    for h in allitems:   # drop duplicates (same title from the same outlet)
        k = (h["source"], h["title"].lower())
        if k not in seen:
            seen.add(k)
            out.append(h)
    return out


MODE_SWITCH = env("MODE_SWITCH", "18:50")   # Damascus time HH:MM: before = Middle East bulletins, from then on = great powers


def pick_mode(archive=None):
    """Runs before MODE_SWITCH (Damascus time) = Middle East bulletin, runs after it = great-powers bulletin.
    With the 6 daily runs 16:17-21:17 Damascus this gives 3 + 3. Delayed runs are tolerated."""
    if BULLETIN_MODE in ("me", "world"):
        return BULLETIN_MODE
    from datetime import timedelta
    now = datetime.now(timezone.utc).astimezone(timezone(timedelta(hours=3)))   # Damascus = UTC+3
    try:
        hh, mm = [int(x) for x in MODE_SWITCH.split(":")]
    except Exception:
        hh, mm = 18, 50
    return "me" if (now.hour, now.minute) < (hh, mm) else "world"


def last24_text():
    if not RECENT_24:
        return ""
    lines = "\n".join(f"  - {r['title']}" for r in RECENT_24[-40:])
    return ("- ALREADY PUBLISHED IN THE LAST 24 HOURS (FORBIDDEN): never choose a reel story about the SAME EVENT as one of "
            "these, even with other words or another angle. Only a clearly NEW development is allowed (for example the "
            "result of a meeting that was announced before), and then its headline must say what is new:\n" + lines + "\n")


def reel_rules():
    n_me = math.ceil(REEL_N / 2)
    n_w = REEL_N - n_me
    total = REEL_N + 2
    return (
        last24_text() +
        f"- REEL (short vertical Instagram/TikTok/YouTube Shorts video, about {25 * REEL_N + 15} seconds): give exactly {total} "
        f"DIFFERENT stories ({REEL_N} are used, 2 are reserves): {n_me + 1} from the Middle East (Arab countries including "
        f"Lebanon, Iran, Turkey, Israel/Palestine) and {n_w + 1} from the rest of the world (great powers first: United States, "
        "China, Russia, Europe, India, Japan). Every story must be a different event. "
        "They must NOT repeat any story of the recent lists above, unless there are genuinely new developments. "
        "ORDER: put FIRST the story with the best-known PERSON (head of state, king, crown prince, famous leader), because a "
        "famous face makes people watch. Each reel story \"text\" is 45 to 60 words of spoken narration, standalone, starting "
        "with the country in a natural way (for example \"في السعودية، ...\" / \"وفي واشنطن، ...\"), naming the source "
        "outlet once, plain facts only. Each story \"hook\" is ONE short sentence (max 12 words) about THIS story that makes "
        "people stop scrolling, true to the facts, no clickbait; \"reel.hook\" = the hook of the first story.\n"
        "- IMAGES for every reel story: \"image_topics\" = 3 to 5 exact English Wikipedia titles of the places, institutions "
        "and PEOPLE of THIS story (a person only if this story names him or her; the famous person FIRST), and "
        "\"summary_en\" = 1-2 English sentences with the key facts and the full names of the people of this story. "
        "\"people_en\" = the full English names (exactly as the English Wikipedia article title) of every politician or "
        "leader this story names, the most important first: THEIR PHOTO is the first picture of the story."
    )


REEL_JSON = """  "reel": {{
    "hook": "ONE short catchy opening sentence in {lang_name} (max 12 words)",
    "stories": [
      {{
        "area": "me or world",
        "region": "country or region in English, e.g. Saudi Arabia | Lebanon | United States | China",
        "headline_en": "short headline",
        "headline_ar": "عنوان قصير",
        "summary_en": "1-2 English sentences: key facts + full names of the people",
        "people_en": ["full English names of the politicians / leaders named in this story, most important first"],
        "hook": "ONE short catchy sentence about THIS story in {lang_name} (max 12 words)",
        "text": "45 to 60 words of narration in {lang_name}",
        "sources": ["outlet names"],
        "image_topics": ["3 to 5 exact English Wikipedia titles, the famous person first"],
        "image_keywords": ["2 English stock photo phrases, never names of real people"]
      }}
    ]
  }},"""


def build_reel_prompt(recent_titles, headlines=None):
    """Prompt for a Reel-only run (no YouTube bulletin)."""
    today = datetime.now(timezone.utc).strftime("%A, %d %B %Y")
    recent = "\n".join(f"- {t}" for t in recent_titles[-60:]) or "- (none yet)"
    lang_name = "Modern Standard Arabic" if VIDEO_LANGUAGE == "ar" else "English"
    if headlines:
        lines = [f"[{h.get('region', 'World')} | {h['source']}] {h['title']} :: {h['summary']}" for h in headlines]
        source_text = ("Below are today's headlines from major news outlets, tagged with [region | outlet]. Use ONLY facts "
                       "contained in these items. Do not add facts.\n\nHEADLINES:\n" + "\n".join(lines))
    else:
        source_text = "Use Google Search to find the most important political news of the last 24 hours."
    return f"""You are the editor of an independent Arabic political news channel on Instagram.
Today is {today} (UTC). {source_text}

Recently published stories (do not repeat them):
{recent}

Rules:
- Report only facts found in the provided sources. Attribute claims. No speculation, no invented quotes, no sensational language. Neutral tone.
- Plain text only: no markdown, no emojis, no URLs, no citation numbers. Never ask viewers to follow or subscribe and never name the channel.
{names_rule_text()}
{reel_rules()}

Return ONLY one valid JSON object, no markdown fences, with exactly these keys:
{{
{REEL_JSON.format(lang_name=lang_name)}
  "tags": ["8 to 12 short tags in English and Arabic"]
}}"""


def names_rule_text():
    if VIDEO_LANGUAGE == "ar" and NAMES_EN:
        return (
            "- NAMES IN THE SPOKEN TEXT (every \"text\" and \"reel.hook\"): write the names of NON-Arab people, "
            "non-Arab cities and organisations, and of news outlets, in English Latin letters exactly as in English "
            "(e.g. Volodymyr Zelensky, Friedrich Merz, Keir Starmer, Xi Jinping, NATO, BBC, Deutsche Welle, Reuters), "
            "so the voice pronounces them the English way. Arab people, Arab countries and cities, Iran and Turkey, and "
            "Al Jazeera stay in Arabic letters. Use exactly the same spelling every time.\n"
            "- In ALL HEADLINES, the YouTube titles and the thumbnail title use Arabic letters only, with the most common "
            "spelling used by Al Jazeera and BBC Arabic (e.g. زيلينسكي، ترامب، ميرتس، ستارمر), always the same spelling."
        )
    if VIDEO_LANGUAGE == "ar":
        return (
            "- ARABIC LETTERS ONLY in every \"text\", \"hook\", \"reel.hook\" and every Arabic headline (headline_ar, titles): never write a single Latin letter there (the English fields stay English). "
            "Write ALL names in Arabic letters with the most common spelling used by Al Jazeera and BBC Arabic, always the same: "
            "people (ترامب، بوتين، زيلينسكي، ميرتس، ماكرون، ستارمر، شي جين بينغ، نتنياهو، آيزنكوت), countries and cities "
            "(الولايات المتحدة، واشنطن، فلوريدا، موسكو، بكين، برلين، لندن، باريس، كييف), organisations (الناتو، الأمم المتحدة، "
            "الاتحاد الأوروبي) and news outlets (رويترز، بي بي سي، دويتشه فيله، الغارديان، الجزيرة، فرانس ٢٤، يورونيوز، "
            "أسوشيتد برس). Write numbers as words or Arabic digits."
        )
    return (
        "- Write every outlet and organisation name the way it is pronounced in the narration language, "
        "with the most common spelling, always the same."
    )


def build_prompt(recent_titles, headlines=None):
    today = datetime.now(timezone.utc).strftime("%A, %d %B %Y")
    recent = "\n".join(f"- {t}" for t in recent_titles[-60:]) or "- (none yet)"
    lang_name = "Modern Standard Arabic" if VIDEO_LANGUAGE == "ar" else "English"
    if headlines:
        lines = [f"[{h.get('region', 'World')} | {h['source']}] {h['title']} :: {h['summary']}"
                 for h in headlines]
        source_text = (
            "Below are today's headlines from major news outlets, tagged with [region | outlet]. "
            "Use ONLY facts contained in these items (combine items about the same story). "
            "Do not add facts that are not in the items.\n\nHEADLINES:\n" + "\n".join(lines)
        )
    else:
        source_text = ("Use Google Search to find the most important political news of the last "
                       "24 hours worldwide, from several regions.")
    n_st = 6 if MODE == "me" else 5
    if MODE == "me":
        scope = (
            "SCOPE OF THIS BULLETIN: news from the Arabic-speaking Middle East. Cover Syria and Saudi Arabia first, and "
            "neighbouring countries as the news requires (Lebanon, Iraq, Jordan, Turkey, Gulf states, Yemen, Egypt, Palestine/Israel, Iran). "
            "Each story must be about a different country or "
            "a clearly different event; do not use more than two stories about the same country. "
        )
        spread = (f"Produce ONE news bulletin made of {n_st} DIFFERENT stories (never fewer than 4), spread over several countries. ")
    else:
        scope = (
            "SCOPE OF THIS BULLETIN: the biggest news about the world's great powers and superpowers: the United States, "
            "China, Russia, the European Union and its leading states (Germany, France, the United Kingdom), India and Japan "
            "(diplomacy, security, trade and sanctions, elections and policy, economy, technology competition, alliances). "
            "Each story must be about a different power or a clearly different event. "
        )
        spread = (f"Produce ONE news bulletin made of {n_st} DIFFERENT stories (never fewer than 4), spread over different great powers. ")
    if FOCUS:
        structure = (
            scope + f"EDITOR'S FOCUS FOR THIS BULLETIN: \"{FOCUS}\". Produce ONE news bulletin made of {n_st} DIFFERENT stories "
            "(never fewer than 3). At least half of the stories MUST be about this focus, each from a different angle "
            "(for example: latest developments, diplomacy and negotiations, military or security side, economic impact, "
            "reactions of other countries, humanitarian situation). Use only angles supported by the provided sources. "
            "If the sources contain too little about the focus, fill the remaining stories with the biggest other news "
            "within the scope, and never invent facts about the focus. The focus stories may overlap in country, but each must "
            "report different facts, and none may resemble these recently published stories (unless there are genuinely new developments):"
        )
    else:
        structure = (
            scope + spread + "Choose the most important political / diplomatic / security / economic-policy stories. "
            "None may resemble these recently published stories (unless there are genuinely new developments):"
        )
    kind = "Middle East news" if MODE == "me" else "great-powers news"
    names_rule = names_rule_text()
    words = "110 to 140" if MODE == "me" else "110 to 150"
    return f"""You are the editor of an independent political news video channel ({kind} bulletin).
Today is {today} (UTC). {source_text}

{structure}
{recent}

Rules:
- Report only facts found in the provided sources. Attribute claims (for example "according to BBC News"). No speculation, no invented quotes, no sensational language. Neutral tone; present the main sides when relevant.
- Each story text is spoken narration written in {lang_name}: plain text only. No markdown, no headings, no bullet points, no emojis, no URLs, no citation numbers.
- Each story text is {words} words. Begin it with a short transition that names the region or country (for example "We start in Syria..." / "ننتقل إلى سوريا..."), name the source outlet inside the sentence at least once, and end it with one clear sentence on why it matters. The FIRST story starts with a one-sentence hook for the whole bulletin.
- ONE story = ONE subject. Never insert a sentence about a different event, country or company into a story (no side remarks, no "meanwhile" items). For the BULLETIN stories, ignore every provided item that does not belong to the scope of this bulletin (the REEL below may use all items).
- No greeting, no channel name and no sign-off: the channel adds its own intro and outro.
{names_rule}
- Never ask viewers to follow or subscribe and never name the channel inside any "text" or "reel.hook" (the channel adds this itself, only once).
{reel_rules()}
- ORDER: put FIRST the story whose main person or country is the best known worldwide (a head of state, a famous leader, a superpower), because people search for these names.
- The YouTube titles must start with the best-known person name (or, if there is none, the country name) of the FIRST story, then a few words on what happened, then one or two other stories, for example "زيلينسكي في لندن، اعتزال شومر وتحذيرات صاروخية صينية". Max 70 characters, accurate, no clickbait, no exaggeration, no false claims. Only names that really appear in the stories.
- "thumbnail_title" is 3 to 7 words for the video thumbnail about the FIRST story, starting with the same famous name (for example "زيلينسكي في لندن").
- IMAGES: for EACH story give "image_topics": 3 to 5 exact English Wikipedia article titles of the places, institutions and PEOPLE that THIS story is about. A person may be listed ONLY if this story names him or her. Never list a person only because he or she is linked to the country (no former rulers, no leaders who are not part of this story). Also give "summary_en": one or two English sentences with the key facts and the full names of every person this story mentions.

Return ONLY one valid JSON object, no markdown fences, with exactly these keys:
{{
  "headline_en": "short headline of the whole bulletin",
  "headline_ar": "عنوان قصير للنشرة كاملة",
  "youtube_title_en": "max 90 characters, attractive",
  "youtube_title_ar": "max 70 characters, starts with the famous name",
  "thumbnail_title_en": "3 to 7 words, starts with the famous name",
  "thumbnail_title_ar": "3 إلى 7 كلمات تبدأ بالاسم المشهور",
  "stories": [
    {{
      "region": "the country or region of this story in English, e.g. Syria | Saudi Arabia | Iraq | United States | China | Russia | Europe",
      "headline_en": "short headline of this story",
      "headline_ar": "عنوان قصير لهذا الخبر",
      "summary_en": "1-2 English sentences: key facts + full names of the people in THIS story",
      "people_en": ["full English names of the politicians / leaders named in THIS story, most important first"],
      "text": "narration of this story in {lang_name}",
      "sources": ["outlet names used for this story"],
      "image_topics": ["3 to 5 exact English Wikipedia titles for THIS story only: country, city, place, institution, and named people of THIS story"],
      "image_keywords": ["2 English stock photo phrases for THIS story, e.g. 'Riyadh skyline', 'Red Sea cargo ship'; never names of real people"]
    }}
  ],
{REEL_JSON.format(lang_name=lang_name)}
  "tags": ["10 to 14 short tags in English and Arabic"]
}}"""


def parse_json(text):
    t = text.strip()
    t = re.sub(r"^```(?:json)?\s*", "", t)
    t = re.sub(r"\s*```$", "", t)
    try:
        return json.loads(t)
    except Exception:
        m = re.search(r"\{.*\}", t, re.S)
        if not m:
            raise
        return json.loads(m.group(0))


REQUIRED_KEYS = ("headline_en", "headline_ar", "youtube_title_en", "youtube_title_ar")


def clean_script(text):
    text = re.sub(r"\[\d+(?:,\s*\d+)*\]", "", text)      # [1] citation markers
    text = re.sub(r"https?://\S+", "", text)              # urls
    text = re.sub(r"[*#_`>~|]", "", text)                 # markdown leftovers
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


FOLLOW_WORDS = ("تابعونا", "تابعوا", "اشتركوا", "antartica news", "أنتاركتيكا نيوز", "انتاركتيكا نيوز",
                "أنتارتيكا نيوز", "انتارتيكا نيوز", "subscribe", "follow us")


def drop_follow_lines(text):
    """Remove sentences that ask to follow/subscribe or name the channel (the code adds this ONCE itself)."""
    parts = re.split(r"(?<=[.!?؟])\s+", text.strip())
    keep = [x for x in parts if not any(w in x.lower() for w in FOLLOW_WORDS)]
    return " ".join(keep).strip() or text


FAMOUS_TITLES = {   # key of FAMOUS_PEOPLE -> English Wikipedia article (portrait used when the story names the person)
    "assad": "Bashar al-Assad", "sharaa": "Ahmed al-Sharaa", "putin": "Vladimir Putin", "trump": "Donald Trump",
    "biden": "Joe Biden", "erdogan": "Recep Tayyip Erdoğan", "netanyahu": "Benjamin Netanyahu",
    "khamenei": "Ali Khamenei", "pezeshkian": "Masoud Pezeshkian", "salman": "Mohammed bin Salman",
    "xi": "Xi Jinping", "zelensky": "Volodymyr Zelenskyy", "macron": "Emmanuel Macron", "merz": "Friedrich Merz",
    "scholz": "Olaf Scholz", "starmer": "Keir Starmer", "modi": "Narendra Modi", "kim": "Kim Jong Un",
    "sisi": "Abdel Fattah el-Sisi", "abdullah": "Abdullah II of Jordan", "tamim": "Tamim bin Hamad Al Thani",
}


def _word_in(word, text):
    if re.fullmatch(r"[a-z .'-]+", word):          # Latin: whole word only ("modi" must not match "modified")
        return re.search(r"(?<![a-z])" + re.escape(word) + r"(?![a-z])", text) is not None
    return word in text


def famous_in_story(st):
    """English Wikipedia titles of famous leaders that this story really names."""
    txt = " ".join(str(st.get(k) or "") for k in ("headline_en", "headline_ar", "summary_en", "text")).lower()
    out = []
    for key, words in FAMOUS_PEOPLE.items():
        if key in FAMOUS_TITLES and any(_word_in(w, txt) for w in words):
            out.append(FAMOUS_TITLES[key])
    return out


def _clean_story(st, min_words):
    if not isinstance(st, dict):
        return None
    st["text"] = drop_follow_lines(clean_script(str(st.get("text", ""))))
    if len(st["text"].split()) < min_words:
        return None
    if not st.get("headline_en") or not st.get("headline_ar"):
        return None
    srcs = st.get("sources")
    st["sources"] = srcs if isinstance(srcs, list) else ([str(srcs)] if srcs else [])
    st["region"] = str(st.get("region") or "World")
    st["summary_en"] = str(st.get("summary_en") or "")
    st["hook"] = drop_follow_lines(clean_script(str(st.get("hook") or "")))
    for k in ("image_topics", "image_keywords"):
        v = st.get(k)
        v = v if isinstance(v, list) else ([v] if v else [])
        st[k] = [str(x).strip() for x in v if str(x).strip()][:6]
    # PEOPLE FIRST: the politicians named in the story (and every famous leader it names) lead the picture list,
    # so their portrait is the first picture and the cover of the Reel / thumbnail
    pe = st.get("people_en")
    pe = pe if isinstance(pe, list) else ([pe] if pe else [])
    people = []
    for x in [str(v).strip() for v in pe] + famous_in_story(st):
        if x and x.lower() not in [y.lower() for y in people]:
            people.append(x)
    st["people_en"] = people[:4]
    rest = [x for x in st["image_topics"] if x.lower() not in [y.lower() for y in people]]
    st["image_topics"] = (people[:4] + rest)[:8]
    if st["region"] and st["region"] not in st["image_topics"]:
        st["image_topics"].append(st["region"])   # at least the country/region as image topic
    return st


# ---- Repeat check: no story about the same event as in the last 24 hours ---------------------------------
STOP_WORDS = set("""the and for with from that this over after into amid says said will has have its his her their new
first time meets meet meeting talks president minister prime leader government state states news report reports about
against more than also been was were are not but who what when where which while there they them would could should may
might can one two three four five year years week day days amid during under after before between other some such only
just very most many much again back still says say told tells call calls calls urged urges hold holds held set sets""".split())


def _kw(text):
    return {w for w in re.findall(r"[a-z][a-z'-]{2,}", str(text).lower()) if w not in STOP_WORDS}


def _surnames(people):
    out = set()
    for p in people or []:
        toks = [t for t in re.split(r"[\s-]+", re.sub(r"\(.*?\)", "", str(p)).lower()) if len(t) >= 3]
        if toks:
            out.add(toks[-1])
    return out


def _story_rec(headline, summary="", people=None):
    return {"title": str(headline or "").strip(), "hwords": _kw(headline),
            "words": _kw(f"{headline} {summary}"), "people": _surnames(people)}


def _jac(a, b):
    return len(a & b) / len(a | b) if a and b else 0.0


def _same_event(a, b):
    jh, jf = _jac(a["hwords"], b["hwords"]), _jac(a["words"], b["words"])
    if jh >= 0.4 or jf >= 0.3:
        return True
    return bool(a["people"] & b["people"]) and (jh >= 0.25 or jf >= 0.2)


def is_repeat(st, others=None):
    """Title of an earlier story about the same event (last 24 h, or `others`), else None."""
    me = _story_rec(st.get("headline_en"), st.get("summary_en"), st.get("people_en"))
    for r in (others if others is not None else RECENT_24):
        if _same_event(me, r):
            return r["title"] or "?"
    return None


def _entry_time(a):
    try:
        t = datetime.fromisoformat(str(a.get("time", "")).replace("Z", "+00:00"))
    except Exception:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def recent_stories(archive, hours=24):
    from datetime import timedelta
    limit = datetime.now(timezone.utc) - timedelta(hours=hours)
    out, seen = [], set()
    for a in archive:
        if not isinstance(a, dict):
            continue
        t = _entry_time(a)
        if not t or t < limit:
            continue
        det = a.get("reel_details")
        recs = ([_story_rec(x.get("headline_en"), x.get("summary_en"), x.get("people_en")) for x in det if isinstance(x, dict)]
                if isinstance(det, list) and det else [_story_rec(h) for h in (a.get("stories_en") or [])])
        for r in recs:
            if r["title"] and r["title"].lower() not in seen:
                seen.add(r["title"].lower())
                out.append(r)
    return out


def _famous_first(st):
    return 0 if famous_in_story(st) else (1 if st.get("people_en") else 2)


def pick_reel_stories(cands):
    """Drop repeats (last 24 h and inside the reel), keep half Middle East / half world, famous face first."""
    fresh, rejected = [], []
    for st in cands:
        hit = None if ALLOW_REPEAT else is_repeat(st)
        if not hit:
            hit = is_repeat(st, [_story_rec(x.get("headline_en"), x.get("summary_en"), x.get("people_en")) for x in fresh])
        if hit:
            rejected.append(st["headline_en"])
            log(f"Repeat skipped: '{st['headline_en']}' = '{hit}'")
        else:
            fresh.append(st)
    if len(fresh) < 2:
        raise ValueError("repeat: only %d new stories; already published: %s" % (len(fresh), " | ".join(rejected)))
    n_me = math.ceil(REEL_N / 2)
    me = [s for s in fresh if str(s.get("area", "")).strip().lower().startswith("me")]
    wo = [s for s in fresh if s not in me]
    chosen = me[:n_me] + wo[:REEL_N - n_me]
    for s in fresh:                              # not enough of one side: fill with the other
        if len(chosen) >= REEL_N:
            break
        if s not in chosen:
            chosen.append(s)
    chosen = [s for s in fresh if s in chosen]   # keep the model's order ...
    chosen.sort(key=_famous_first)               # ... but a famous face first (cover + first seconds)
    return chosen


def validate_reel(d):
    rl = d.get("reel") if isinstance(d.get("reel"), dict) else {}
    cands = [x for x in (_clean_story(st, 25) for st in (rl.get("stories") or [])) if x]
    if len(cands) < 2:
        raise ValueError(f"reel: only {len(cands)} usable stories (need at least 2)")
    stories = pick_reel_stories(cands)
    ar = VIDEO_LANGUAGE == "ar"
    hook = stories[0].get("hook") or ""
    if not hook and stories[0] is cands[0]:
        hook = drop_follow_lines(clean_script(str(rl.get("hook") or "")))
    d["reel"] = {
        "stories": stories,
        "hook": hook or ("إليكم أهم الأخبار الآن." if ar else "Here is the news you need now."),
        "cta": (f"تابعوا {CHANNEL_NAME_AR} لمزيد من الأخبار." if ar else "Follow Antartica News for more news."),
    }
    return d


def validate_reel_only(d):
    if not isinstance(d, dict):
        raise ValueError("response is not a JSON object")
    validate_reel(d)
    d["stories"] = []
    srcs = []
    for st in d["reel"]["stories"]:
        for x in st["sources"]:
            if str(x) not in srcs:
                srcs.append(str(x))
    d["sources"] = srcs
    return d


def validate_news(d):
    if not isinstance(d, dict):
        raise ValueError("response is not a JSON object")
    for k in REQUIRED_KEYS:
        if k not in d or not d[k]:
            raise ValueError(f"missing key: {k}")
    stories = d.get("stories")
    if not isinstance(stories, list):
        raise ValueError("missing stories")
    good = [x for x in (_clean_story(st, 40) for st in stories) if x]
    if len(good) < 3:
        raise ValueError(f"only {len(good)} usable stories (need at least 3)")
    d["stories"] = good[:7]
    d["script_" + VIDEO_LANGUAGE] = "\n\n".join(st["text"] for st in d["stories"])
    d.setdefault("script_en", "")
    d.setdefault("script_ar", "")
    if len(d["script_" + VIDEO_LANGUAGE].split()) < 250:
        raise ValueError("script too short")
    validate_reel(d)
    srcs, seen = [], set()
    for st in d["stories"]:
        for x in st["sources"]:
            if str(x).lower() not in seen:
                seen.add(str(x).lower())
                srcs.append(str(x))
    d["sources"] = srcs
    L = VIDEO_LANGUAGE
    tt = clean_script(str(d.get("thumbnail_title_" + L) or ""))
    d["thumbnail_title"] = tt if 2 <= len(tt.split()) <= 10 else d["stories"][0]["headline_" + L]
    return d


ANTHROPIC_API_KEY = env("ANTHROPIC_API_KEY")
ANTHROPIC_MODEL = env("ANTHROPIC_MODEL", "claude-haiku-5-5")


def claude_generate(prompt):
    """Claude backup. Retries once, then tries a second model; logs WHY a reply was empty."""
    import anthropic

    client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY, timeout=180)
    models = [ANTHROPIC_MODEL] + [m for m in ("claude-sonnet-5-5",) if m != ANTHROPIC_MODEL]
    last = ""
    for model in models:
        for attempt in (1, 2):
            try:
                resp = client.messages.create(
                    model=model,
                    max_tokens=9000,
                    messages=[{"role": "user", "content": prompt}],
                )
            except Exception as e:
                last = f"{model}: {str(e)[:300]}"
                log(f"Claude error (attempt {attempt}): {last}")
                time.sleep(10)
                continue
            text = "".join(getattr(b, "text", "") for b in resp.content).strip()
            if text:
                return model, text
            kinds = [getattr(b, "type", "?") for b in resp.content]
            last = f"{model}: empty reply (stop_reason={getattr(resp, 'stop_reason', '?')}, blocks={kinds})"
            log(f"Claude (attempt {attempt}): {last}")
            time.sleep(10)
    raise RuntimeError(f"Claude backup failed: {last}")


def llm_generate(prompt, use_search=False):
    """Gemini first (free). If all Gemini models are busy/failing and ANTHROPIC_API_KEY is set,
    Claude writes the bulletin instead (backup, costs a few cents)."""
    try:
        return gemini_generate(prompt, use_search=use_search)
    except Exception as e:
        if not ANTHROPIC_API_KEY or "is invalid" in str(e):
            raise
        log(f"Gemini failed, using Claude as backup: {str(e)[:200]}")
    log(f"Claude: model={ANTHROPIC_MODEL}")
    return claude_generate(prompt)


def get_news(recent_titles):
    """Headlines of BOTH regions (the Reel always mixes Middle East and world news)."""
    me_items = fetch_headlines("me")
    world_items = fetch_headlines("world")
    seen, headlines = set(), []
    first, second = (me_items, world_items) if MODE == "me" else (world_items, me_items)
    for h in first[:45] + second[:35]:
        k = h["title"].lower()
        if k not in seen:
            seen.add(k)
            headlines.append(h)
    use_search = len(headlines) < 6
    if use_search:
        log("Too few RSS items - falling back to Gemini Google Search")
    hl = None if use_search else headlines
    prompt = build_reel_prompt(recent_titles, hl) if RUN_KIND == "reel" else build_prompt(recent_titles, hl)
    check = validate_reel_only if RUN_KIND == "reel" else validate_news
    global ALLOW_REPEAT
    import copy
    last, extra = None, ""
    for attempt in range(1, 4):
        model, text = llm_generate(prompt + extra, use_search=use_search)
        try:
            raw = parse_json(text)
            data = check(copy.deepcopy(raw))
            data["_model"] = model
            return data
        except Exception as e:
            last = e
            log(f"Bad model output (attempt {attempt}): {str(e)[:400]}")
            if str(e).startswith("repeat"):
                if attempt == 3:       # last resort: better a repeated story than no video at all
                    log("No new stories after 3 tries - repeats allowed for this run")
                    ALLOW_REPEAT = True
                    try:
                        data = check(raw)
                        data["_model"] = model
                        return data
                    except Exception as e2:
                        last = e2
                    finally:
                        ALLOW_REPEAT = False
                extra = ("\n\nIMPORTANT: your previous answer contained stories that were ALREADY PUBLISHED in the last "
                         "24 hours (" + str(e).split("already published:", 1)[-1].strip()[:600] +
                         "). Choose OTHER events from the headlines.")
            time.sleep(5)
    raise RuntimeError(f"The model did not return usable JSON: {last}")


# --------------------------------------------------------------------------
# 2) Audio
# --------------------------------------------------------------------------
async def _edge_save(text, voice, out):
    import edge_tts

    await asyncio.wait_for(edge_tts.Communicate(text, voice).save(str(out)), timeout=240)


def make_audio(text, lang, out):
    for attempt in range(1, 4):
        try:
            log(f"TTS (edge-tts) attempt {attempt}")
            asyncio.run(_edge_save(text, VOICES[lang], out))
            if out.exists() and out.stat().st_size > 5000:
                return
        except Exception as e:
            log(f"edge-tts error: {str(e)[:200]}")
        time.sleep(4)
    log("Falling back to gTTS")
    from gtts import gTTS

    gTTS(text=text, lang=lang, timeout=60).save(str(out))
    if not out.exists() or out.stat().st_size < 5000:
        raise RuntimeError("Audio generation failed")


def ffmpeg_exe():
    p = shutil.which("ffmpeg")
    if p:
        return p
    import imageio_ffmpeg

    return imageio_ffmpeg.get_ffmpeg_exe()


def run_cmd(cmd):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    if r.returncode != 0:
        raise RuntimeError("Command failed: " + " ".join(cmd[:3]) + "\n" + r.stderr[-1500:])
    return r


def audio_duration(path):
    r = subprocess.run([ffmpeg_exe(), "-i", str(path)], capture_output=True, text=True, timeout=60)
    m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", r.stderr)
    if not m:
        raise RuntimeError("Could not read audio duration")
    h, mi, s = m.groups()
    return int(h) * 3600 + int(mi) * 60 + float(s)


def to_wav(src, dst):
    run_cmd([ffmpeg_exe(), "-y", "-i", str(src), "-ar", "44100", "-ac", "2",
             "-c:a", "pcm_s16le", str(dst)])


def wav_duration(path):
    import wave

    with wave.open(str(path), "rb") as w:
        return w.getnframes() / float(w.getframerate())


def concat_wavs(parts, out, gap=0.4):
    import wave

    with wave.open(str(out), "wb") as o:
        for i, p in enumerate(parts):
            with wave.open(str(p), "rb") as w:
                if i == 0:
                    o.setparams(w.getparams())
                o.writeframes(w.readframes(w.getnframes()))
                if i < len(parts) - 1:
                    silence = int(gap * w.getframerate()) * w.getnchannels() * w.getsampwidth()
                    o.writeframes(b"\x00" * silence)


def make_voice_track(script, lang, sources=None, gap=0.4):
    """Intro + story + outro. Durations are measured on decoded WAV, so they are exact."""
    intro_txt, outro_txt = intro_outro(lang, sources)
    wavs, lens = [], []
    for name, text in (("intro", intro_txt), ("body", script), ("outro", outro_txt)):
        mp3, wav = WORK / f"{name}.mp3", WORK / f"{name}.wav"
        make_audio(text, lang, mp3)
        to_wav(mp3, wav)
        wavs.append(wav)
        lens.append(wav_duration(wav))
    full = WORK / "voice_full.wav"
    concat_wavs(wavs, full, gap)
    return full, lens[0] + gap, lens[1] + gap, lens[2]


# --------------------------------------------------------------------------
# 3) Images
# --------------------------------------------------------------------------
W, H = 1280, 720


def prepare_image(src, dst, mode="fill"):
    """fill = crop to 16:9 (photos). contain = whole image on blurred background (portraits, maps, flags)."""
    from PIL import Image, ImageEnhance, ImageFilter, ImageOps

    with Image.open(src) as im:
        im = ImageOps.exif_transpose(im)
        rgba = im.convert("RGBA")
        base = Image.new("RGBA", rgba.size, (255, 255, 255, 255))
        base.alpha_composite(rgba)  # transparent areas (flags, svg) become white
        im = base.convert("RGB")
        if mode == "contain":
            bg = ImageOps.fit(im, (W, H), method=Image.LANCZOS)
            bg = bg.filter(ImageFilter.GaussianBlur(28))
            bg = ImageEnhance.Brightness(bg).enhance(0.45)
            fg = ImageOps.contain(im, (W, H), method=Image.LANCZOS)
            bg.paste(fg, ((W - fg.width) // 2, (H - fg.height) // 2))
            out = bg
        else:
            out = ImageOps.fit(im, (W, H), method=Image.LANCZOS, centering=(0.5, 0.5))
        add_watermark(out).save(dst, "JPEG", quality=88)


FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "C:/Windows/Fonts/arialbd.ttf",
]


def get_font(size):
    from PIL import ImageFont

    for p in FONT_CANDIDATES:
        if os.path.exists(p):
            try:
                return ImageFont.truetype(p, size)
            except Exception:
                pass
    try:
        return ImageFont.load_default(size=size)
    except TypeError:
        return ImageFont.load_default()


def add_watermark(im):
    from PIL import Image, ImageDraw

    base = im.convert("RGBA")
    layer = Image.new("RGBA", base.size, (0, 0, 0, 0))
    d = ImageDraw.Draw(layer)
    font = get_font(30)
    box = d.textbbox((0, 0), WATERMARK_TEXT, font=font)
    tw, th = box[2] - box[0], box[3] - box[1]
    pad = 12
    x1 = base.width - tw - 2 * pad - 24
    y1 = base.height - th - 2 * pad - 20
    d.rounded_rectangle([x1, y1, x1 + tw + 2 * pad, y1 + th + 2 * pad], radius=10, fill=(0, 0, 0, 110))
    d.text((x1 + pad - box[0], y1 + pad - box[1]), WATERMARK_TEXT, font=font, fill=(255, 255, 255, 210))
    return Image.alpha_composite(base, layer).convert("RGB")


def _gradient_bg():
    from PIL import Image, ImageDraw

    c1 = (random.randint(10, 40), random.randint(20, 60), random.randint(60, 120))
    c2 = (random.randint(0, 20), random.randint(0, 20), random.randint(20, 50))
    im = Image.new("RGB", (W, H))
    d = ImageDraw.Draw(im)
    for y in range(H):
        t = y / (H - 1)
        d.line([(0, y), (W, y)], fill=tuple(int(c1[i] * (1 - t) + c2[i] * t) for i in range(3)))
    return im


def gradient_image(dst):
    add_watermark(_gradient_bg()).save(dst, "JPEG", quality=88)


def title_card(dst, sources=None):
    """Intro/outro card with the channel name (Latin text, so it renders everywhere).
    When sources are given (end card), they are written under the title."""
    from PIL import ImageDraw

    im = _gradient_bg()
    d = ImageDraw.Draw(im)
    big, small, mid = get_font(92), get_font(36), get_font(40)
    shift = -50 if sources else 0
    name = WATERMARK_TEXT
    b1 = d.textbbox((0, 0), name, font=big)
    d.text(((W - (b1[2] - b1[0])) / 2 - b1[0], H / 2 - 90 + shift), name, font=big, fill=(255, 255, 255))
    d.rectangle([W / 2 - 160, H / 2 + 40 + shift, W / 2 + 160, H / 2 + 44 + shift], fill=(220, 60, 60))
    sub = "MIDDLE EAST NEWS BULLETIN" if MODE == "me" else "WORLD POWERS NEWS BULLETIN"
    b2 = d.textbbox((0, 0), sub, font=small)
    d.text(((W - (b2[2] - b2[0])) / 2 - b2[0], H / 2 + 70 + shift), sub, font=small, fill=(200, 210, 230))
    names = clean_sources(sources)
    if names:
        line = "Sources: " + "  |  ".join(names)
        while d.textlength(line, font=mid) > W - 120 and len(names) > 1:
            names = names[:-1]
            line = "Sources: " + "  |  ".join(names)
        b3 = d.textbbox((0, 0), line, font=mid)
        d.text(((W - (b3[2] - b3[0])) / 2 - b3[0], H / 2 + 150), line, font=mid, fill=(255, 255, 255))
    im.save(dst, "JPEG", quality=90)


# ---- Wikipedia / Wikimedia Commons: people, countries, maps, places ----------
WIKI_UA = {"User-Agent": "AntarticaNewsBot/1.1 (https://github.com/aliizahra369/ANTARTICA-NEWS-REEL; automated news video project)"}


def _wiki_get(url, **kw):
    """GET with a short wait and retry when Wikimedia says 'too many requests' (429) or is busy (5xx)."""
    r = None
    to = kw.pop("timeout", 20)
    for i in range(3):
        try:
            r = requests.get(url, headers=WIKI_UA, timeout=to, **kw)
        except requests.RequestException:
            if i == 2:
                raise
            time.sleep(2 + 2 * i)
            continue
        if r.status_code in (429, 500, 502, 503, 504):
            time.sleep(2 + 2 * i)
            continue
        return r
    return r


def wiki_resolve_title(title):
    """Closest English Wikipedia article title (e.g. a different spelling of a name), or None."""
    r = _wiki_get("https://en.wikipedia.org/w/api.php",
                  params={"action": "opensearch", "search": title, "limit": 1, "namespace": 0, "format": "json"})
    try:
        hits = r.json()[1] if r is not None and r.status_code == 200 else []
    except Exception:
        hits = []
    return hits[0] if hits else None
GOOD_EXT = (".jpg", ".jpeg", ".png", ".svg", ".webp")


def _commons_filename(url):
    """Extract the Commons file name from an upload.wikimedia.org URL."""
    try:
        path = url.split("/wikipedia/commons/", 1)[1]
    except IndexError:
        return None
    segs = path.split("/")
    name = segs[3] if segs and segs[0] == "thumb" and len(segs) > 3 else (segs[2] if len(segs) > 2 else None)
    return unquote(name) if name else None


def wiki_lead_image(title, _resolved=False):
    """Return (filename, width) of the Wikipedia article's lead image if it is on Commons."""
    from urllib.parse import quote

    url = "https://en.wikipedia.org/api/rest_v1/page/summary/" + quote(title.strip().replace(" ", "_"), safe="")
    r = _wiki_get(url)
    if r is None:
        return None
    if r.status_code == 404 and not _resolved:     # unknown title: try the closest article (other spelling)
        alt = wiki_resolve_title(title)
        if alt and alt.lower() != title.strip().lower():
            log(f"Wikipedia: '{title}' not found, using '{alt}'")
            return wiki_lead_image(alt, _resolved=True)
        return None
    if r.status_code != 200:
        return None
    j = r.json()
    if j.get("type") == "disambiguation":
        return None
    img = j.get("originalimage") or j.get("thumbnail") or {}
    src = img.get("source", "")
    if "/wikipedia/commons/" not in src:
        return None  # local en.wikipedia files are often non-free: skip
    fname = _commons_filename(src)
    if not fname or not fname.lower().endswith(GOOD_EXT):
        return None
    width = int(img.get("width") or 0)
    if width and width < 400:
        return None
    return fname, width, str(j.get("description") or "")


def commons_credit(fname):
    """Return (license, author, width, height) or None if the license is not safe to reuse."""
    r = _wiki_get(
        "https://commons.wikimedia.org/w/api.php",
        params={"action": "query", "titles": "File:" + fname, "prop": "imageinfo",
                "iiprop": "extmetadata|size", "format": "json", "formatversion": 2},
    )
    info = r.json()["query"]["pages"][0]["imageinfo"][0]
    md = info["extmetadata"]
    lic = (md.get("LicenseShortName", {}).get("value") or "").strip()
    low = lic.lower()
    if not lic or "fair" in low or "non-free" in low or "-nc" in low or "-nd" in low:
        return None
    artist = re.sub(r"<[^>]+>", "", md.get("Artist", {}).get("value") or "")
    artist = re.sub(r"\s+", " ", unescape(artist)).strip()[:60] or "unknown author"
    return lic, artist, int(info.get("width") or 0), int(info.get("height") or 0)


BAD_NAME_PARTS = ("flag_of", "coat_of_arms", "locator", "location", "map", "logo", "icon", "symbol",
                  "signature", "seal_of", "emblem", "stub", "commons", "wikimedia", "ambox",
                  "padlock", "oojs", "portal", "diagram", "chart", "graph", "banner")


def wiki_extra_names(title, limit=8):
    """More photos from the same article (people, buildings, events), Commons only."""
    from urllib.parse import quote

    url = "https://en.wikipedia.org/api/rest_v1/page/media-list/" + quote(title.strip().replace(" ", "_"), safe="")
    r = _wiki_get(url)
    if r is None or r.status_code != 200:
        return []
    out = []
    for it in r.json().get("items", []):
        if it.get("type") != "image":
            continue
        name = it.get("title") or ""
        if name.lower().startswith("file:"):
            name = name[5:]
        low = name.lower()
        if not low.endswith((".jpg", ".jpeg")) or any(p in low for p in BAD_NAME_PARTS):
            continue
        srcset = it.get("srcset") or []
        src = (srcset[0].get("src", "") if srcset else "")
        if "/wikipedia/commons/" not in src:
            continue
        out.append(name.replace("_", " "))
        if len(out) >= limit:
            break
    return out


def download_commons(fname, width, dst_raw):
    from urllib.parse import quote

    w = min(1280, width) if width else 1280
    url = f"https://commons.wikimedia.org/wiki/Special:FilePath/{quote(fname)}?width={w}"
    r = _wiki_get(url, timeout=40)
    if r is None or r.status_code != 200 or len(r.content) < 3000:
        return False
    dst_raw.write_bytes(r.content)
    return True


# ---- Rule against wrong people in the pictures -----------------------------
# A photo of one of these people is used ONLY if the story itself names that person
# (example: no Bashar al-Assad pictures in a Saudi story).
FAMOUS_PEOPLE = {
    "assad": ("assad", "الأسد"), "sharaa": ("sharaa", "jolani", "julani", "الشرع", "الجولاني"),
    "putin": ("putin", "بوتين"), "trump": ("trump", "ترامب"), "biden": ("biden", "بايدن"),
    "erdogan": ("erdogan", "erdoğan", "أردوغان"), "netanyahu": ("netanyahu", "نتنياهو"),
    "khamenei": ("khamenei", "خامنئي"), "pezeshkian": ("pezeshkian", "بزشكيان"),
    "salman": ("bin salman", "mohammed bin salman", "king salman", "سلمان"),
    "xi": ("xi jinping", "شي جين"), "zelensky": ("zelensky", "zelenskyy", "زيلينسكي"),
    "macron": ("macron", "ماكرون"), "merz": ("merz", "ميرتس"), "scholz": ("scholz", "شولتس"),
    "starmer": ("starmer", "ستارمر"), "modi": ("modi", "مودي"), "kim": ("kim jong", "كيم جونغ"),
    "sisi": ("sisi", "السيسي"), "abdullah": ("abdullah ii", "king abdullah", "عبد الله الثاني"),
    "tamim": ("tamim", "تميم"), "nasrallah": ("nasrallah", "نصر الله"), "saddam": ("saddam", "صدام"),
    "gaddafi": ("gaddafi", "القذافي"), "sinwar": ("sinwar", "السنوار"), "houthi": ("abdul-malik", "عبد الملك الحوثي"),
}
PERSON_DESC = ("politician", "president", "minister", "leader", "king of", "crown prince", "prince", "emir",
               "monarch", "officer", "diplomat", "businessman", "businesswoman", "activist",
               "chancellor", "premier", "spokes", "commander", "judge", "journalist", "born ")
PEOPLE_FILE_WORDS = ("president", "minister", "prime", "king", "prince", "emir", "meeting", "meets", "with",
                     "visit", "portrait", "official", "delegation", "summit", "leader", "speech", "_and_",
                     " and ", "cabinet", "sheikh", "sultan", "general", "talks")


def name_in_text(name, text):
    """True if a part of the person's name (e.g. 'Zelensky' for 'Volodymyr Zelenskyy') is in the text."""
    base = re.sub(r"\(.*?\)", "", name.replace("_", " ")).lower()
    for tok in re.split(r"[\s-]+", base):
        tok = tok.strip(".,'")
        if tok in ("al", "el", "bin", "ibn", "von", "van", "de", "der") or len(tok) < 4:
            continue
        if tok[:5] in text:
            return True
    return False


def people_ok(name, allowed):
    """False if the name/file shows a famous person that the story does not mention."""
    low = name.lower().replace("_", " ")
    for words in FAMOUS_PEOPLE.values():
        if any(w in low for w in words) and not any(w in allowed for w in words):
            return False
    return True


def wiki_images(topics, folder, want=24, per_topic=3, max_seconds=170, allowed="", used=None):
    """allowed = lower-case text of the story (headline, summary, narration): used to check people."""
    paths, credits = [], []
    used = used if used is not None else set()
    here = set()      # files already taken for THIS story
    t0 = time.time()
    for topic in topics:
        if len(paths) >= want or time.time() - t0 > max_seconds:
            break
        if allowed and not people_ok(str(topic), allowed):
            log(f"Images: skipped '{topic}' (person not named in this story)")
            continue
        cands, is_person = [], False
        try:
            lead = wiki_lead_image(str(topic))
            if lead:
                desc = lead[2].lower()
                is_person = any(w in desc for w in PERSON_DESC)
                if is_person and allowed:
                    if not name_in_text(str(topic), allowed):
                        log(f"Images: skipped '{topic}' ({desc[:60]}) - not named in this story")
                        continue
                cands.append((lead[0], lead[1], True))
            for fname in wiki_extra_names(str(topic)):
                low = fname.lower()
                # country / city articles: no photos of people (avoids leaders who are not in the story)
                if not is_person and any(w in low for w in PEOPLE_FILE_WORDS):
                    continue
                if allowed and not people_ok(fname, allowed):
                    continue
                cands.append((fname, 0, False))
        except Exception as e:
            log(f"Wikipedia error for '{topic}': {str(e)[:150]}")
        if not cands:
            log(f"Wikipedia: no usable image for '{topic}'")
            continue
        got = 0
        for fname, width, is_lead in cands:
            if got >= per_topic or len(paths) >= want:
                break
            portrait = is_lead and is_person
            # the portrait of a person of the story may repeat (same face in other runs is fine);
            # other pictures: not twice in this run and not again within a day
            if fname in here or (not portrait and (fname in used or fname in BLOCKED_IMAGES)):
                continue
            try:
                cred = commons_credit(fname)
                if not cred:
                    continue
                lic, artist, w, h = cred
                if not is_lead and w < 800:
                    continue
                raw = folder / f"wraw_{len(paths)}.img"
                if not download_commons(fname, width or w, raw):
                    continue
                dst = folder / f"img_w{len(paths):02d}.jpg"
                landscape = bool(w and h and w / h >= 1.4)
                prepare_image(raw, dst, mode="fill" if (landscape and not is_lead) else "contain")
                RAW_OF[str(dst)] = str(raw)
                paths.append(dst)
                used.add(fname)
                here.add(fname)
                if portrait:
                    PERSON_IMAGES.add(str(dst))
                else:
                    RUN_IMAGES.append(fname)
                got += 1
                credits.append(f"{topic}: {artist} / {lic} (Wikimedia Commons)")
                log(f"Wikipedia image OK: {topic} -> {fname}")
                time.sleep(0.3)
            except Exception as e:
                log(f"Wikipedia error for '{topic}' / {fname}: {str(e)[:120]}")
    return paths, credits


# ---- Pixabay: generic fallback ---------------------------------------------
PIXABAY_PEOPLE_TAGS = ("people", "person", "woman", "women", "man", "men", "business", "girl", "boy", "portrait",
                       "face", "model", "team", "meeting", "handshake", "office", "lady", "child", "crowd")
def pixabay_images(keywords, folder, want=6, seen_urls=None):
    paths, urls = [], []
    seen_urls = seen_urls if seen_urls is not None else set()
    if not PIXABAY_API_KEY:
        return paths
    for kw in keywords[:8]:
        try:
            r = requests.get(
                "https://pixabay.com/api/",
                params={"key": PIXABAY_API_KEY, "q": str(kw)[:90], "image_type": "photo",
                        "orientation": "horizontal", "per_page": 6, "safesearch": "true",
                        "min_width": 1280},
                timeout=30,
            )
            hits = r.json().get("hits", []) if r.status_code == 200 else []
            # never stock photos of (unknown) people: they look like the person of the news but are not
            hits = [h for h in hits if not any(w in str(h.get("tags", "")).lower() for w in PIXABAY_PEOPLE_TAGS)]
            for h in hits[:3]:
                u = h.get("largeImageURL") or h.get("webformatURL")
                if u and u not in urls and u not in seen_urls and u not in BLOCKED_IMAGES:
                    urls.append(u)
        except Exception as e:
            log(f"Pixabay search error for '{kw}': {str(e)[:150]}")
    for i, u in enumerate(urls):
        if len(paths) >= want:
            break
        try:
            r = requests.get(u, timeout=40, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code != 200 or len(r.content) < 5000:
                continue
            raw = folder / f"praw_{i}.img"
            raw.write_bytes(r.content)
            dst = folder / f"img_p{len(paths):02d}.jpg"
            prepare_image(raw, dst, mode="fill")
            RAW_OF[str(dst)] = str(raw)
            paths.append(dst)
            seen_urls.add(u)
            RUN_IMAGES.append(u)
        except Exception as e:
            log(f"Pixabay download error: {str(e)[:150]}")
    return paths


def story_allowed_text(st):
    return " ".join(str(st.get(k) or "") for k in ("headline_en", "headline_ar", "summary_en", "text")).lower()


def fetch_images_per_story(stories, folder, body_len, max_seconds=200, sec_per_img=8.0, used=None, seen_urls=None):
    """Pictures for EACH story separately, in narration order. Returns (groups, credits)."""
    folder.mkdir(parents=True, exist_ok=True)
    words = [max(1, len(st["text"].split())) for st in stories]
    used = used if used is not None else set()
    seen_urls = seen_urls if seen_urls is not None else set()
    groups, credits = [], []
    budget = max(25, max_seconds / max(1, len(stories)))
    for i, st in enumerate(stories):
        sub = folder / f"s{i}"
        sub.mkdir(exist_ok=True)
        dur = body_len * words[i] / sum(words)
        want = max(2, min(6, math.ceil(dur / sec_per_img)))
        allowed = story_allowed_text(st)
        paths, cr = wiki_images(st.get("image_topics") or [st.get("region", "World")], sub, want=want,
                                per_topic=2, max_seconds=budget, allowed=allowed, used=used)
        credits += cr
        if len(paths) < want:
            kws = [k for k in (st.get("image_keywords") or []) if people_ok(k, allowed)]
            kws += [f"{st.get('region', '')} city"]
            paths += pixabay_images(kws, sub, want=want - len(paths), seen_urls=seen_urls)
        if not paths:
            dst = sub / "img_g00.jpg"
            gradient_image(dst)
            paths.append(dst)
        log(f"Story {i + 1} ({st.get('region')}): {len(paths)} images")
        # famous face first: a portrait of a person named in the story leads the group (used for covers)
        paths.sort(key=lambda x: 0 if str(x) in PERSON_IMAGES else 1)
        groups.append(paths)
    return groups, credits


# --------------------------------------------------------------------------
# 4) Video
# --------------------------------------------------------------------------
def build_video(groups, weights, card, audio, intro_len, body_len, outro_len, out, end_card=None):
    """groups = list of image lists, one per story; each story shows ONLY its own pictures
    while it is being read (time share by number of words, same as the chapters)."""
    total_w = float(sum(weights)) or 1.0
    body = []
    for imgs, w in zip(groups, weights):
        dur = body_len * w / total_w
        n = len(imgs)
        count = max(1, round(dur / 8.0))       # about one picture every 8 seconds
        if count > n:                            # few pictures: show them longer, repeat only if needed
            count = max(n, math.ceil(dur / 16.0))
        chosen = [imgs[i % n] for i in range(count)] if count > n else [imgs[int(i * n / count)] for i in range(count)]
        body += [(p, dur / count) for p in chosen]
    seq = [(card, intro_len)] + body + [(end_card or card, outro_len)]
    total = intro_len + body_len + outro_len

    lines = []
    for p, d in seq:
        lines.append(f"file '{p.as_posix()}'")
        lines.append(f"duration {d:.3f}")
    lines.append(f"file '{seq[-1][0].as_posix()}'")  # ffmpeg concat quirk
    list_file = WORK / "slides.txt"
    list_file.write_text("\n".join(lines), encoding="utf-8")

    run_cmd([
        ffmpeg_exe(), "-y",
        "-f", "concat", "-safe", "0", "-i", str(list_file),
        "-i", str(audio),
        "-vf", f"scale={W}:{H},format=yuv420p",
        "-r", "25",
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "24",
        "-c:a", "aac", "-b:a", "128k", "-ar", "44100",
        "-t", f"{total:.3f}",
        "-movflags", "+faststart",
        str(out),
    ])
    if not out.exists() or out.stat().st_size < 50_000:
        raise RuntimeError("Video file was not created correctly")
    log(f"Video ready: {out.stat().st_size / 1_000_000:.1f} MB, {total:.0f}s")


# --------------------------------------------------------------------------
# 5) YouTube
# --------------------------------------------------------------------------
def make_vertical(video, out, clip_seconds=None):
    """9:16 (1080x1920) copy for TikTok / Reels: blurred background + the 16:9 picture in the middle."""
    cmd = [ffmpeg_exe(), "-y", "-i", str(video)]
    if clip_seconds:
        cmd += ["-t", f"{clip_seconds:.1f}"]
    fc = (
        "[0:v]split=2[a][b];"
        "[a]scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,boxblur=30:5[bg];"
        "[b]scale=1080:-2[fg];"
        "[bg][fg]overlay=(W-w)/2:(H-h)/2,format=yuv420p[v]"
    )
    cmd += ["-filter_complex", fc, "-map", "[v]", "-map", "0:a?",
            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
            "-c:a", "aac", "-b:a", "160k", "-movflags", "+faststart", str(out)]
    run_cmd(cmd)
    return out


# --------------------------------------------------------------------------
# Cover / thumbnail design (December 2026 design):
#   frame black -> red -> green -> gold (outside to inside), news photo as background,
#   dark band behind the text, country/region pill + date pill (Damascus time),
#   headline in the middle (line 1 white, line 2 gold), logo in the corner, ANTARTICA NEWS.
#   Used for: YouTube custom thumbnail (1280x720) and the first seconds of the TikTok/Reels clip (1080x1920).
#   COVER_DESIGN=0 switches it off.
# --------------------------------------------------------------------------
COVER_ON = env("COVER_DESIGN", "1") == "1"
COVER_SECONDS = float(env("COVER_SECONDS", "2.2") or 2.2)
LOGO_FILE = ROOT / env("LOGO_FILE", "logo.png")      # optional: real logo in the repo (square image)
TH_RED = (229, 9, 20)
TH_GREEN = (0, 150, 64)
TH_GOLD_TXT = (255, 210, 80)
TH_DARK = (6, 8, 16)
GOLD_STOPS = [(0.0, (255, 236, 160)), (0.35, (232, 182, 40)), (0.55, (255, 220, 110)), (1.0, (176, 120, 10))]
AR_FONT_CANDIDATES = [
    "/usr/share/fonts/truetype/noto/NotoSansArabic-Black.ttf",
    "/usr/share/fonts/truetype/noto/NotoSansArabic-Bold.ttf",
    "/usr/share/fonts/truetype/noto/NotoNaskhArabic-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
]
AR_DAYS = ["الإثنين", "الثلاثاء", "الأربعاء", "الخميس", "الجمعة", "السبت", "الأحد"]   # Monday = 0
AR_MONTHS = ["يناير", "فبراير", "مارس", "أبريل", "مايو", "يونيو", "يوليو", "أغسطس",
             "سبتمبر", "أكتوبر", "نوفمبر", "ديسمبر"]


def cover_supported():
    """Arabic text needs Pillow with raqm (libraqm0 + libfribidi0 are installed by the workflow)."""
    if not COVER_ON:
        return False
    if VIDEO_LANGUAGE != "ar":
        return True
    try:
        from PIL import features
        return bool(features.check("raqm"))
    except Exception:
        return False


def _cover_font(size):
    from PIL import ImageFont
    for p in AR_FONT_CANDIDATES:
        if os.path.exists(p):
            try:
                return ImageFont.truetype(p, size)
            except Exception:
                pass
    return get_font(size)


def _txt_kw():
    return {"direction": "rtl", "language": "ar"} if VIDEO_LANGUAGE == "ar" else {}


def damascus_now():
    from datetime import timedelta
    now = datetime.now(timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        return now.astimezone(ZoneInfo("Asia/Damascus"))
    except Exception:
        return now.astimezone(timezone(timedelta(hours=3)))


def cover_date():
    d = damascus_now()
    if VIDEO_LANGUAGE == "ar":
        return f"{AR_DAYS[d.weekday()]} {d.day} {AR_MONTHS[d.month - 1]} {d.year}"
    return d.strftime("%A %d %B %Y")


def region_label(region):
    if VIDEO_LANGUAGE != "ar":
        return str(region or "World")
    label = REGION_LABEL_AR.get(str(region or "world").strip().lower())
    return label or bulletin_label()      # unknown country name in Latin letters -> general label


def bulletin_label():
    if VIDEO_LANGUAGE == "ar":
        return "الشرق الأوسط" if MODE == "me" else "أخبار العالم"
    return "Middle East" if MODE == "me" else "World Powers"


def _vstrip(h, stops):
    """1 x h vertical colour gradient (no numpy needed)."""
    from PIL import Image
    im = Image.new("RGB", (1, h))
    px = im.load()
    for y in range(h):
        t = y / max(1, h - 1)
        for (p0, c0), (p1, c1) in zip(stops, stops[1:]):
            if p0 <= t <= p1:
                k = (t - p0) / max(1e-6, p1 - p0)
                px[0, y] = tuple(int(c0[i] + (c1[i] - c0[i]) * k) for i in range(3))
                break
    return im


def _gold(w, h):
    return _vstrip(h, GOLD_STOPS).resize((w, h))


def _mask_from(values, horizontal, size):
    """Build an L mask from a list of 0..255 values along one axis."""
    from PIL import Image
    n = len(values)
    m = Image.new("L", (n, 1) if horizontal else (1, n))
    m.putdata([int(max(0, min(255, v))) for v in values])
    return m.resize(size)


def _cover_frames(inner_img, size, s):
    """black -> red -> green -> gold, then the picture inside."""
    from PIL import Image, ImageDraw
    w, h = size
    k, r, g, gd = int(12 * s), int(8 * s), int(8 * s), int(9 * s)
    out = Image.new("RGB", (w, h), (0, 0, 0))
    d = ImageDraw.Draw(out)
    d.rectangle([k, k, w - k - 1, h - k - 1], fill=TH_RED)
    o1 = k + r
    d.rectangle([o1, o1, w - o1 - 1, h - o1 - 1], fill=TH_GREEN)
    o2 = o1 + g
    out.paste(_gold(w - 2 * o2, h - 2 * o2), (o2, o2))
    o = o2 + gd
    out.paste(inner_img.resize((w - 2 * o, h - 2 * o)), (o, o))
    return out


def _shadow_text(base, xy, text, font, fill):
    from PIL import Image, ImageDraw, ImageFilter
    w, h = base.size
    mask = Image.new("L", (w, h), 0)
    ImageDraw.Draw(mask).text(xy, text, font=font, fill=255, anchor="mm", **_txt_kw())
    blur = mask.filter(ImageFilter.GaussianBlur(max(6, font.size // 11)))
    base.paste(Image.new("RGB", (w, h), (0, 0, 0)), (0, 6), blur)
    base.paste(Image.new("RGB", (w, h), (0, 0, 0)), (0, 3), mask)
    base.paste(fill if not isinstance(fill, tuple) else Image.new("RGB", (w, h), fill), (0, 0), mask)


def _split_two(text):
    words = str(text).split()
    if len(words) < 3:
        return [" ".join(words)]
    best, cut = None, 1
    for i in range(1, len(words)):
        a, b = " ".join(words[:i]), " ".join(words[i:])
        score = abs(len(a) - len(b))
        if best is None or score < best:
            best, cut = score, i
    return [" ".join(words[:cut]), " ".join(words[cut:])]


def _wrap(text, font, max_w, d):
    """Greedy word wrap: as many words per line as fit into max_w."""
    lines, cur = [], ""
    for w in str(text).split():
        test = (cur + " " + w).strip()
        if not cur or d.textlength(test, font=font, **_txt_kw()) <= max_w:
            cur = test
        else:
            lines.append(cur)
            cur = w
    if cur:
        lines.append(cur)
    return lines


def _fit_lines(text, max_w, start, minimum, max_lines=3):
    """Biggest font size where the headline fits into max_lines lines of max_w pixels.
    Never cut: if even the minimum size needs more lines, all lines are kept."""
    from PIL import Image, ImageDraw
    d = ImageDraw.Draw(Image.new("RGB", (10, 10)))
    size = start
    while size >= minimum:
        f = _cover_font(size)
        lines = _wrap(text, f, max_w, d)
        if len(lines) <= max_lines and all(d.textlength(x, font=f, **_txt_kw()) <= max_w for x in lines):
            # balance: avoid a last line with one lonely word
            if len(lines) == 2 and len(lines[1].split()) == 1 and len(lines[0].split()) > 2:
                alt = _split_two(text)
                if all(d.textlength(x, font=f, **_txt_kw()) <= max_w for x in alt):
                    lines = alt
            return lines, f
        size -= 4
    f = _cover_font(minimum)
    return _wrap(text, f, max_w, d), f


def _pill(base, cx, y, text, sz, col, tcol=(255, 255, 255)):
    from PIL import ImageDraw
    d = ImageDraw.Draw(base)
    f = _cover_font(sz)
    tw = d.textlength(text, font=f, **_txt_kw())
    pad = sz * 0.8
    d.rounded_rectangle([cx - tw / 2 - pad, y - sz * .85, cx + tw / 2 + pad, y + sz * .85],
                        radius=sz * .85, fill=col)
    d.text((cx, y), text, font=f, fill=tcol, anchor="mm", **_txt_kw())
    return tw + 2 * pad


def _pill_row(base, cx, y, label, date, sz):
    from PIL import Image, ImageDraw
    d = ImageDraw.Draw(Image.new("RGB", (10, 10)))
    f = _cover_font(sz)
    wa = d.textlength(label, font=f, **_txt_kw()) + 1.6 * sz
    wb = d.textlength(date, font=f, **_txt_kw()) + 1.6 * sz
    gap = sz * 0.6
    total = wa + wb + gap
    if VIDEO_LANGUAGE == "ar":      # right to left: region first (right), date on the left
        _pill(base, cx + total / 2 - wa / 2, y, label, sz, TH_RED)
        _pill(base, cx - total / 2 + wb / 2, y, date, sz, (15, 18, 28), TH_GOLD_TXT)
    else:
        _pill(base, cx - total / 2 + wa / 2, y, label, sz, TH_RED)
        _pill(base, cx + total / 2 - wb / 2, y, date, sz, (15, 18, 28), TH_GOLD_TXT)


def _cover_logo(base, cx, cy, R):
    from PIL import Image, ImageDraw, ImageFilter, ImageOps
    glow = Image.new("L", base.size, 0)
    ImageDraw.Draw(glow).ellipse([cx - R - 10, cy - R - 10, cx + R + 10, cy + R + 10], fill=200)
    base.paste((255, 200, 60), (0, 0), glow.filter(ImageFilter.GaussianBlur(14)))
    d = ImageDraw.Draw(base)
    if LOGO_FILE.exists():
        try:
            with Image.open(LOGO_FILE) as lg:
                lg = ImageOps.fit(lg.convert("RGB"), (2 * R, 2 * R))
            m = Image.new("L", (2 * R, 2 * R), 0)
            ImageDraw.Draw(m).ellipse([0, 0, 2 * R - 1, 2 * R - 1], fill=255)
            base.paste(lg, (cx - R, cy - R), m)
            d.ellipse([cx - R, cy - R, cx + R, cy + R], outline=TH_GOLD_TXT, width=max(3, R // 12))
            return
        except Exception as e:
            log(f"Logo file not usable, drawing the logo instead: {str(e)[:120]}")
    d.ellipse([cx - R, cy - R, cx + R, cy + R], fill=(5, 5, 8), outline=TH_GOLD_TXT, width=max(3, R // 12))
    c, rr, yc = (80, 190, 255), R * 0.42, cy - R * 0.12
    for k in range(6):
        a = math.pi / 3 * k + math.pi / 2
        d.line([cx, yc, cx + rr * math.cos(a), yc + rr * math.sin(a)], fill=c, width=max(3, R // 14))
        px, py = cx + rr * .55 * math.cos(a), yc + rr * .55 * math.sin(a)
        for da in (.65, -.65):
            d.line([px, py, px + rr * .32 * math.cos(a + da), py + rr * .32 * math.sin(a + da)],
                   fill=c, width=max(2, R // 18))
    d.text((cx, cy + R * 0.55), "ANTARTICA", font=get_font(int(R * .2)), fill=TH_GOLD_TXT, anchor="mm")


def _cover_photo(path, box):
    """Picture for the cover WITHOUT cutting the person: if the picture has about the shape of the box it is cropped
    a little (top kept, faces are usually high); if not (e.g. a wide photo in a tall box) the WHOLE picture is shown
    on a blurred copy of itself."""
    from PIL import Image, ImageEnhance, ImageFilter, ImageOps
    bw, bh = box
    with Image.open(path) as im:
        im = ImageOps.exif_transpose(im).convert("RGB")
    ratio = (im.width / im.height) / (bw / bh)
    if 0.77 <= ratio <= 1.3:
        return ImageOps.fit(im, box, method=Image.LANCZOS, centering=(0.5, 0.18))
    bg = ImageOps.fit(im, box, method=Image.LANCZOS).filter(ImageFilter.GaussianBlur(30))
    bg = ImageEnhance.Brightness(bg).enhance(0.5)
    fg = ImageOps.contain(im, box, method=Image.LANCZOS)
    bg.paste(fg, ((bw - fg.width) // 2, (bh - fg.height) // 2))
    return bg


def make_cover(bg_path, headline, label, out, vertical=False):
    """Cover WITHOUT frame (December 2026, version 4): news photo on top (a famous face if there is one),
    dark area below, region + date pills, headline centred (white / gold), never cut off."""
    from PIL import Image, ImageDraw, ImageOps
    size = (1080, 1920) if vertical else (1280, 720)
    w, h = size
    photo_h = 1180 if vertical else 470            # height of the photo area at the top
    try:
        photo = _cover_photo(RAW_OF.get(str(bg_path), bg_path), (w, photo_h))
    except Exception:
        photo = _gradient_bg().resize((w, photo_h))
    img = Image.new("RGB", size, TH_DARK)
    img.paste(photo, (0, 0))
    # soft fade from the photo into the dark area (and a light shade at the very top for the logo)
    fade = int(photo_h * 0.38)
    vals = [0] * h
    for y in range(h):
        if y >= photo_h:
            vals[y] = 255
        elif y >= photo_h - fade:
            vals[y] = int(255 * (y - (photo_h - fade)) / fade)
        elif y < h * 0.06:
            vals[y] = int(110 * (1 - y / (h * 0.06)))
    img = Image.composite(Image.new("RGB", size, TH_DARK), img, _mask_from(vals, False, size))
    gold = _gold(w, h)
    date = cover_date()
    cx = w // 2
    if vertical:
        _cover_logo(img, w - 120, 120, 70)
        pill_y, pill_sz = photo_h + 40, 40
        lines, f = _fit_lines(headline, 940, 104, 56, max_lines=3)
        top = pill_y + 95
        bsz, lw = 44, 300
    else:
        _cover_logo(img, (90 if VIDEO_LANGUAGE == "ar" else w - 90), 84, 52)
        pill_y, pill_sz = photo_h - 18, 24
        lines, f = _fit_lines(headline, 1160, 66, 34, max_lines=2)
        top = pill_y + 52
        bsz, lw = 26, 220
    _pill_row(img, cx, pill_y, label, date, pill_sz)
    step = int(f.size * 1.32)
    y_first = top + f.size * 0.62
    for i, line in enumerate(lines):
        fill = (255, 255, 255) if (i == 0 and len(lines) > 1) else gold
        _shadow_text(img, (cx, int(y_first + i * step)), line, f, fill)
    bottom = y_first + (len(lines) - 1) * step + f.size * 0.7
    d = ImageDraw.Draw(img)
    d.rounded_rectangle([cx - lw / 2, bottom + bsz * 0.5, cx + lw / 2, bottom + bsz * 0.68], radius=4, fill=TH_RED)
    if bottom + bsz * 1.6 < h - 10:
        d.text((cx, bottom + bsz * 1.5), WATERMARK_TEXT, font=get_font(bsz), fill=TH_GOLD_TXT, anchor="mm")
    img.save(out, "JPEG", quality=92)
    return Path(out)


def pick_cover_image(groups):
    """Picture of the FIRST story (its headline is on the cover): a portrait of a person named in it if there
    is one (groups are sorted portrait first), otherwise its first picture."""
    for g in groups:
        if g:
            return g[0]
    return None


# --------------------------------------------------------------------------
# TikTok / Reels copy: ONE story, written Arabic subtitles, cover headline, hook + closing sentence
# --------------------------------------------------------------------------
SUB_FONT = env("SUB_FONT", "DejaVu Sans")


def split_sentences(text):
    parts = re.split(r"(?<=[.!?؟…])\s+|\n+", text.strip())
    out = []
    for x in parts:
        x = x.strip()
        if not x:
            continue
        if out and len(x.split()) < 3:
            out[-1] += " " + x
        else:
            out.append(x)
    return out


def chunk_words(sentence, size=5):
    words = sentence.split()
    n = max(1, math.ceil(len(words) / size))
    per = math.ceil(len(words) / n)
    return [" ".join(words[i:i + per]) for i in range(0, len(words), per)]


def _ass_time(t):
    cs = int(round(t * 100))
    return f"{cs // 360000}:{cs // 6000 % 60:02d}:{cs // 100 % 60:02d}.{cs % 100:02d}"


def _ass_text(t):
    return re.sub(r"[{}\\]", "", str(t)).replace("\n", " ").strip()


def translate_lines(lines):
    """English subtitle line for every Arabic line (same order). None if it fails (the Reel then stays Arabic only)."""
    if not lines:
        return None
    prompt = ("Translate each of these Arabic news narration lines into short, natural English for video subtitles. "
              "Keep the facts exactly, keep names as they are usually written in English, no additions.\n"
              f"Return ONLY a JSON array of exactly {len(lines)} strings, in the same order, no markdown.\n\n"
              + json.dumps(lines, ensure_ascii=False))
    for attempt in (1, 2):
        try:
            _, text = llm_generate(prompt)
            t = re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip())
            m = re.search(r"\[.*\]", t, re.S)
            arr = json.loads(m.group(0) if m else t)
            if isinstance(arr, list) and len(arr) == len(lines) and all(isinstance(x, str) and x.strip() for x in arr):
                return [re.sub(r"\s+", " ", x).strip() for x in arr]
            log(f"English subtitles: wrong answer (attempt {attempt})")
        except Exception as e:
            log(f"English subtitles error (attempt {attempt}): {str(e)[:200]}")
    return None


def write_ass(path, cues, title, title_until, en_cues=None):
    head = (
        "[Script Info]\nScriptType: v4.00+\nPlayResX: 1080\nPlayResY: 1920\nWrapStyle: 0\nScaledBorderAndShadow: yes\n\n"
        "[V4+ Styles]\n"
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, "
        "Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, "
        "MarginR, MarginV, Encoding\n"
        f"Style: Sub,{SUB_FONT},68,&H00FFFFFF,&H00FFFFFF,&H00000000,&H80000000,-1,0,0,0,100,100,0,0,1,5,2,2,70,70,330,1\n"
        f"Style: Title,{SUB_FONT},84,&H00FFFFFF,&H00FFFFFF,&H00241AB0,&H00000000,-1,0,0,0,100,100,0,0,3,26,0,8,70,70,210,1\n"
        # English line: smaller, light yellow, below the Arabic subtitle
        f"Style: SubEn,{SUB_FONT},44,&H0080E6FF,&H0080E6FF,&H00000000,&H80000000,-1,0,0,0,100,100,0,0,1,3,1,2,80,80,120,1\n"
        "\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
    )
    ev = []
    if title:
        ev.append(f"Dialogue: 1,{_ass_time(0)},{_ass_time(title_until)},Title,,0,0,0,,{_ass_text(title)}")
    for a, b, txt in cues:
        ev.append(f"Dialogue: 0,{_ass_time(a)},{_ass_time(b)},Sub,,0,0,0,,{_ass_text(txt)}")
    for a, b, txt in en_cues or []:
        ev.append(f"Dialogue: 0,{_ass_time(a)},{_ass_time(b)},SubEn,,0,0,0,,{_ass_text(txt)}")
    Path(path).write_text(head + "\n".join(ev) + "\n", encoding="utf-8")


def make_reel_clip(news, groups, end_card, out, cover_seconds=COVER_SECONDS):
    """Vertical 1080x1920 Reel of 2-4 short stories (half Middle East, half world):
    hook, the stories (each with ITS OWN pictures), one closing follow sentence.
    Burned-in subtitles, cover (famous face + headline) for the first seconds."""
    reel = news["reel"]
    stories = reel["stories"]
    L = VIDEO_LANGUAGE
    segs = [("hook", reel["hook"], 0)]
    for i, st in enumerate(stories):
        segs += [("body", x, i) for x in split_sentences(st["text"])]
    segs.append(("cta", reel["cta"], None))
    en = None
    if SUBS_EN and L == "ar":
        en = translate_lines([text for kind, text, _ in segs if kind != "cta"])
        if en:
            en.append("Follow Antartica News for more news.")
            log(f"English subtitles: {len(en)} lines")
    gap = 0.15
    wavs, cues, spans, t = [], [], [], 0.0
    en_cues = []
    cta_start = 0.0
    for i, (kind, text, sidx) in enumerate(segs):
        mp3, wav = WORK / f"tk{i}.mp3", WORK / f"tk{i}.wav"
        make_audio(text, L, mp3)
        to_wav(mp3, wav)
        dur = wav_duration(wav)
        wavs.append(wav)
        if kind == "cta":
            cta_start = t
        else:
            if spans and spans[-1][0] == sidx:
                spans[-1][2] = t + dur + gap
            else:
                spans.append([sidx, t, t + dur + gap])
        chunks = chunk_words(text)
        weights = [max(1, len(c)) for c in chunks]
        acc = 0.0
        for c, w in zip(chunks, weights):
            a = t + dur * acc / sum(weights)
            acc += w
            b = t + dur * acc / sum(weights)
            cues.append((a, b, c))
        if en:   # English: the same sentence, in pieces of about 10 words, over the same time
            ech = chunk_words(en[i], size=10)
            ew = [max(1, len(c)) for c in ech]
            acc = 0.0
            for c, w in zip(ech, ew):
                a = t + dur * acc / sum(ew)
                acc += w
                en_cues.append((a, t + dur * acc / sum(ew), c))
        t += dur + gap
    total = t - gap + 0.4
    voice = WORK / "tk_voice.wav"
    concat_wavs(wavs, voice, gap)

    # picture slideshow: every story shows ONLY its own pictures, about one every 4.5 s
    seq = []
    if spans:
        spans[-1][2] = cta_start
    for sidx, a, b in spans:
        imgs = groups[sidx] if sidx < len(groups) and groups[sidx] else [p for g in groups for p in g]
        dur = max(0.5, b - a)
        n = max(1, round(dur / 4.5))
        seq += [(imgs[k % len(imgs)], dur / n) for k in range(n)]
    seq.append((end_card, max(1.0, total - cta_start)))
    lines = []
    for p, d in seq:
        lines += [f"file '{Path(p).as_posix()}'", f"duration {d:.3f}"]
    lines.append(f"file '{Path(seq[-1][0]).as_posix()}'")
    lst = WORK / "tk_slides.txt"
    lst.write_text("\n".join(lines), encoding="utf-8")

    # cover for the first seconds = the picture Instagram / TikTok show in the profile grid
    first = stories[0]
    cover = None
    if cover_supported():
        try:
            cover = make_cover(pick_cover_image(groups), first["headline_" + L], region_label(first.get("region")),
                               WORK / "tk_cover.jpg", vertical=True)
            OUTPUT_DIR.mkdir(exist_ok=True)
            shutil.copy(cover, OUTPUT_DIR / "cover_vertical.jpg")
        except Exception as e:
            cover = None
            log(f"Vertical cover skipped: {str(e)[:300]}")

    ass = WORK / "tk.ass"
    write_ass(ass, cues, None if cover else first["headline_" + L], cover_seconds, en_cues)
    base_fc = (
        "[0:v]fps=30,format=yuv420p,split=2[a][b];"     # constant 30 fps so subtitles and cover switch on time
        "[a]scale=1080:1920:force_original_aspect_ratio=increase,crop=1080:1920,boxblur=30:5,eq=brightness=-0.12[bg];"
        "[b]scale=1080:-2[fg];"
        "[bg][fg]overlay=(W-w)/2:(H-h)/2,"
        f"subtitles={ass.name}:fontsdir=/usr/share/fonts"
    )
    if cover:
        fc = (base_fc + "[s];[2:v]scale=1080:1920,format=yuv420p[c];"
              f"[s][c]overlay=0:0:enable='lt(t,{COVER_SECONDS:.2f})':eof_action=pass,format=yuv420p[v]")
        cover_in = ["-loop", "1", "-t", f"{COVER_SECONDS + 0.5:.2f}", "-i", str(cover)]
    else:
        fc = base_fc + ",format=yuv420p[v]"
        cover_in = []
    OUTPUT_DIR.mkdir(exist_ok=True)
    cmd = [ffmpeg_exe(), "-y", "-f", "concat", "-safe", "0", "-i", str(lst), "-i", str(voice), *cover_in,
           "-filter_complex", fc, "-map", "[v]", "-map", "1:a", "-r", "30",
           "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
           "-c:a", "aac", "-b:a", "160k", "-ar", "48000", "-t", f"{total:.2f}",
           "-movflags", "+faststart", str(out)]
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=900, cwd=str(WORK))
    if r.returncode != 0:
        raise RuntimeError("Reel clip failed: " + r.stderr[-1200:])
    log(f"Reel: {len(stories)} stories ({', '.join(st.get('region', '?') for st in stories)}), {total:.0f}s")
    return out, total


def safe_title(t):
    t = re.sub(r"[<>]", "", str(t)).strip()
    return t[:95] or "Political News Update"


def build_tags(d):
    tags, total = [], 0
    for t in d.get("tags", []) if isinstance(d.get("tags"), list) else []:
        t = re.sub(r"[<>,]", "", str(t)).strip()
        if not t or len(t) > 40:
            continue
        if total + len(t) + 3 > 450:
            break
        tags.append(t)
        total += len(t) + 3
    return tags[:15]


REGION_LABEL_AR = {"europe": "أوروبا", "americas": "الأمريكتان", "asia": "آسيا",
                   "middle east": "الشرق الأوسط", "africa": "أفريقيا", "world": "العالم",
                   "syria": "سوريا", "saudi arabia": "السعودية", "iraq": "العراق", "jordan": "الأردن",
                   "turkey": "تركيا", "turkiye": "تركيا", "egypt": "مصر", "yemen": "اليمن", "iran": "إيران",
                   "israel": "إسرائيل", "palestine": "فلسطين", "gaza": "غزة", "qatar": "قطر",
                   "united arab emirates": "الإمارات", "uae": "الإمارات", "kuwait": "الكويت", "oman": "عُمان",
                   "bahrain": "البحرين", "gulf": "الخليج", "united states": "الولايات المتحدة", "usa": "الولايات المتحدة",
                   "us": "الولايات المتحدة", "china": "الصين", "russia": "روسيا", "india": "الهند",
                   "japan": "اليابان", "germany": "ألمانيا", "france": "فرنسا", "united kingdom": "بريطانيا",
                   "uk": "بريطانيا", "european union": "الاتحاد الأوروبي", "eu": "الاتحاد الأوروبي",
                   "ukraine": "أوكرانيا", "spain": "إسبانيا", "italy": "إيطاليا", "poland": "بولندا",
                   "estonia": "إستونيا", "netherlands": "هولندا", "belgium": "بلجيكا", "sweden": "السويد",
                   "norway": "النرويج", "finland": "فنلندا", "greece": "اليونان", "hungary": "المجر",
                   "canada": "كندا", "mexico": "المكسيك", "brazil": "البرازيل", "argentina": "الأرجنتين",
                   "venezuela": "فنزويلا", "taiwan": "تايوان", "south korea": "كوريا الجنوبية",
                   "north korea": "كوريا الشمالية", "pakistan": "باكستان", "afghanistan": "أفغانستان",
                   "nato": "الناتو", "lebanon": "لبنان", "sudan": "السودان", "libya": "ليبيا",
                   "algeria": "الجزائر", "morocco": "المغرب", "tunisia": "تونس", "west bank": "الضفة الغربية"}
REGION_EMOJI = {"europe": "🇪🇺", "americas": "🌎", "asia": "🌏",
                "middle east": "🌍", "africa": "🌍", "world": "🌐"}


def _mmss(sec):
    sec = int(sec)
    return f"{sec // 60}:{sec % 60:02d}"


def compute_chapters(stories, intro_len, body_len):
    """Approximate chapter start times: words of each story share the narration time."""
    words = [max(1, len(st["text"].split())) for st in stories]
    total = float(sum(words))
    out, acc = [(0, None)], 0.0
    for st, w in zip(stories, words):
        out.append((intro_len + body_len * acc / total, st))
        acc += w
    return out


def build_description(d):
    L = VIDEO_LANGUAGE
    ar = L == "ar"
    headline = d["headline_" + L]
    stories = d.get("stories") or []
    now = datetime.now(timezone.utc)
    from zoneinfo import ZoneInfo
    try:
        damascus = now.astimezone(ZoneInfo("Asia/Damascus"))
    except Exception:
        from datetime import timedelta
        damascus = now.astimezone(timezone(timedelta(hours=3)))
    parts = [f"📰 {headline}", ""]
    if stories:
        parts.append("في هذه النشرة:" if ar else "In this bulletin:")
        for st in stories:
            reg = str(st.get("region", "World")).strip().lower()
            label = REGION_LABEL_AR.get(reg, st.get("region")) if ar else st.get("region", "World")
            parts.append(f"{REGION_EMOJI.get(reg, '🌐')} {label}: {st['headline_' + L]}")
        parts.append("")
    chapters = d.get("_chapters") or []
    if len(chapters) >= 4:
        parts.append("⏱ فصول الفيديو:" if ar else "⏱ Chapters:")
        for t, st in chapters:
            name = ("المقدمة" if ar else "Intro") if st is None else st["headline_" + L]
            parts.append(f"{_mmss(t)} {name}")
        parts.append("")
    parts += [
        f"🗓 Date / التاريخ: {now:%Y-%m-%d}",
        f"🕒 Time / الوقت: {damascus:%H:%M} (بتوقيت دمشق / Damascus time) | {now:%H:%M} UTC",
        "",
    ]
    sources = d.get("sources")
    src = ", ".join(str(x) for x in sources[:8]) if isinstance(sources, list) else ""
    if src:
        parts += [f"📡 Sources / المصادر: {src}", ""]
    parts += [
        "🔔 اشترك في القناة وفعّل جرس التنبيهات لتصلك النشرة القادمة." if ar
        else "🔔 Subscribe and turn on notifications for the next bulletin.",
        "",
        "AI-generated news summary with a synthetic voice. Please verify details with the original sources.",
        "ملخص إخباري مُعدّ بالذكاء الاصطناعي وبصوت اصطناعي. يُرجى التحقق من المصادر الأصلية.",
        "",
        ("#أخبار #الشرق_الأوسط #سوريا #السعودية #AntarticaNews #MiddleEast" if MODE == "me"
         else "#أخبار #أخبار_العالم #القوى_العظمى #AntarticaNews #WorldNews") if ar
        else ("#MiddleEast #News #AntarticaNews" if MODE == "me" else "#WorldNews #Politics #AntarticaNews #Breaking"),
        "",
        "Images: Wikimedia Commons / Pixabay",
    ]
    credits = d.get("_credits") or []
    if credits:
        parts += ["Image credits:"] + [f"- {c}" for c in credits[:12]]
    return "\n".join(parts)[:4900]


def upload_youtube(video, title, description, tags):
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from googleapiclient.discovery import build
    from googleapiclient.errors import HttpError
    from googleapiclient.http import MediaFileUpload

    creds = Credentials(
        token=None,
        refresh_token=YT_REFRESH_TOKEN,
        token_uri="https://oauth2.googleapis.com/token",
        client_id=YT_CLIENT_ID,
        client_secret=YT_CLIENT_SECRET,
        scopes=["https://www.googleapis.com/auth/youtube.upload"],
    )
    try:
        creds.refresh(Request())
    except Exception as e:
        raise RuntimeError(
            "YouTube login failed (refresh token invalid or expired). If your OAuth app is in "
            "'Testing' mode the token expires after 7 days: set the app to 'In production', "
            f"then create a new token. Details: {e}"
        )

    yt = build("youtube", "v3", credentials=creds, cache_discovery=False)
    body = {
        "snippet": {
            "title": title,
            "description": description,
            "tags": tags,
            "categoryId": "25",  # News & Politics
            "defaultLanguage": VIDEO_LANGUAGE,
            "defaultAudioLanguage": VIDEO_LANGUAGE,
        },
        "status": {"privacyStatus": PRIVACY, "selfDeclaredMadeForKids": False},
    }
    media = MediaFileUpload(str(video), mimetype="video/mp4", resumable=True,
                            chunksize=8 * 1024 * 1024)
    request = yt.videos().insert(part="snippet,status", body=body, media_body=media)

    response, retries = None, 0
    while response is None:
        try:
            _, response = request.next_chunk()
        except HttpError as e:
            status = getattr(e.resp, "status", 0)
            content = str(e)
            if "quotaExceeded" in content or "uploadLimitExceeded" in content:
                raise RuntimeError(
                    "YouTube daily quota or upload limit reached. Default quota allows about "
                    "6 uploads per day. Run less often."
                )
            if status in (500, 502, 503, 504) and retries < 5:
                retries += 1
                time.sleep(2 ** retries)
                continue
            raise
        except (ConnectionError, TimeoutError, OSError) as e:
            if retries < 5:
                retries += 1
                log(f"Network error during upload, retry {retries}: {e}")
                time.sleep(2 ** retries)
                continue
            raise
    ch = (response.get("snippet") or {}).get("channelId", "?")
    log(f"Uploaded to channelId={ch} ({(response.get('snippet') or {}).get('channelTitle','')})")
    return response["id"]


def set_youtube_thumbnail(video_id, image):
    """Upload the custom cover as the video thumbnail (needs a verified channel). Never fails the run."""
    from google.auth.transport.requests import Request
    from google.oauth2.credentials import Credentials
    from googleapiclient.discovery import build
    from googleapiclient.http import MediaFileUpload

    creds = Credentials(token=None, refresh_token=YT_REFRESH_TOKEN, token_uri="https://oauth2.googleapis.com/token",
                        client_id=YT_CLIENT_ID, client_secret=YT_CLIENT_SECRET,
                        scopes=["https://www.googleapis.com/auth/youtube.upload"])
    creds.refresh(Request())
    yt = build("youtube", "v3", credentials=creds, cache_discovery=False)
    yt.thumbnails().set(videoId=video_id, media_body=MediaFileUpload(str(image), mimetype="image/jpeg")).execute()


def shorts_allowed(archive):
    """Upload a Short in this run? Only in SHORTS_HOURS (Berlin) and at most SHORTS_MAX per YouTube quota day."""
    if not SHORTS_ON:
        return False, "off (SHORTS=0)"
    if not (YT_CLIENT_ID and YT_CLIENT_SECRET and YT_REFRESH_TOKEN):
        return False, "YouTube secrets missing"
    from zoneinfo import ZoneInfo
    now = datetime.now(timezone.utc)
    hour = now.astimezone(ZoneInfo("Europe/Berlin")).hour
    if hour not in SHORTS_HOURS:
        return False, f"not a Shorts hour ({hour}:xx Berlin; Shorts hours: {sorted(SHORTS_HOURS)})"
    la = ZoneInfo("America/Los_Angeles")          # the YouTube quota day starts at midnight Pacific time
    today = now.astimezone(la).date()
    done = sum(1 for a in archive if isinstance(a, dict) and a.get("short_id")
               and _entry_time(a) and _entry_time(a).astimezone(la).date() == today)
    if done >= SHORTS_MAX:
        return False, f"already {done} Shorts today (max {SHORTS_MAX})"
    return True, f"{done + 1}. Short today"


def upload_reel_short(vertical, news):
    """Upload the Reel (9:16, under 3 minutes) as a YouTube Short."""
    ar = VIDEO_LANGUAGE == "ar"
    reel = news["reel"]
    stories = reel["stories"]
    head = safe_title(stories[0]["headline_" + VIDEO_LANGUAGE])
    title = (head[:88] + " #Shorts") if len(head) > 88 else (head + " #Shorts")
    srcs = []
    for st in stories:
        for x in clean_sources(st.get("sources"), 3):
            if x not in srcs:
                srcs.append(x)
    lines = [reel.get("hook", ""), ""]
    lines += [f"🔴 {st['headline_' + VIDEO_LANGUAGE]}" for st in stories]
    if ar:
        lines += [""] + [f"• {st['headline_en']}" for st in stories]
    lines += [""]
    if srcs:
        lines += [("📡 المصادر / Sources: " if ar else "📡 Sources: ") + ", ".join(srcs[:5]), ""]
    lines += [
        "🔔 اشترك في القناة لتصلك آخر الأخبار" if ar else "🔔 Subscribe for the latest news", "",
        "ملخص إخباري مُعدّ بالذكاء الاصطناعي وبصوت اصطناعي. / AI-generated news summary with a synthetic voice.", "",
        "#Shorts #أخبار #أخبار_العالم #الشرق_الأوسط #AntarticaNews #news" if ar else "#Shorts #WorldNews #AntarticaNews",
    ]
    return upload_youtube(vertical, title, "\n".join(lines)[:4900], build_tags(news)), title


def upload_facebook(video, title, description, youtube_url=None):
    """Publish the finished video to the Facebook Page (Graph API). Never fails the whole run."""
    desc = description
    if youtube_url and PRIVACY == "public":
        desc = f"{description}\n\n▶ YouTube: {youtube_url}"
    url = f"https://graph-video.facebook.com/v25.0/{FB_PAGE_ID}/videos"
    with open(video, "rb") as fh:
        r = requests.post(
            url,
            data={"access_token": FB_PAGE_TOKEN, "title": title[:250], "description": desc[:4900],
                  "published": "true"},
            files={"source": ("bulletin.mp4", fh, "video/mp4")},
            timeout=900,
        )
    if r.status_code != 200:
        raise RuntimeError(f"Facebook upload failed: HTTP {r.status_code} {r.text[:600]}")
    return r.json().get("id")


def make_instagram_video(src, out):
    """Re-encode the vertical clip with Instagram's recommended Reels settings:
    H.264 High, 30 fps, closed GOP, yuv420p, AAC 48 kHz stereo, moov atom at the front."""
    run_cmd([ffmpeg_exe(), "-y", "-i", str(src),
             "-vf", "scale=1080:1920:force_original_aspect_ratio=decrease,"
                    "pad=1080:1920:(ow-iw)/2:(oh-ih)/2,fps=30,format=yuv420p",
             "-c:v", "libx264", "-profile:v", "high", "-level", "4.1", "-preset", "veryfast",
             "-crf", "22", "-maxrate", "8M", "-bufsize", "16M",
             "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
             "-c:a", "aac", "-b:a", "128k", "-ar", "48000", "-ac", "2",
             "-movflags", "+faststart", str(out)])
    return out


def build_instagram_caption(d, title=None):
    """Caption of the Reel (Instagram limit: 2200 characters, 30 hashtags): hook + the headlines of its stories."""
    L = VIDEO_LANGUAGE
    ar = L == "ar"
    reel = d.get("reel") or {}
    stories = reel.get("stories") or []
    parts = []
    if reel.get("hook"):
        parts += [reel["hook"], ""]
    for st in stories:
        parts.append(f"🔴 {st['headline_' + L]}")
    srcs = []
    for st in stories:
        for x in clean_sources(st.get("sources"), 3):
            if x not in srcs:
                srcs.append(x)
    parts.append("")
    if srcs:
        parts.append(("📡 المصادر: " if ar else "📡 Sources: ") + ", ".join(srcs[:5]))
    parts += [
        "▶ تابعونا أيضاً على يوتيوب - الرابط في البايو 🔗" if ar else "▶ Also on YouTube - link in bio 🔗",
        "",
        "ملخص إخباري مُعدّ بالذكاء الاصطناعي وبصوت اصطناعي. الصور: Wikimedia Commons / Pixabay" if ar
        else "AI-generated news summary with a synthetic voice. Images: Wikimedia Commons / Pixabay",
        "",
        "#أخبار #أخبار_عاجلة #الشرق_الأوسط #أخبار_العالم #سياسة #السعودية #سوريا #AntarticaNews #news" if ar
        else "#WorldNews #MiddleEast #Politics #news #AntarticaNews #Breaking",
    ]
    return "\n".join(parts)[:2150]


def _ig_wait_and_publish(base, cid):
    """Wait until Instagram has processed the container (max ~6 min), then publish it."""
    status = ""
    for _ in range(36):
        time.sleep(10)
        s = requests.get(f"{base}/{cid}", params={"fields": "status_code,status",
                                                    "access_token": IG_TOKEN}, timeout=30)
        j = s.json() if s.status_code == 200 else {}
        status = j.get("status_code", "")
        if status == "FINISHED":
            break
        if status in ("ERROR", "EXPIRED"):
            raise RuntimeError(f"Instagram processing failed: {j.get('status', status)}")
    if status != "FINISHED":
        raise RuntimeError(f"Instagram processing timed out (last status: {status or 'unknown'})")
    r = requests.post(f"{base}/{IG_USER_ID}/media_publish",
                      data={"creation_id": cid, "access_token": IG_TOKEN}, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f"Instagram publish failed: HTTP {r.status_code} {r.text[:500]}")
    return r.json().get("id")


def _ig_resumable(base, video, caption):
    """Method A: send the file bytes to rupload.facebook.com."""
    data = Path(video).read_bytes()
    r = requests.post(f"{base}/{IG_USER_ID}/media", data={
        "media_type": "REELS", "upload_type": "resumable", "caption": caption,
        "share_to_feed": "true", "access_token": IG_TOKEN}, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f"container failed: HTTP {r.status_code} {r.text[:500]}")
    j = r.json()
    cid = j.get("id")
    if not cid:
        raise RuntimeError(f"container has no id: {r.text[:500]}")
    uri = j.get("uri") or f"https://rupload.facebook.com/ig-api-upload/{GRAPH_VERSION}/{cid}"
    r = requests.post(uri, headers={
        "Authorization": f"OAuth {IG_TOKEN}", "offset": "0", "file_size": str(len(data)),
        "Content-Type": "application/octet-stream"}, data=data, timeout=600)
    if r.status_code != 200:
        raise RuntimeError(f"upload failed: HTTP {r.status_code} {r.text[:500]}")
    return _ig_wait_and_publish(base, cid)


def _ig_via_facebook_url(base, video, caption):
    """Method B (fallback): upload the clip to the Facebook Page as an UNPUBLISHED video,
    wait until Facebook has fully processed it, then give its video URL to Instagram."""
    with open(video, "rb") as fh:
        r = requests.post(f"https://graph-video.facebook.com/{GRAPH_VERSION}/{FB_PAGE_ID}/videos",
                          data={"access_token": IG_TOKEN, "published": "false",
                                "title": "Instagram copy"},
                          files={"source": ("reel.mp4", fh, "video/mp4")}, timeout=600)
    if r.status_code != 200:
        raise RuntimeError(f"helper Facebook upload failed: HTTP {r.status_code} {r.text[:400]}")
    vid = r.json().get("id")
    try:
        src, state = "", ""
        for _ in range(36):            # wait until Facebook says "ready" (max ~6 min)
            time.sleep(10)
            g = requests.get(f"{base}/{vid}", params={"fields": "source,status",
                                                       "access_token": IG_TOKEN}, timeout=30)
            j = g.json() if g.status_code == 200 else {}
            src = j.get("source", "")
            state = (j.get("status") or {}).get("video_status", "")
            if src and state == "ready":
                break
        if not src:
            raise RuntimeError(f"helper Facebook video has no source URL (status {state or '?'})")
        log(f"Instagram: helper video {state or 'unknown'} - creating Reel from its URL")
        last = None
        for attempt in (1, 2):          # Meta sometimes fails once, then works a minute later
            r = requests.post(f"{base}/{IG_USER_ID}/media", data={
                "media_type": "REELS", "video_url": src, "caption": caption,
                "share_to_feed": "true", "access_token": IG_TOKEN}, timeout=60)
            if r.status_code != 200:
                last = RuntimeError(f"container (video_url) failed: HTTP {r.status_code} {r.text[:500]}")
            else:
                try:
                    return _ig_wait_and_publish(base, r.json().get("id"))
                except Exception as e:
                    last = e
            log(f"Instagram method B attempt {attempt} failed: {str(last)[:300]}")
            if attempt == 1:
                time.sleep(60)
        raise last
    finally:
        try:   # remove the hidden helper video from the Page
            requests.delete(f"{base}/{vid}", params={"access_token": IG_TOKEN}, timeout=30)
        except Exception:
            pass


def _gh(method, path, **kw):
    return requests.request(method, f"https://api.github.com/repos/{REELS_REPO}/{path}",
                            headers={"Authorization": f"Bearer {REELS_TOKEN}",
                                     "Accept": "application/vnd.github+json"}, timeout=120, **kw)


def _cleanup_reels(keep=None):
    """Delete old videos from the public repo (keeps only `keep`)."""
    r = _gh("GET", "contents/reels")
    if r.status_code != 200:
        return
    for f in r.json():
        if f.get("type") == "file" and f.get("name") != keep:
            _gh("DELETE", f"contents/reels/{f['name']}",
                json={"message": f"remove {f['name']}", "sha": f["sha"]})


def _ig_via_github_pages(base, video, caption):
    """Method C: put the video on GitHub Pages (public direct URL) and give that URL to Instagram."""
    import base64
    name = datetime.now(timezone.utc).strftime("reel_%Y%m%d_%H%M%S.mp4")
    content = base64.b64encode(Path(video).read_bytes()).decode()
    r = _gh("PUT", f"contents/reels/{name}", json={"message": f"add {name}", "content": content})
    if r.status_code not in (200, 201):
        raise RuntimeError(f"GitHub upload failed: HTTP {r.status_code} {r.text[:300]}")
    url = f"{REELS_PAGES}/reels/{name}"
    size = os.path.getsize(video)
    ok = False
    for _ in range(40):              # wait until GitHub Pages serves the file (max ~6-7 min)
        time.sleep(10)
        try:
            h = requests.head(url, timeout=20, allow_redirects=True)
            if h.status_code == 200 and int(h.headers.get("Content-Length", "0") or 0) >= size * 0.9:
                ok = True
                break
        except Exception:
            pass
    if not ok:
        raise RuntimeError(f"GitHub Pages did not publish the file in time: {url}")
    log(f"Instagram: video is public at {url}")
    try:
        last = None
        for attempt in (1, 2):
            r = requests.post(f"{base}/{IG_USER_ID}/media", data={
                "media_type": "REELS", "video_url": url, "caption": caption,
                "share_to_feed": "true", "access_token": IG_TOKEN}, timeout=60)
            if r.status_code != 200:
                last = RuntimeError(f"container (pages url) failed: HTTP {r.status_code} {r.text[:500]}")
            else:
                try:
                    return _ig_wait_and_publish(base, r.json().get("id"))
                except Exception as e:
                    last = e
            log(f"Instagram method C attempt {attempt} failed: {str(last)[:300]}")
            if attempt == 1:
                time.sleep(60)
        raise last
    finally:
        try:
            _cleanup_reels()        # remove the video again (and any old leftovers)
        except Exception as e:
            log(f"GitHub cleanup skipped: {str(e)[:150]}")


def update_latest_redirect(video_id, title):
    """Write index.html in the public ANTARTICA-REELS repo so that
    https://aliizahra369.github.io/ANTARTICA-REELS/ always opens the newest YouTube video.
    Put that address in the Instagram / TikTok bio once - it updates itself every run."""
    import base64
    from html import escape
    url = f"https://www.youtube.com/watch?v={video_id}"
    page = f"""<!DOCTYPE html>
<html lang="ar" dir="rtl"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Antartica News - آخر نشرة</title>
<meta http-equiv="refresh" content="0; url={url}">
<link rel="canonical" href="{url}">
<style>body{{font-family:sans-serif;background:#000;color:#fff;text-align:center;padding:60px 20px}}
a{{color:#4fa3ff;font-size:20px}}</style></head>
<body><h2>Antartica News</h2><p>{escape(title)}</p>
<p><a href="{url}">▶ شاهد آخر نشرة على يوتيوب / Watch the latest bulletin</a></p>
<script>location.replace("{url}");</script></body></html>"""
    sha = None
    g = _gh("GET", "contents/index.html")
    if g.status_code == 200:
        sha = g.json().get("sha")
    body = {"message": "latest video", "content": base64.b64encode(page.encode("utf-8")).decode()}
    if sha:
        body["sha"] = sha
    r = _gh("PUT", "contents/index.html", json=body)
    if r.status_code not in (200, 201):
        raise RuntimeError(f"HTTP {r.status_code} {r.text[:200]}")
    log(f"Latest-video link updated: {REELS_PAGES}/ -> {url}")


def upload_instagram(video, caption):
    """Publish the vertical video as an Instagram Reel.
    Order: C (GitHub Pages URL, needs REELS_TOKEN) -> A (direct upload) -> B (Facebook video URL)."""
    base = f"https://graph.facebook.com/{GRAPH_VERSION}"
    try:
        video = make_instagram_video(video, WORK / "instagram.mp4")
        log(f"Instagram: re-encoded copy ready ({os.path.getsize(video) / 1_000_000:.1f} MB)")
    except Exception as e:
        log(f"Instagram re-encode skipped, using the vertical copy: {str(e)[:200]}")
    if REELS_TOKEN:
        try:
            return _ig_via_github_pages(base, video, caption)
        except Exception as e:
            log(f"Instagram method C failed: {str(e)[:600]}")
    try:
        return _ig_resumable(base, video, caption)
    except Exception as e:
        log(f"Instagram method A failed: {str(e)[:600]}")
    if not FB_PAGE_ID:
        raise RuntimeError("method B needs FACEBOOK_PAGE_ID")
    log("Instagram: trying method B (via Facebook video URL)")
    return _ig_via_facebook_url(base, video, caption)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def check_env():
    missing = []
    if not GEMINI_API_KEY and not ANTHROPIC_API_KEY:
        missing.append("GEMINI_API_KEY")
    if not DRY_RUN and RUN_KIND == "full":
        for name, val in (("YOUTUBE_CLIENT_ID", YT_CLIENT_ID),
                          ("YOUTUBE_CLIENT_SECRET", YT_CLIENT_SECRET),
                          ("YOUTUBE_REFRESH_TOKEN", YT_REFRESH_TOKEN)):
            if not val:
                missing.append(name)
    if missing:
        raise RuntimeError("Missing secrets: " + ", ".join(missing))


def _watchdog():
    log("WATCHDOG: run took too long (>26 min), aborting so the next run is not blocked")
    os._exit(1)


def load_blocked_images(archive, hours=26):
    """Non-portrait pictures used in the last ~day are not used again (no more 4x the same casino photo)."""
    from datetime import timedelta
    limit = datetime.now(timezone.utc) - timedelta(hours=hours)
    for a in archive:
        if not isinstance(a, dict):
            continue
        try:
            t = datetime.fromisoformat(str(a.get("time", "")).replace("Z", "+00:00"))
        except Exception:
            continue
        if t.tzinfo is None:
            t = t.replace(tzinfo=timezone.utc)
        if t >= limit:
            BLOCKED_IMAGES.update(a.get("images") or [])


def main():
    import threading
    wd = threading.Timer(26 * 60, _watchdog)
    wd.daemon = True
    wd.start()
    check_env()
    if RUN_KIND_ASKED != RUN_KIND:
        log("Long YouTube bulletins are off (LONG_VIDEOS=0): this 'full' run makes a Reel + YouTube Short instead")
    log(f"Start | kind={RUN_KIND} reel_stories={REEL_N} language={VIDEO_LANGUAGE} privacy={PRIVACY} "
        f"dry_run={DRY_RUN} focus={FOCUS or '-'} facebook={FB_ENABLED} instagram={IG_ENABLED} mode_setting={BULLETIN_MODE}")
    archive = load_archive()
    load_blocked_images(archive)
    global MODE, RECENT_24
    RECENT_24 = recent_stories(archive, hours=24)
    log(f"Repeat check: {len(RECENT_24)} stories published in the last 24 hours")
    MODE = pick_mode(archive) if RUN_KIND == "full" else "mix"
    log(f"Bulletin type: {MODE} | blocked images from the last day: {len(BLOCKED_IMAGES)}")
    recent = []
    for a in archive:
        if not isinstance(a, dict):
            continue
        recent += a.get("stories_en") or [a.get("title_en") or a.get("title", "")]

    news = get_news([t for t in recent if t])
    log("Reel stories: " + " / ".join(f"[{st.get('region')}] {st['headline_en']}" for st in news["reel"]["stories"]))
    used, seen_urls = set(), set()

    video = thumb = card = end_card = None
    title = None
    if RUN_KIND == "full":
        log(f"Bulletin: {news['headline_en']} | stories: " + " / ".join(st["headline_en"] for st in news["stories"]))
        script = news["script_" + VIDEO_LANGUAGE]
        voice, intro_len, body_len, outro_len = make_voice_track(script, VIDEO_LANGUAGE, news.get("sources"))
        log(f"Audio: intro {intro_len:.0f}s + story {body_len:.0f}s + outro {outro_len:.0f}s")
        chapters = compute_chapters(news["stories"], intro_len, body_len)
        # YouTube chapters need 3+ entries, each at least 10 seconds long
        if all(b[0] - a[0] >= 10 for a, b in zip(chapters, chapters[1:])):
            news["_chapters"] = chapters
        groups, credits = fetch_images_per_story(news["stories"], WORK / "images", body_len,
                                                 max_seconds=170, used=used, seen_urls=seen_urls)
        news["_credits"] = credits
        if cover_supported():
            try:
                # thumbnail = picture (famous face first) + country of the FIRST story
                top = news["stories"][0]
                thumb = make_cover(pick_cover_image(groups[:1]), news["thumbnail_title"],
                                   region_label(top.get("region")), WORK / "thumbnail.jpg", vertical=False)
                OUTPUT_DIR.mkdir(exist_ok=True)
                shutil.copy(thumb, OUTPUT_DIR / "thumbnail.jpg")
                log("Cover: YouTube thumbnail ready (output/thumbnail.jpg)")
            except Exception as e:
                thumb = None
                log(f"Cover skipped: {str(e)[:300]}")
        elif COVER_ON:
            log("Cover skipped: Pillow has no Arabic text support (raqm missing)")
        card = WORK / "card.jpg"
        title_card(card)
        end_card = WORK / "end_card.jpg"
        title_card(end_card, news.get("sources"))
        video = WORK / "video.mp4"
        build_video(groups, [max(1, len(st["text"].split())) for st in news["stories"]],
                    card, voice, intro_len, body_len, outro_len, video, end_card)
        title = safe_title(news["youtube_title_" + VIDEO_LANGUAGE])
    else:
        end_card = WORK / "end_card.jpg"
        title_card(end_card, news.get("sources"))

    # ---- Reel (Instagram + TikTok copy): 2-4 short stories, half Middle East, half world
    vertical = None
    if MAKE_VERTICAL or IG_ENABLED:
        try:
            OUTPUT_DIR.mkdir(exist_ok=True)
            rstories = news["reel"]["stories"]
            est = sum(len(st["text"].split()) for st in rstories) * 0.45
            rgroups, rcredits = fetch_images_per_story(rstories, WORK / "reel_images", est, max_seconds=120,
                                                       sec_per_img=4.5, used=used, seen_urls=seen_urls)
            news["_credits"] = (news.get("_credits") or []) + rcredits
            vertical, clip = make_reel_clip(news, rgroups, end_card, OUTPUT_DIR / "tiktok.mp4")
            ar = VIDEO_LANGUAGE == "ar"
            (OUTPUT_DIR / "tiktok.txt").write_text(
                build_instagram_caption(news) + "\n\n" + ("محتوى مُعدّ بالذكاء الاصطناعي / AI-generated\n" if ar
                                                           else "AI-generated\n"), encoding="utf-8")
            log(f"Reel / TikTok copy ready: output/tiktok.mp4 ({clip:.0f}s, 1080x1920)")
        except Exception as e:
            vertical = None
            log(f"Reel skipped: {str(e)[:500]}")
            if RUN_KIND == "reel":
                raise

    if DRY_RUN:
        OUTPUT_DIR.mkdir(exist_ok=True)
        if video:
            shutil.copy(video, OUTPUT_DIR / "latest.mp4")
        log("DRY RUN: videos saved to output/ (nothing uploaded, archive unchanged)")
        return

    video_id = None
    if RUN_KIND == "full":
        video_id = upload_youtube(video, title, build_description(news), build_tags(news))
        log(f"Uploaded: https://www.youtube.com/watch?v={video_id}")
        if thumb:
            try:
                set_youtube_thumbnail(video_id, thumb)
                log("YouTube: custom thumbnail set")
            except Exception as e:
                log(f"YouTube thumbnail skipped (video already online): {str(e)[:300]}")
        if FB_ENABLED:
            try:
                fb_id = upload_facebook(video, title, build_description(news),
                                        f"https://www.youtube.com/watch?v={video_id}")
                log(f"Facebook: published video id {fb_id}")
            except Exception as e:
                log(f"Facebook upload skipped (YouTube already done): {str(e)[:400]}")
        if REELS_TOKEN and video_id:
            try:
                update_latest_redirect(video_id, title)
            except Exception as e:
                log(f"Latest-video link skipped: {str(e)[:200]}")

    if IG_ENABLED:
        if vertical and Path(vertical).exists():
            try:
                ig_id = upload_instagram(vertical, build_instagram_caption(news))
                log(f"Instagram: published Reel id {ig_id}")
            except Exception as e:
                log(f"Instagram upload skipped: {str(e)[:400]}")
        else:
            log("Instagram skipped: no vertical video was created")
    else:
        log("Instagram: off (INSTAGRAM_USER_ID / INSTAGRAM_PAGE_TOKEN not set)")

    # ---- YouTube Short = the same Reel (after Instagram, so Instagram never waits for YouTube)
    short_id = None
    ok, why = shorts_allowed(archive)
    if not ok:
        log(f"YouTube Short: skipped - {why}")
    elif not (vertical and Path(vertical).exists()):
        log("YouTube Short: skipped - no vertical video was created")
    else:
        try:
            short_id, stitle = upload_reel_short(vertical, news)
            log(f"YouTube Short ({why}): https://www.youtube.com/shorts/{short_id}")
            if REELS_TOKEN:
                try:
                    update_latest_redirect(short_id, stitle)
                except Exception as e:
                    log(f"Latest-video link skipped: {str(e)[:200]}")
        except Exception as e:
            log(f"YouTube Short failed (Instagram already done): {str(e)[:400]}")

    reel_titles = [st["headline_en"] for st in news["reel"]["stories"]]
    archive.append({
        "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "kind": RUN_KIND,
        "title": title or (news["reel"]["stories"][0]["headline_" + VIDEO_LANGUAGE]),
        "title_en": news.get("headline_en") or reel_titles[0],
        "stories_en": [st["headline_en"] for st in news.get("stories", [])] + reel_titles,
        "youtube_id": video_id,
        "short_id": short_id,
        "reel_details": [{"headline_en": st["headline_en"], "summary_en": st.get("summary_en", ""),
                          "people_en": st.get("people_en", [])} for st in news["reel"]["stories"]],
        "language": VIDEO_LANGUAGE,
        "mode": MODE,
        "model": news.get("_model"),
        "sources": news.get("sources", []),
        "images": RUN_IMAGES[:80],
        "script_en": news.get("script_en", ""),
        "script_ar": news.get("script_ar", ""),
    })
    save_archive(archive)
    log("Done.")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        log(f"FAILED: {exc}")
        sys.exit(1)
    finally:
        shutil.rmtree(WORK, ignore_errors=True)
