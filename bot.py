#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Antartica News Bot
------------------
Pipeline (one run = one video):
  1. Gemini + Google Search  -> real political news script (JSON)
  2. edge-tts (gTTS fallback)-> narration audio
  3. Pixabay                 -> stock images (gradient fallback)
  4. ffmpeg                  -> 1280x720 slideshow video with audio
  5. YouTube Data API        -> upload
  6. archive.json            -> history (committed back by the workflow)

Environment variables:
  GEMINI_API_KEY, PIXABAY_API_KEY
  YOUTUBE_CLIENT_ID, YOUTUBE_CLIENT_SECRET, YOUTUBE_REFRESH_TOKEN
  VIDEO_LANGUAGE   ar | en        (default ar)
  YOUTUBE_PRIVACY  private | unlisted | public   (default private)
  GEMINI_MODEL     optional override of the model name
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
PRIVACY = env("YOUTUBE_PRIVACY", "private").lower()
if PRIVACY not in ("private", "unlisted", "public"):
    PRIVACY = "private"
DRY_RUN = env("DRY_RUN", "0") == "1"

# Newest first. Gemini 2.5 models are being retired, so they are NOT listed.
DEFAULT_MODELS = ["gemini-3.8-flash", "gemini-3.6-flash", "gemini-3.5-flash-lite"]
BAD_MODEL_WORDS = (
    "image", "tts", "live", "audio", "embedding", "native", "transcribe",
    "imagen", "veo", "omni", "robotics", "computer", "learnlm", "lite-preview",
)

VOICES = {"ar": "ar-SA-HamedNeural", "en": "en-US-GuyNeural"}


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

    client = genai.Client(api_key=GEMINI_API_KEY)
    kwargs = {"temperature": 0.5}
    if use_search:
        kwargs["tools"] = [types.Tool(google_search=types.GoogleSearch())]
    config = types.GenerateContentConfig(**kwargs)
    last_err = None
    for model in candidate_models(client):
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
            if "api key not valid" in s or "api_key_invalid" in s:
                raise RuntimeError(
                    "GEMINI_API_KEY is invalid. Create a new key in Google AI Studio "
                    "and update the GitHub secret."
                )
            time.sleep(3)  # then simply try the next model
    raise RuntimeError(f"All Gemini models failed. Last error: {last_err}")


# --------------------------------------------------------------------------
# News feeds (RSS) - gives Gemini real headlines without the paid search tool
# --------------------------------------------------------------------------
FEEDS = {
    "BBC News": "https://feeds.bbci.co.uk/news/world/rss.xml",
    "Al Jazeera": "https://www.aljazeera.com/xml/rss/all.xml",
    "DW": "https://rss.dw.com/rdf/rss-en-world",
    "The Guardian": "https://www.theguardian.com/world/rss",
    "NPR": "https://feeds.npr.org/1004/rss.xml",
    "France 24": "https://www.france24.com/en/rss",
}


def _local(tag):
    return tag.rsplit("}", 1)[-1].lower()


def parse_feed(xml_bytes, source, limit=8):
    items = []
    root = ET.fromstring(xml_bytes)
    for el in root.iter():
        if _local(el.tag) != "item":
            continue
        d = {_local(c.tag): (c.text or "") for c in el}
        title = unescape(re.sub(r"<[^>]+>", "", d.get("title", ""))).strip()
        desc = unescape(re.sub(r"<[^>]+>", " ", d.get("description", ""))).strip()
        desc = re.sub(r"\s+", " ", desc)[:300]
        if title:
            items.append({"source": source, "title": title, "summary": desc})
        if len(items) >= limit:
            break
    return items


def fetch_headlines():
    allitems = []
    for name, url in FEEDS.items():
        try:
            r = requests.get(url, timeout=25, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code == 200:
                got = parse_feed(r.content, name)
                log(f"RSS {name}: {len(got)} items")
                allitems += got
            else:
                log(f"RSS {name}: HTTP {r.status_code}")
        except Exception as e:
            log(f"RSS {name} error: {str(e)[:120]}")
    return allitems


def build_prompt(recent_titles, headlines=None):
    today = datetime.now(timezone.utc).strftime("%A, %d %B %Y")
    recent = "\n".join(f"- {t}" for t in recent_titles[-15:]) or "- (none yet)"
    if headlines:
        lines = [f"[{h['source']}] {h['title']} :: {h['summary']}" for h in headlines]
        source_text = (
            "Below are today's headlines from major news outlets. Pick the most important POLITICAL "
            "story from them and use ONLY facts contained in these items (combine items about the "
            "same story). Do not add facts that are not in the items.\n\nHEADLINES:\n"
            + "\n".join(lines)
        )
    else:
        source_text = ("Use Google Search to find the most important political news of the last "
                       "24 hours worldwide.")
    return f"""You are the editor of an independent political news video channel.
Today is {today} (UTC). {source_text}

Choose ONE story. It must NOT be similar to these recently published stories:
{recent}

Rules:
- Report only facts found in the provided sources. Attribute claims (for example "according to Reuters"). No speculation, no invented quotes, no sensational language. Neutral tone; present the main sides when relevant.
- The scripts are spoken narration: plain text only. No markdown, no headings, no bullet points, no stage directions, no emojis, no URLs, no citation numbers.
- Each script must be 380 to 560 words (about 3 to 4 minutes spoken). Start with a one-sentence hook and end with a one-sentence wrap-up.
- script_ar must be written in clear Modern Standard Arabic.

Return ONLY one valid JSON object, no markdown fences, with exactly these keys:
{{
  "headline_en": "short headline",
  "headline_ar": "عنوان قصير",
  "script_en": "narration text",
  "script_ar": "نص التعليق الصوتي",
  "youtube_title_en": "max 90 characters",
  "youtube_title_ar": "max 90 characters",
  "sources": ["outlet names used"],
  "tags": ["8 to 12 short tags in English and Arabic"],
  "image_keywords": ["6 generic English stock photo search phrases such as 'parliament building', 'press conference', 'world map'. Never names of real people."]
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


REQUIRED_KEYS = (
    "headline_en", "headline_ar", "script_en", "script_ar",
    "youtube_title_en", "youtube_title_ar", "image_keywords",
)


def clean_script(text):
    text = re.sub(r"\[\d+(?:,\s*\d+)*\]", "", text)      # [1] citation markers
    text = re.sub(r"https?://\S+", "", text)              # urls
    text = re.sub(r"[*#_`>~|]", "", text)                 # markdown leftovers
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def validate_news(d):
    if not isinstance(d, dict):
        raise ValueError("response is not a JSON object")
    for k in REQUIRED_KEYS:
        if k not in d or not d[k]:
            raise ValueError(f"missing key: {k}")
    for k in ("script_en", "script_ar"):
        d[k] = clean_script(str(d[k]))
    if len(d["script_" + VIDEO_LANGUAGE].split()) < 120:
        raise ValueError("script too short")
    if not isinstance(d["image_keywords"], list):
        d["image_keywords"] = [str(d["image_keywords"])]
    return d


def get_news(recent_titles):
    headlines = fetch_headlines()
    use_search = len(headlines) < 6
    if use_search:
        log("Too few RSS items - falling back to Gemini Google Search")
    prompt = build_prompt(recent_titles, None if use_search else headlines)
    last = None
    for attempt in range(1, 4):
        model, text = gemini_generate(prompt, use_search=use_search)
        try:
            data = validate_news(parse_json(text))
            data["_model"] = model
            return data
        except Exception as e:
            last = e
            log(f"Bad Gemini output (attempt {attempt}): {e}")
            time.sleep(5)
    raise RuntimeError(f"Gemini did not return usable JSON: {last}")


# --------------------------------------------------------------------------
# 2) Audio
# --------------------------------------------------------------------------
async def _edge_save(text, voice, out):
    import edge_tts

    await edge_tts.Communicate(text, voice).save(str(out))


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

    gTTS(text=text, lang=lang).save(str(out))
    if not out.exists() or out.stat().st_size < 5000:
        raise RuntimeError("Audio generation failed")


def ffmpeg_exe():
    p = shutil.which("ffmpeg")
    if p:
        return p
    import imageio_ffmpeg

    return imageio_ffmpeg.get_ffmpeg_exe()


def run_cmd(cmd):
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError("Command failed: " + " ".join(cmd[:3]) + "\n" + r.stderr[-1500:])
    return r


def audio_duration(path):
    r = subprocess.run([ffmpeg_exe(), "-i", str(path)], capture_output=True, text=True)
    m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", r.stderr)
    if not m:
        raise RuntimeError("Could not read audio duration")
    h, mi, s = m.groups()
    return int(h) * 3600 + int(mi) * 60 + float(s)


# --------------------------------------------------------------------------
# 3) Images
# --------------------------------------------------------------------------
W, H = 1280, 720


def prepare_image(src, dst):
    from PIL import Image, ImageOps

    with Image.open(src) as im:
        im = ImageOps.exif_transpose(im).convert("RGB")
        im = ImageOps.fit(im, (W, H), method=Image.LANCZOS, centering=(0.5, 0.5))
        im.save(dst, "JPEG", quality=88)


def gradient_image(dst):
    from PIL import Image, ImageDraw

    c1 = (random.randint(10, 40), random.randint(20, 60), random.randint(60, 120))
    c2 = (random.randint(0, 20), random.randint(0, 20), random.randint(20, 50))
    im = Image.new("RGB", (W, H))
    d = ImageDraw.Draw(im)
    for y in range(H):
        t = y / (H - 1)
        d.line([(0, y), (W, y)], fill=tuple(int(c1[i] * (1 - t) + c2[i] * t) for i in range(3)))
    im.save(dst, "JPEG", quality=88)


def fetch_images(keywords, folder, want=8):
    folder.mkdir(parents=True, exist_ok=True)
    prepared = []
    urls = []
    if PIXABAY_API_KEY:
        for kw in keywords[:8]:
            try:
                r = requests.get(
                    "https://pixabay.com/api/",
                    params={
                        "key": PIXABAY_API_KEY,
                        "q": str(kw)[:90],
                        "image_type": "photo",
                        "orientation": "horizontal",
                        "per_page": 6,
                        "safesearch": "true",
                        "min_width": 1280,
                    },
                    timeout=30,
                )
                hits = r.json().get("hits", []) if r.status_code == 200 else []
                random.shuffle(hits)
                for h in hits[:2]:
                    u = h.get("largeImageURL") or h.get("webformatURL")
                    if u and u not in urls:
                        urls.append(u)
            except Exception as e:
                log(f"Pixabay search error for '{kw}': {str(e)[:150]}")
    else:
        log("PIXABAY_API_KEY missing - using gradient backgrounds")

    for i, u in enumerate(urls[:want + 4]):
        if len(prepared) >= want:
            break
        try:
            r = requests.get(u, timeout=40, headers={"User-Agent": "Mozilla/5.0"})
            if r.status_code != 200 or len(r.content) < 5000:
                continue
            raw = folder / f"raw_{i}.img"
            raw.write_bytes(r.content)
            dst = folder / f"img_{len(prepared):02d}.jpg"
            prepare_image(raw, dst)
            prepared.append(dst)
        except Exception as e:
            log(f"Image download/convert error: {str(e)[:150]}")

    while len(prepared) < 3:  # guarantee a minimum number of frames
        dst = folder / f"img_{len(prepared):02d}.jpg"
        gradient_image(dst)
        prepared.append(dst)
    log(f"Images ready: {len(prepared)}")
    return prepared


# --------------------------------------------------------------------------
# 4) Video
# --------------------------------------------------------------------------
def build_video(images, audio, audio_len, out):
    n = len(images)
    slide = min(max(audio_len / n, 5.0), 12.0)
    count = max(n, math.ceil(audio_len / slide))
    seq = [images[i % n] for i in range(count)]
    lines = []
    for p in seq:
        lines.append(f"file '{p.as_posix()}'")
        lines.append(f"duration {slide:.3f}")
    lines.append(f"file '{seq[-1].as_posix()}'")  # ffmpeg concat quirk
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
        "-shortest", "-movflags", "+faststart",
        str(out),
    ])
    if not out.exists() or out.stat().st_size < 50_000:
        raise RuntimeError("Video file was not created correctly")
    log(f"Video ready: {out.stat().st_size / 1_000_000:.1f} MB, {audio_len:.0f}s")


# --------------------------------------------------------------------------
# 5) YouTube
# --------------------------------------------------------------------------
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


def build_description(d):
    headline = d["headline_" + VIDEO_LANGUAGE]
    sources = d.get("sources")
    src = ", ".join(str(s) for s in sources[:6]) if isinstance(sources, list) else ""
    parts = [headline, ""]
    if src:
        parts += [f"Sources / المصادر: {src}", ""]
    parts += [
        "AI-generated news summary with a synthetic voice. Please verify details with the original sources.",
        "ملخص إخباري مُعدّ بالذكاء الاصطناعي وبصوت اصطناعي. يُرجى التحقق من المصادر الأصلية.",
        "",
        "Images: Pixabay",
    ]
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
    return response["id"]


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def check_env():
    missing = []
    if not GEMINI_API_KEY:
        missing.append("GEMINI_API_KEY")
    if not DRY_RUN:
        for name, val in (("YOUTUBE_CLIENT_ID", YT_CLIENT_ID),
                          ("YOUTUBE_CLIENT_SECRET", YT_CLIENT_SECRET),
                          ("YOUTUBE_REFRESH_TOKEN", YT_REFRESH_TOKEN)):
            if not val:
                missing.append(name)
    if missing:
        raise RuntimeError("Missing secrets: " + ", ".join(missing))


def main():
    check_env()
    log(f"Start | language={VIDEO_LANGUAGE} privacy={PRIVACY} dry_run={DRY_RUN}")
    archive = load_archive()
    recent = [a.get("title_en") or a.get("title", "") for a in archive if isinstance(a, dict)]

    news = get_news([t for t in recent if t])
    log(f"Story: {news['headline_en']}")

    script = news["script_" + VIDEO_LANGUAGE]
    audio = WORK / "voice.mp3"
    make_audio(script, VIDEO_LANGUAGE, audio)
    length = audio_duration(audio)
    log(f"Audio length: {length:.0f}s")

    images = fetch_images(news["image_keywords"], WORK / "images")

    video = WORK / "video.mp4"
    build_video(images, audio, length, video)

    title = safe_title(news["youtube_title_" + VIDEO_LANGUAGE])
    video_id = None
    if DRY_RUN:
        OUTPUT_DIR.mkdir(exist_ok=True)
        shutil.copy(video, OUTPUT_DIR / "latest.mp4")
        log("DRY RUN: video saved to output/latest.mp4 (nothing uploaded, archive unchanged)")
        return

    video_id = upload_youtube(video, title, build_description(news), build_tags(news))
    log(f"Uploaded: https://www.youtube.com/watch?v={video_id}")

    archive.append({
        "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "title": title,
        "title_en": news["headline_en"],
        "youtube_id": video_id,
        "language": VIDEO_LANGUAGE,
        "model": news.get("_model"),
        "sources": news.get("sources", []),
        "script_en": news["script_en"],
        "script_ar": news["script_ar"],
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
