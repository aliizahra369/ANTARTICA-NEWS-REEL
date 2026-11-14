import os
import time
import json
from flask import Flask
from google import genai
from google.genai import types

app = Flask(__name__)

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
PIXABAY_API_KEY = os.environ.get("PIXABAY_API_KEY")

ARCHIVE_FILE = "archive.json"

def load_archive():
    if os.path.exists(ARCHIVE_FILE):
        with open(ARCHIVE_FILE, "r", encoding="utf-8") as f:
            try:
                return json.load(f)
            except:
                return []
    return []

def save_archive(archive):
    with open(ARCHIVE_FILE, "w", encoding="utf-8") as f:
        json.dump(archive, f, ensure_ascii=False, indent=4)

@app.route("/")
def home():
    return "Antartica News Bot is Running Successfully with Live Search! 🚀"

@app.route("/run-political-bot")
def run_political_bot():
    if not GEMINI_API_KEY:
        return "Error: GEMINI_API_KEY is missing!", 500

    archive = load_archive()
    
    prompt = (
        "Search for the latest breaking political news right now. "
        "Write a concise breaking political news script in English and Arabic based on real current events. "
        "The script duration should be structured to take between 1 to 5 minutes when spoken. "
        "Format it clearly with title and body for both languages."
    )
    
    try:
        client = genai.Client(api_key=GEMINI_API_KEY)
        # تفعيل البحث الحقيقي عبر Google Search Grounding لجلب أخبار حقيقية وليست مختلقة
        response = client.models.generate_content(
            model='gemini-2.5-flash',
            contents=prompt,
            config=types.GenerateContentConfig(
                tools=[types.Tool(google_search=types.GoogleSearch())]
            ),
        )
        news_script = response.text
    except Exception as e:
        return f"Error generating content with Gemini: {str(e)}", 500

    news_item = {
        "timestamp": time.time(),
        "type": "Political",
        "script": news_script
    }
    archive.append(news_item)
    save_archive(archive)

    return f"Political Bot Executed Successfully with Live Search! Script generated (Length: {len(news_script)} chars)."

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
