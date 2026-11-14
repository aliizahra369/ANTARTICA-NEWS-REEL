import os
import time
import json
from flask import Flask
import google.generativeai as genai

app = Flask(__name__)

# استدعاء المفاتيح من متغيرات السحابة
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
PIXABAY_API_KEY = os.environ.get("PIXABAY_API_KEY")

# إعداد جيمني باستخدام أحدث الطرق المستقرة
if GEMINI_API_KEY:
    genai.configure(api_key=GEMINI_API_KEY)
    # استخدام النموذج المعتمد بدون زوائد لتوافق تام مع الإصدارات السحابية
    model = genai.GenerativeModel('gemini-1.5-flash')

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
    return "Antartica News Bot is Running Successfully! 🚀"

@app.route("/run-political-bot")
def run_political_bot():
    """البوت السياسي: يعمل كل ساعتين وينتج فيديو بمدة 1 إلى 5 دقائق"""
    if not GEMINI_API_KEY:
        return "Error: GEMINI_API_KEY is missing!", 500

    archive = load_archive()
    
    prompt = (
        "Write a concise breaking political news script in English and Arabic. "
        "The script duration should be structured to take between 1 to 5 minutes when spoken. "
        "Format it clearly with title and body for both languages."
    )
    
    try:
        response = model.generate_content(prompt)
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

    return f"Political Bot Executed Successfully! Script generated and archived. Content length: {len(news_script)} chars."

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    app.run(host="0.0.0.0", port=port)
