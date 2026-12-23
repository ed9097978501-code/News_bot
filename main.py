import asyncio
import calendar
import html
import logging
import os
import re
import time
from typing import Optional

import aiosqlite
import feedparser
import httpx
import trafilatura
from aiohttp import web
from aiogram import Bot, Dispatcher
from aiogram.filters import Command
from aiogram.types import Message
from apscheduler.schedulers.asyncio import AsyncIOScheduler

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
CHANNEL_ID = int(os.environ.get("CHANNEL_ID", "0").strip())
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0").strip())
DEEPL_API_KEY = os.environ.get("DEEPL_API_KEY", "").strip()

# Прямые RSS источники по Калининграду
RSS_SOURCES = [
    {"url": "https://www.newkaliningrad.ru/news/rss.xml", "lang": "ru"},
    {"url": "https://klops.ru/rss", "lang": "ru"},
    {"url": "https://rugrad.eu/rss/", "lang": "ru"},
    {"url": "https://www.kaliningrad.kp.ru/rss/", "lang": "ru"},
    {"url": "https://kgd.ru/rss", "lang": "ru"},
]

INCLUDE_KEYWORDS = [
    "Калининград",
    "Калининградская область",
    "Зеленоградск",
    "Светлогорск",
    "Балтийск",
    "Гусев",
    "Черняховск",
    "Советск",
    "Гурьевск",
    "Гвардейск",
    "Пионерский",
    "Мамоново",
    "Ладушкин",
    "Янтарный",
    "Куршская коса",
    "Балтийская коса",
    "Балтика",
]

EXCLUDE_KEYWORDS = [
    "реклама",
    "партнёрский материал",
    "advertisement",
    "sponsored",
    "гороскоп",
    "кроссворд",
]

POLL_INTERVAL_MIN = 30
PER_SOURCE_LIMIT = 15
MAX_POSTS_PER_CYCLE = 5
MAX_AGE_HOURS = 12
PUBLISH_DELAY_SEC = 3
DB_PATH = "news.db"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("news_bot")

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
scheduler = AsyncIOScheduler()
seen_in_memory = set()


async def health(request):
    return web.Response(text="Bot is running")


async def start_web_server():
    app = web.Application()
    app.router.add_get("/", health)
    runner = web.AppRunner(app)
    await runner.setup()
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    log.info(f"Web server started on port {port}")


async def init_db():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS published (
                link TEXT PRIMARY KEY,
                published_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        await db.commit()


async def is_published(link: str) -> bool:
    if link in seen_in_memory:
        return True
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT 1 FROM published WHERE link = ?", (link,)) as cur:
            return await cur.fetchone() is not None


async def mark_published(link: str):
    seen_in_memory.add(link)
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("INSERT OR IGNORE INTO published(link) VALUES (?)", (link,))
        await db.commit()


async def count_published() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        async with db.execute("SELECT COUNT(*) FROM published") as cur:
            row = await cur.fetchone()
            return row[0] if row else 0


def matches_filters(item: dict) -> bool:
    text = f"{item.get('title', '')} {item.get('summary', '')}".lower()
    if EXCLUDE_KEYWORDS and any(k.lower() in text for k in EXCLUDE_KEYWORDS):
        return False
    if INCLUDE_KEYWORDS and not any(k.lower() in text for k in INCLUDE_KEYWORDS):
        return False
    return True


DEEPL_URL = "https://api-free.deepl.com/v2/translate"


async def translate_to_ru(text: str) -> str:
    if not DEEPL_API_KEY or not text.strip():
        return text
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            r = await client.post(
                DEEPL_URL,
                headers={"Authorization": f"DeepL-Auth-Key {DEEPL_API_KEY}"},
                data={"text": text, "source_lang": "EN", "target_lang": "RU"},
            )
            r.raise_for_status()
            data = r.json()
            translations = data.get("translations") or []
            if translations:
                return translations[0].get("text", text)
    except Exception as e:
        log.warning(f"DeepL error: {e}")
    return text


TAG_RE = re.compile(r"<[^>]+>")
IMG_RE = re.compile(r'<img[^>]+src="([^"]+)"')


def _clean(text: str) -> str:
    text = TAG_RE.sub("", text or "")
    text = html.unescape(text)
    text = text.replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def _extract_image(entry) -> Optional[str]:
    for m in entry.get("media_content", []):
        url = m.get("url")
        mime = m.get("type", "")
        if url and (not mime or mime.startswith("image")):
            return url
    for t in entry.get("media_thumbnail", []):
        if t.get("url"):
            return t["url"]
    for e in entry.get("enclosures", []):
        if e.get("type", "").startswith("image") and e.get("href"):
            return e["href"]
    for l in entry.get("links", []):
        if l.get("type", "").startswith("image") and l.get("href"):
            return l["href"]
    if entry.get("summary"):
        m = IMG_RE.search(entry["summary"])
        if m:
            return m.group(1)
    return None


def _entry_timestamp(entry) -> float:
    dt = entry.get("published_parsed") or entry.get("updated_parsed")
    if not dt:
        return 0.0
    try:
        return float(calendar.timegm(dt))
    except Exception:
        return 0.0


async def fetch_full_text(url: str) -> str:
    if not url:
        return ""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0 Safari/537.36"
        )
    }
    try:
        async with httpx.AsyncClient(
            timeout=15, follow_redirects=True, headers=headers
        ) as client:
            r = await client.get(url)
            if r.status_code != 200:
                return ""
            extracted = trafilatura.extract(
                r.text,
                include_comments=False,
                include_tables=False,
                include_images=False,
            )
            return (extracted or "").strip()
    except Exception as e:
        log.warning(f"Full text error {url}: {e}")
        return ""


async def fetch_all():
    items = []
    now_ts = time.time()
    max_age_sec = MAX_AGE_HOURS * 3600

    for src in RSS_SOURCES:
        url, lang = src["url"], src.get("lang", "ru")
        try:
            feed = feedparser.parse(url)
            source_name = feed.feed.get("title", url)

            for entry in feed.entries[:PER_SOURCE_LIMIT]:
                ts = _entry_timestamp(entry)
                if ts <= 0 or (now_ts - ts) > max_age_sec:
                    continue

                title = _clean(entry.get("title", ""))
                summary = _clean(entry.get("summary", ""))[:400]
                link = entry.get("link", "")
                image = _extract_image(entry)

                if lang != "ru":
                    title = await translate_to_ru(title)
                    if summary:
                        summary = await translate_to_ru(summary)

                items.append({
                    "title": title,
                    "summary": summary,
                    "link": link,
                    "image": image,
                    "source": source_name,
                    "lang": lang,
                    "ts": ts,
                })
        except Exception as e:
            log.error(f"RSS error {url}: {e}")

    items.sort(key=lambda x: x["ts"], reverse=True)
    return items


def build_messages(item: dict):
    title_html = f"📰 <b>{html.escape(item['title'])}</b>"
    body = (item.get("full_text") or item.get("summary") or "").strip()

    src_tag = "#" + re.sub(r"\W+", "_", item["source"]).strip("_")[:30]

    body_escaped = ""
    if body:
        body_escaped = html.escape(body)
        if len(body_escaped) > 3500:
            body_escaped = body_escaped[:3500].rsplit(" ", 1)[0] + "…"

    full_text_msg = title_html
    if body_escaped:
        full_text_msg += "\n\n" + body_escaped
    full_text_msg += "\n\n" + src_tag

    caption = title_html
    if body_escaped:
        candidate = f"{title_html}\n\n{body_escaped}\n\n{src_tag}"
        if len(candidate) <= 950:
            caption = candidate

    return caption, full_text_msg, body_escaped, src_tag


async def send_item_to_chat(chat_id: int, item: dict):
    caption, full_text_msg, body_escaped, src_tag = build_messages(item)

    photo_sent = False
    if item["image"]:
        try:
            await bot.send_photo(
                chat_id,
                item["image"],
                caption=caption,
                parse_mode="HTML",
            )
            photo_sent = True
        except Exception as e:
            log.warning(f"Photo send failed, fallback to text: {e}")

    if photo_sent:
        if caption != full_text_msg:
            rest = (body_escaped + "\n\n" + src_tag).strip()
            await bot.send_message(
                chat_id,
                rest,
                parse_mode="HTML",
                disable_web_page_preview=True,
            )
    else:
        await bot.send_message(
            chat_id,
            full_text_msg,
            parse_mode="HTML",
            disable_web_page_preview=True,
        )


async def prepare_item_full_text(item: dict):
    full_text = await fetch_full_text(item["link"])
    if full_text:
        title_lower = item["title"].lower()
        if full_text.lower().startswith(title_lower):
            full_text = full_text[len(item["title"]):].lstrip(" -—–:|")
    item["full_text"] = full_text


async def publish_new_news():
    items = await fetch_all()
    published = 0

    for item in items:
        if published >= MAX_POSTS_PER_CYCLE:
            break
        if not item["link"]:
            continue
        if await is_published(item["link"]):
            continue
        if not matches_filters(item):
            continue

        try:
            await prepare_item_full_text(item)
            await send_item_to_chat(CHANNEL_ID, item)
            await mark_published(item["link"])
            published += 1
            await asyncio.sleep(PUBLISH_DELAY_SEC)
        except Exception as e:
            log.error(f"Publish error: {e}")

    log.info(f"Cycle done. Published: {published}")


def _is_admin(message: Message) -> bool:
    return message.from_user and message.from_user.id == ADMIN_ID


@dp.message(Command("start"))
async def cmd_start(message: Message):
    if not _is_admin(message):
        return
    await message.answer(
        "👋 Бот-новостник запущен.\n\n"
        "/fetch — собрать и опубликовать сейчас\n"
        "/status — статус\n"
        "/test — тестовая отправка без публикации в канал"
    )


@dp.message(Command("fetch"))
async def cmd_fetch(message: Message):
    if not _is_admin(message):
        return
    await message.answer("🔄 Собираю полные новости Калининграда...")
    await publish_new_news()
    await message.answer("✅ Готово")


@dp.message(Command("status"))
async def cmd_status(message: Message):
    if not _is_admin(message):
        return
    n = await count_published()
    await message.answer(
        f"📡 Канал: {CHANNEL_ID}\n"
        f"🗂 Опубликовано записей: {n}\n"
        f"⏱ Интервал: {POLL_INTERVAL_MIN} мин\n"
        f"📍 Тематика: Калининград и область\n"
        f"🕒 Свежесть: за последние {MAX_AGE_HOURS} ч"
    )


@dp.message(Command("test"))
async def cmd_test(message: Message):
    if not _is_admin(message):
        return
    items = await fetch_all()
    shown = 0
    for item in items:
        if not matches_filters(item):
            continue
        try:
            await prepare_item_full_text(item)
            await send_item_to_chat(message.chat.id, item)
            shown += 1
            if shown >= 3:
                break
        except Exception as e:
            await message.answer(f"⚠️ {e}")
            break
    if shown == 0:
        await message.answer("Свежих новостей Калининграда сейчас нет.")


async def main():
    await init_db()
    await start_web_server()
    scheduler.add_job(publish_new_news, "interval", minutes=POLL_INTERVAL_MIN)
    scheduler.start()
    log.info("Bot started")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
