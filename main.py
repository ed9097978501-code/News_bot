import asyncio
import calendar
import html
import logging
import os
import re
import time
from typing import Optional
from urllib.parse import urljoin

import aiosqlite
import feedparser
import httpx
import trafilatura
from aiohttp import web
from aiogram import Bot, Dispatcher
from aiogram.filters import Command
from aiogram.types import BufferedInputFile, Message
from apscheduler.schedulers.asyncio import AsyncIOScheduler

BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
CHANNEL_ID = int(os.environ.get("CHANNEL_ID", "0").strip())
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0").strip())
DEEPL_API_KEY = os.environ.get("DEEPL_API_KEY", "").strip()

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

# 1 новость раз в 60 минут
POLL_INTERVAL_MIN = 60
PER_SOURCE_LIMIT = 15
MAX_POSTS_PER_CYCLE = 1
MAX_AGE_HOURS = 24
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
IMG_RE = re.compile(r'<img[^>]+src=["\']([^"\']+)["\']', re.I)
OG_IMAGE_RE = re.compile(
    r'<meta[^>]+(?:property|name)=["\'](?:og:image|twitter:image)(?::secure_url)?["\'][^>]+content=["\']([^"\']+)["\']',
    re.I,
)
OG_IMAGE_RE2 = re.compile(
    r'<meta[^>]+content=["\']([^"\']+)["\'][^>]+(?:property|name)=["\'](?:og:image|twitter:image)',
    re.I,
)

STOP_MARKERS = [
    "читайте также",
    "читайте так же",
    "новости по теме",
    "другие новости",
    "подписывайтесь",
    "нашли ошибку",
    "реклама",
    "теги:",
    "обсудить",
    "комментарии",
]

BAD_IMAGE_MARKERS = (
    "logo", "icon", "pixel", "banner", "avatar", "sprite", "emoji", "svg", ".gif"
)


def _clean(text: str) -> str:
    text = TAG_RE.sub("", text or "")
    text = html.unescape(text)
    text = text.replace("\xa0", " ")
    return re.sub(r"\s+", " ", text).strip()


def clean_article_text(raw: str) -> str:
    if not raw:
        return ""
    text = raw.replace("\r\n", "\n").replace("\r", "\n")
    lower = text.lower()

    cut_pos = len(text)
    for marker in STOP_MARKERS:
        idx = lower.find(marker)
        if idx != -1 and idx > 80:
            cut_pos = min(cut_pos, idx)
    text = text[:cut_pos]

    lines = []
    seen = set()
    for line in text.split("\n"):
        line = re.sub(r"[ \t\xa0]+", " ", line).strip()
        if not line:
            continue
        if len(line) <= 2 and not any(c.isalnum() for c in line):
            continue
        low_line = line.lower()
        if low_line.startswith(("фото:", "видео:", "источник:", "читайте также")):
            continue
        if line in seen:
            continue
        seen.add(line)
        lines.append(line)

    return "\n".join(lines)


def _is_good_image_url(url: str) -> bool:
    if not url:
        return False
    u = url.lower().strip()
    if not u.startswith(("http://", "https://")):
        return False
    if any(bad in u for bad in BAD_IMAGE_MARKERS):
        return False
    return True


def _extract_image_from_html(page_url: str, raw_html: str) -> Optional[str]:
    if not raw_html:
        return None
    m = OG_IMAGE_RE.search(raw_html) or OG_IMAGE_RE2.search(raw_html)
    if m:
        img_url = urljoin(page_url, html.unescape(m.group(1).strip()))
        if _is_good_image_url(img_url):
            return img_url
    for m in IMG_RE.finditer(raw_html):
        img_url = urljoin(page_url, html.unescape(m.group(1).strip()))
        if _is_good_image_url(img_url):
            return img_url
    return None


def _extract_image(entry, page_url: str = "") -> Optional[str]:
    for m in entry.get("media_content", []):
        url = m.get("url")
        mime = m.get("type", "")
        if url and (not mime or mime.startswith("image")):
            full = urljoin(page_url, url) if page_url else url
            if _is_good_image_url(full):
                return full
    for t in entry.get("media_thumbnail", []):
        if t.get("url"):
            full = urljoin(page_url, t["url"]) if page_url else t["url"]
            if _is_good_image_url(full):
                return full
    for e in entry.get("enclosures", []):
        if e.get("type", "").startswith("image") and e.get("href"):
            full = urljoin(page_url, e["href"]) if page_url else e["href"]
            if _is_good_image_url(full):
                return full
    for l in entry.get("links", []):
        if l.get("type", "").startswith("image") and l.get("href"):
            full = urljoin(page_url, l["href"]) if page_url else l["href"]
            if _is_good_image_url(full):
                return full
    if entry.get("summary"):
        m = IMG_RE.search(entry["summary"])
        if m:
            full = urljoin(page_url, html.unescape(m.group(1))) if page_url else m.group(1)
            if _is_good_image_url(full):
                return full
    return None


def _entry_timestamp(entry) -> float:
    dt = entry.get("published_parsed") or entry.get("updated_parsed")
    if not dt:
        return 0.0
    try:
        return float(calendar.timegm(dt))
    except Exception:
        return 0.0


async def fetch_article(url: str):
    if not url:
        return "", None
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0 Safari/537.36"
        ),
        "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
    }
    try:
        async with httpx.AsyncClient(
            timeout=15, follow_redirects=True, headers=headers
        ) as client:
            r = await client.get(url)
            if r.status_code != 200:
                return "", None
            page_html = r.text

            img_url = _extract_image_from_html(url, page_html)

            extracted = trafilatura.extract(
                page_html,
                url=url,
                include_comments=False,
                include_tables=False,
                include_images=False,
                favor_precision=True,
                deduplicate=True,
            )
            text = clean_article_text(extracted or "")
            return text, img_url
    except Exception as e:
        log.warning(f"Article fetch error {url}: {e}")
        return "", None


async def download_image(url: str) -> Optional[bytes]:
    if not url:
        return None
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0 Safari/537.36"
        ),
        "Accept": "image/avif,image/webp,image/apng,image/*,*/*;q=0.8",
    }
    try:
        async with httpx.AsyncClient(
            timeout=15, follow_redirects=True, headers=headers
        ) as client:
            r = await client.get(url)
            if r.status_code == 200 and len(r.content) > 1000:
                ctype = (r.headers.get("content-type") or "").lower()
                if "image" in ctype or url.lower().split("?")[0].endswith(
                    (".jpg", ".jpeg", ".png", ".webp")
                ):
                    return r.content
    except Exception as e:
        log.warning(f"Image download error {url}: {e}")
    return None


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
                image = _extract_image(entry, link)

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


def split_text(text: str, limit: int = 3500):
    chunks = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit)
        if cut == -1:
            cut = text.rfind(" ", 0, limit)
        if cut == -1:
            cut = limit
        chunks.append(text[:cut].strip())
        text = text[cut:].strip()
    if text:
        chunks.append(text)
    return chunks


async def send_item_to_chat(chat_id: int, item: dict):
    title_raw = item["title"]
    title = html.escape(title_raw)
    if len(title) > 900:
        title = title[:900].rsplit(" ", 1)[0] + "…"

    body = (item.get("full_text") or item.get("summary") or "").strip()
    if title_raw:
        tl = title_raw.lower()
        if body.lower().startswith(tl):
            body = body[len(title_raw):].lstrip(" -—–:|")

    src_tag = "#" + re.sub(r"\W+", "_", item["source"]).strip("_")[:30]

    photo_sent = False
    if item.get("image"):
        img_bytes = await download_image(item["image"])
        if img_bytes:
            try:
                photo_file = BufferedInputFile(img_bytes, filename="photo.jpg")
                await bot.send_photo(
                    chat_id,
                    photo_file,
                    caption=f"📰 <b>{title}</b>",
                    parse_mode="HTML",
                )
                photo_sent = True
            except Exception as e:
                log.warning(f"Photo bytes send failed: {e}")

        if not photo_sent:
            try:
                await bot.send_photo(
                    chat_id,
                    item["image"],
                    caption=f"📰 <b>{title}</b>",
                    parse_mode="HTML",
                )
                photo_sent = True
            except Exception as e:
                log.warning(f"Photo URL send failed: {e}")

    if not photo_sent:
        await bot.send_message(
            chat_id,
            f"📰 <b>{title}</b>",
            parse_mode="HTML",
            disable_web_page_preview=True,
        )

    if body:
        chunks = split_text(body, limit=3400)
        for i, chunk in enumerate(chunks):
            chunk_html = html.escape(chunk)
            if len(chunk_html) > 220:
                text_msg = f"<blockquote expandable>{chunk_html}</blockquote>"
            else:
                text_msg = chunk_html
            if i == len(chunks) - 1 and src_tag:
                text_msg += f"\n\n{src_tag}"
            await bot.send_message(
                chat_id,
                text_msg,
                parse_mode="HTML",
                disable_web_page_preview=True,
            )
    elif src_tag:
        await bot.send_message(chat_id, src_tag, parse_mode="HTML")


async def prepare_item_full_text(item: dict):
    text, article_img = await fetch_article(item["link"])
    item["full_text"] = text
    if article_img and not item.get("image"):
        item["image"] = article_img
    elif article_img and not _is_good_image_url(item.get("image") or ""):
        item["image"] = article_img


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
    await message.answer("🔄 Собираю новость Калининграда...")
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
        f"⏱ Интервал: раз в {POLL_INTERVAL_MIN} мин\n"
        f"📤 За цикл: {MAX_POSTS_PER_CYCLE} новость\n"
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
