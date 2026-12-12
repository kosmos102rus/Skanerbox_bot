import asyncio
import logging
import re
import random
import os
import httpx
import json
from urllib.parse import quote
from datetime import datetime, timedelta
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter
from aiohttp import ClientTimeout
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import aiosqlite

# ================= НАСТРОЙКИ =================
BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise ValueError("❌ BOT_TOKEN не найден в переменных окружения Bothost!")

LIMIT_FREE = 10
MIN_DISCOUNT = 20
DB_NAME = "pricewatch.db"
TRIAL_DAYS = 29
# =============================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
log = logging.getLogger(__name__)

# Bot с увеличенными таймаутами
session = AiohttpSession(
    timeout=ClientTimeout(
        total=120,
        connect=30,
        sock_read=60
    )
)
bot = Bot(
    token=BOT_TOKEN,
    session=session,
    default=DefaultBotProperties(parse_mode=ParseMode.HTML)
)
dp = Dispatcher()

LINK_RE = r"https?://(www\.)?(ozon\.ru|market\.yandex\.ru|wildberries\.ru|wb\.ru)"
URL_PATTERN = re.compile(r"https?://[^\s<>\"']+")

# ================= УТИЛИТЫ =================
def parse_price(value):
    if isinstance(value, (int, float)):
        return float(value)
    if not isinstance(value, str):
        return None
    cleaned = re.sub(r"[^\d.]", "", value)
    try:
        return float(cleaned) if cleaned else None
    except ValueError:
        return None

def format_price(price: float) -> str:
    try:
        return f"{int(price):,}".replace(",", " ")
    except:
        return str(price)

def get_mp_emoji(mp: str) -> str:
    return {"Ozon": "🔵", "Яндекс Маркет": "🟡", "Wildberries": "🟣"}.get(mp, "🛒")

def get_mp_short(mp: str) -> str:
    return {"Ozon": "OZ", "Яндекс Маркет": "ЯМ", "Wildberries": "WB"}.get(mp, "MP")

async def safe_send_message(chat_id, text, **kwargs):
    """Надёжная отправка сообщения с повторами"""
    for attempt in range(3):
        try:
            return await bot.send_message(chat_id, text, **kwargs)
        except TelegramRetryAfter as e:
            log.warning(f"RetryAfter {e.retry_after} сек")
            await asyncio.sleep(e.retry_after)
        except TelegramNetworkError as e:
            log.warning(f"Network error (попытка {attempt+1}/3): {e}")
            await asyncio.sleep(3 * (attempt + 1))
        except Exception as e:
            log.error(f"Ошибка отправки: {e}")
            return None
    return None

async def safe_answer(message, text, **kwargs):
    """Надёжный ответ на сообщение"""
    for attempt in range(3):
        try:
            return await message.answer(text, **kwargs)
        except TelegramRetryAfter as e:
            log.warning(f"RetryAfter {e.retry_after} сек")
            await asyncio.sleep(e.retry_after)
        except TelegramNetworkError as e:
            log.warning(f"Network error (попытка {attempt+1}/3): {e}")
            await asyncio.sleep(3 * (attempt + 1))
        except Exception as e:
            log.error(f"Ошибка ответа: {e}")
            return None
    return None

async def safe_answer_photo(message, photo, caption, **kwargs):
    for attempt in range(3):
        try:
            return await message.answer_photo(photo, caption=caption, **kwargs)
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after)
        except TelegramNetworkError as e:
            log.warning(f"Network error photo (попытка {attempt+1}/3): {e}")
            await asyncio.sleep(3 * (attempt + 1))
        except Exception as e:
            log.error(f"Ошибка фото: {e}")
            return None
    return None

# ================= БАЗА ДАННЫХ =================
async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        await db.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            tg_id INTEGER PRIMARY KEY,
            broadcast INTEGER DEFAULT 0,
            active INTEGER DEFAULT 1,
            pro INTEGER DEFAULT 0,
            signature INTEGER DEFAULT 0,
            trial_start TEXT DEFAULT (datetime('now')),
            created_at TEXT DEFAULT (datetime('now'))
        );
        CREATE TABLE IF NOT EXISTS tracked (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            tg_id INTEGER,
            url TEXT UNIQUE,
            marketplace TEXT,
            name TEXT,
            image TEXT,
            last_price REAL,
            old_price REAL,
            discount REAL,
            target_price REAL DEFAULT 0,
            promo_code TEXT DEFAULT '',
            added_at TEXT DEFAULT (datetime('now')),
            price_history TEXT DEFAULT '[]'
        );
        CREATE TABLE IF NOT EXISTS seen_deals (url TEXT PRIMARY KEY);
        """)
        await db.commit()

async def upsert_user(tg_id: int, broadcast: int = None):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("INSERT OR IGNORE INTO users(tg_id) VALUES (?)", (tg_id,))
        if broadcast is not None:
            await db.execute("UPDATE users SET broadcast=?, active=1 WHERE tg_id=?", (broadcast, tg_id))
        await db.commit()

async def get_trial_days_left(tg_id: int) -> int:
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT trial_start FROM users WHERE tg_id=?", (tg_id,))
        row = await cur.fetchone()
        if not row:
            return TRIAL_DAYS
        start = datetime.fromisoformat(row[0])
        end = start + timedelta(days=TRIAL_DAYS)
        days_left = (end - datetime.now()).days
        return max(0, days_left)

async def count_tracked(tg_id: int) -> int:
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT COUNT(*) FROM tracked WHERE tg_id=?", (tg_id,))
        return (await cur.fetchone())[0]

async def add_tracked(tg_id, p: dict, target_price: float = 0, promo_code: str = ''):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute(
            "INSERT OR IGNORE INTO tracked (tg_id,url,marketplace,name,image,last_price,old_price,discount,target_price,promo_code,added_at,price_history) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,datetime('now'),'[]')",
            (tg_id, p["url"], p["marketplace"], p["name"], p.get("image"),
             p["price"], p.get("old_price", p["price"]), p.get("discount", 0),
             target_price, promo_code))
        await db.commit()
        cur2 = await db.execute("SELECT id FROM tracked WHERE tg_id=? AND url=?", (tg_id, p["url"]))
        row = await cur2.fetchone()
        return row[0] if row else None

async def get_tracked_all():
    async with aiosqlite.connect(DB_NAME) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM tracked")
        return [dict(r) for r in await cur.fetchall()]

async def get_tracked_by_id(tracked_id: int):
    async with aiosqlite.connect(DB_NAME) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM tracked WHERE id=?", (tracked_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

async def update_price(tracked_id: int, price: float, old_price: float, discount: float):
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT price_history FROM tracked WHERE id=?", (tracked_id,))
        row = await cur.fetchone()
        history = json.loads(row[0]) if row and row[0] else []
        history.append({"price": price, "date": datetime.now().isoformat()})
        history = history[-10:]
        await db.execute(
            "UPDATE tracked SET last_price=?, old_price=?, discount=?, price_history=? WHERE id=?",
            (price, old_price, discount, json.dumps(history), tracked_id))
        await db.commit()

async def delete_tracked(tg_id: int, tracked_id: int):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("DELETE FROM tracked WHERE id=? AND tg_id=?", (tracked_id, tg_id))
        await db.commit()

async def get_broadcast_users():
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT tg_id FROM users WHERE broadcast=1 AND active=1")
        return [r[0] for r in await cur.fetchall()]

async def is_deal_seen(url: str) -> bool:
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT 1 FROM seen_deals WHERE url=?", (url,))
        return await cur.fetchone() is not None

async def mark_deal_seen(url: str):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("INSERT OR IGNORE INTO seen_deals(url) VALUES (?)", (url,))
        await db.commit()

async def update_signature(tg_id: int, signature: int):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("UPDATE users SET signature=? WHERE tg_id=?", (signature, tg_id))
        await db.commit()

async def get_user_signature(tg_id: int) -> int:
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT signature FROM users WHERE tg_id=?", (tg_id,))
        row = await cur.fetchone()
        return row[0] if row else 0

# ================= ПАРСЕРЫ =================
UA_POOL = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; SM-G991B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Mobile Safari/537.36",
]

class OzonParser:
    BASE_API = "https://api.ozon.ru/composer-api.bx/page/json/v2"
    def __init__(self):
        self.client = httpx.AsyncClient(
            headers={"User-Agent": random.choice(UA_POOL), "Accept": "application/json", "Referer": "https://www.ozon.ru/"},
            follow_redirects=True, timeout=20.0)

    async def resolve(self, url: str) -> str:
        if "/t/" not in url:
            return url
        try:
            r = await self.client.get(url, follow_redirects=False)
            if r.status_code in (301, 302, 303, 307, 308):
                return r.headers.get("location", url)
            return str(r.url)
        except Exception:
            return url

    async def get_product(self, url: str):
        full = await self.resolve(url)
        m = re.search(r"product/([^/]+?)-(\d{6,})", full) or re.search(r"product/(\d{6,})", full)
        if not m:
            return None
        slug, pid = (m.group(1), m.group(2)) if m.lastindex == 2 else ("", m.group(1))
        path = f"/product/{slug}-{pid}/" if slug else f"/product/{pid}/"
        try:
            r = await self.client.get(f"{self.BASE_API}?url={quote(path, safe='')}")
            if r.status_code != 200:
                log.warning(f"Ozon HTTP {r.status_code}")
                return None
            data = r.json()
        except Exception as e:
            log.error(f"Ozon ошибка: {e}")
            return None

        found = {}
        def walk(obj):
            if found.get("price") and found.get("name"):
                return
            if isinstance(obj, dict):
                price = None
                for k in ("price", "finalPrice", "cardPrice"):
                    v = obj.get(k)
                    if isinstance(v, dict):
                        v = v.get("value")
                    price = parse_price(v)
                    if price:
                        break
                old = parse_price(obj.get("originalPrice") or obj.get("oldPrice"))
                name = obj.get("title") or obj.get("name")
                if price and isinstance(name, str) and len(name) > 5 and "name" not in found:
                    found.update({"price": price, "old_price": old or price, "name": name, "image": obj.get("image")})
                for v in obj.values():
                    walk(v)
            elif isinstance(obj, list):
                for v in obj:
                    walk(v)

        for v in data.get("widgetStates", {}).values():
            try:
                walk(json.loads(v))
            except Exception:
                walk(v)
        walk(data)

        if "price" not in found:
            return None
        d = found
        disc = round((d["old_price"] - d["price"]) / d["old_price"] * 100, 1) if d["old_price"] > d["price"] else 0
        return {"name": d["name"], "price": d["price"], "old_price": d["old_price"],
                "discount": disc, "image": d.get("image"), "url": full, "marketplace": "Ozon"}

    async def close(self):
        await self.client.aclose()


class YandexMarketParser:
    def __init__(self):
        self.client = httpx.AsyncClient(
            headers={"User-Agent": random.choice(UA_POOL), "Accept": "text/html", "Referer": "https://market.yandex.ru/"},
            follow_redirects=True, timeout=20.0)

    async def get_product(self, url: str):
        m = re.search(r"(\d{6,})", url)
        if not m:
            return None
        try:
            r = await self.client.get(f"https://market.yandex.ru/product--_/{m.group(1)}")
            if r.status_code != 200:
                log.warning(f"ЯМ HTTP {r.status_code}")
                return None
            html = r.text
        except Exception as e:
            log.error(f"ЯМ ошибка: {e}")
            return None

        name = price = old = None
        t = re.search(r'<meta property="og:title" content="([^"]+)"', html)
        if t:
            name = t.group(1)
        p = re.search(r'"price"\s*:\s*"?(\d+)', html)
        if p:
            price = float(p.group(1))
        o = re.search(r'"originalPrice"\s*:\s*"?(\d+)', html)
        if o:
            old = float(o.group(1))
        if not price:
            return None
        old = old or price
        disc = round((old - price) / old * 100, 1) if old > price else 0
        return {"name": name or "Товар ЯМ", "price": price, "old_price": old,
                "discount": disc, "image": None, "url": url.split("?")[0], "marketplace": "Яндекс Маркет"}

    async def close(self):
        await self.client.aclose()


class WBParser:
    CARD_API = "https://card.wb.ru/cards/v1/detail?appType=1&curr=rub&dest=-1257786&spp=30&nm={nm}"

    def __init__(self):
        self.client = httpx.AsyncClient(
            headers={"User-Agent": random.choice(UA_POOL), "Accept": "application/json",
                     "Referer": "https://www.wildberries.ru/", "Origin": "https://www.wildberries.ru"},
            follow_redirects=True, timeout=20.0)

    @staticmethod
    def extract_nm(url: str):
        m = re.search(r"/catalog/(\d{6,})", url)
        if m:
            return m.group(1)
        m = re.search(r"/product/(\d{6,})", url)
        if m:
            return m.group(1)
        m = re.search(r"/p/(\d{6,})", url)
        if m:
            return m.group(1)
        m = re.search(r"[?&]nm=(\d{6,})", url)
        if m:
            return m.group(1)
        m = re.search(r"[?&]id=(\d{6,})", url)
        if m:
            return m.group(1)
        m = re.search(r"(\d{9,})", url)
        return m.group(1) if m else None

    async def get_product(self, url: str):
        nm = self.extract_nm(url)
        if not nm:
            log.warning(f"WB: не найден артикул в {url}")
            return None
        log.info(f"WB: парсим артикул {nm}")
        try:
            r = await self.client.get(self.CARD_API.format(nm=nm))
            log.info(f"WB: статус {r.status_code}")
            if r.status_code != 200:
                log.warning(f"WB: HTTP {r.status_code}")
                return None
            cards = r.json().get("data", {}).get("products") or []
            if not cards:
                log.warning(f"WB: карточки пусты")
                return None
            card = cards[0]
        except Exception as e:
            log.error(f"WB ошибка: {e}")
            return None

        name = card.get("name")
        brand = card.get("brand", "")
        price = old = None
        for s in card.get("sizes", []):
            p = s.get("price") or {}
            prod = parse_price(p.get("product") or p.get("total"))
            basic = parse_price(p.get("basic"))
            if prod is not None:
                if price is None or prod < price:
                    price, old = prod, basic or old
        if price is None:
            sale = card.get("salePriceU")
            full = card.get("priceU")
            if sale:
                price = int(sale) / 100.0
                old = (int(full) / 100.0) if full else price
        if not price:
            log.warning(f"WB: цена не найдена")
            return None
        old = old or price
        disc = round((old - price) / old * 100, 1) if old > price else 0
        image = None
        photos = card.get("photos") or []
        if photos and isinstance(photos[0], dict):
            img = photos[0].get("url") or photos[0].get("big") or photos[0].get("cbig")
            if img:
                image = img if img.startswith("http") else "https:" + img
        log.info(f"WB: успешно - {name[:40] if name else 'N/A'} цена {price}")
        return {"name": f"{brand} {name}".strip() if brand else name,
                "price": price, "old_price": old, "discount": disc,
                "image": image,
                "url": f"https://www.wildberries.ru/catalog/{nm}/detail.aspx",
                "marketplace": "Wildberries"}

    async def close(self):
        await self.client.aclose()


async def parse_any(url: str):
    if "ozon.ru" in url:
        p = OzonParser()
        try:
            return await p.get_product(url)
        finally:
            await p.close()
    if "yandex" in url:
        p = YandexMarketParser()
        try:
            return await p.get_product(url)
        finally:
            await p.close()
    if "wildberries" in url or "wb.ru" in url:
        p = WBParser()
        try:
            return await p.get_product(url)
        finally:
            await p.close()
    return None

# ================= КЛАВИАТУРЫ =================
def main_keyboard():
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="➕ Отследить товар", callback_data="hint_track"),
            InlineKeyboardButton(text="💡 Предложить скидку", callback_data="suggest_deal"),
        ],
        [
            InlineKeyboardButton(text="📋 Мои товары", callback_data="my_products"),
            InlineKeyboardButton(text="🎁 Увеличить лимит", callback_data="premium"),
        ],
        [
            InlineKeyboardButton(text="🔍 Поиск по ключевым словам", callback_data="keyword_search"),
        ],
    ])

def product_keyboard(url: str, tracked_id: int):
    mp_name = "магазин"
    if "ozon" in url:
        mp_name = "Ozon"
    elif "yandex" in url:
        mp_name = "Яндекс Маркет"
    elif "wildberries" in url or "wb.ru" in url:
        mp_name = "Wildberries"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"🛒 Открыть на {mp_name}", url=url)],
        [InlineKeyboardButton(text="➕ В список отслеживания", callback_data=f"track_{tracked_id}")],
    ])

def my_products_keyboard(items: list):
    kb = []
    for it in items:
        kb.append([
            InlineKeyboardButton(text=f"🗑 Удалить: {it['name'][:20]}", callback_data=f"del_{it['id']}"),
            InlineKeyboardButton(text="📤 Поделиться", callback_data=f"share_{it['id']}"),
        ])
    kb.append([InlineKeyboardButton(text="◀️ Назад", callback_data="back_to_menu")])
    return InlineKeyboardMarkup(inline_keyboard=kb)

# ================= ХЕНДЛЕРЫ =================

@dp.message(CommandStart())
async def cmd_start(m: Message):
    await upsert_user(m.from_user.id, broadcast=1)
    trial_days = await get_trial_days_left(m.from_user.id)
    await safe_answer(m,
        f"👋 <b>Добро пожаловать в Коробку Скидок!</b>\n\n"
        f"🎁 <b>Бесплатный период:</b> {trial_days} дн.\n\n"
        f"Я отслеживаю цены на <b>Ozon, Яндекс Маркет и Wildberries</b>.\n\n"
        f"📎 <b>Как добавить товар:</b>\n"
        f"Отправьте ссылку на товар (можно с целевой ценой через пробел):\n"
        f"<code>https://... 15000</code>\n\n"
        f"Для Яндекс Маркета можно добавить промокод:\n"
        f"<code>https://... PROMO500 15000</code>\n\n"
        f"🔔 Я сам присылаю горячие скидки раз в несколько часов!",
        reply_markup=main_keyboard())

@dp.callback_query(F.data == "back_to_menu")
async def cb_back(c: CallbackQuery):
    await safe_answer(c.message, "🏠 Главное меню:", reply_markup=main_keyboard())

@dp.callback_query(F.data == "hint_track")
async def cb_hint_track(c: CallbackQuery):
    await safe_answer(c.message,
        "📎 <b>Как добавить товар:</b>\n\n"
        "1. Откройте Ozon / Яндекс Маркет / WB\n"
        "2. Найдите нужный товар\n"
        "3. Нажмите «Поделиться» → Telegram → этот бот\n\n"
        "💡 <b>Совет:</b> можете указать желаемую цену через пробел:\n"
        "<code>ссылка 15000</code>\n\n"
        "Я напишу, когда цена упадёт до указанной суммы!",
        reply_markup=main_keyboard())

@dp.callback_query(F.data == "suggest_deal")
async def cb_suggest_deal(c: CallbackQuery):
    sig = await get_user_signature(c.from_user.id)
    sig_text = "ВКЛ" if sig else "ВЫКЛ"
    await safe_answer(c.message,
        "💡 <b>Предложить скидку</b>\n\n"
        "Нашли крутую скидку? Отправьте:\n"
        "• Ссылку на товар\n"
        "• Промокод (если есть)\n"
        "• Размер скидки\n\n"
        "Мы проверим и добавим в рассылку!\n\n"
        f"👤 <b>Добавить подпись:</b> {sig_text}",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=f"👤 Переключить подпись ({sig_text})", callback_data="toggle_signature")],
            [InlineKeyboardButton(text="◀️ Назад", callback_data="back_to_menu")],
        ]))

@dp.callback_query(F.data == "toggle_signature")
async def cb_toggle_signature(c: CallbackQuery):
    current = await get_user_signature(c.from_user.id)
    new_val = 0 if current else 1
    await update_signature(c.from_user.id, new_val)
    status = "ВКЛ" if new_val else "ВЫКЛ"
    await safe_answer(c.message, f"👤 Подпись автора: {status}")

@dp.callback_query(F.data == "premium")
async def cb_premium(c: CallbackQuery):
    trial_days = await get_trial_days_left(c.from_user.id)
    await safe_answer(c.message,
        f"🎁 <b>PRO-версия Коробки Скидок</b>\n\n"
        f"⏳ У вас осталось {trial_days} дн. бесплатного периода\n\n"
        f"<b>PRO даёт:</b>\n"
        f"✅ Безлимит отслеживаемых товаров\n"
        f"✅ Мгновенные уведомления\n"
        f"✅ История цен с графиками\n"
        f"✅ Сравнение цен на разных площадках\n"
        f"✅ Приоритетная поддержка\n\n"
        f"💰 <b>149 ₽/мес</b> (или 990 ₽/год)\n\n"
        f"Функция скоро будет доступна!",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="◀️ Назад", callback_data="back_to_menu")],
        ]))

@dp.callback_query(F.data == "keyword_search")
async def cb_keyword_search(c: CallbackQuery):
    await safe_answer(c.message,
        "🔍 <b>Поиск скидок по ключевым словам</b>\n\n"
        "Напишите мне слово (например, <code>наушники</code>), и я найду все актуальные скидки по этому запросу!\n\n"
        "Функция в разработке — скоро будет доступна.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="◀️ Назад", callback_data="back_to_menu")],
        ]))

@dp.callback_query(F.data == "my_products")
async def cb_my_products(c: CallbackQuery):
    items = await get_tracked_all()
    my_items = [i for i in items if i['tg_id'] == c.from_user.id]
    trial_days = await get_trial_days_left(c.from_user.id)

    if not my_items:
        return await safe_answer(c.message,
            f"📋 <b>Ваши товары пусты</b>\n\n"
            f"⏳ Бесплатный период: {trial_days} дн.\n\n"
            f"Отправьте ссылку на товар через «Поделиться» из приложения магазина.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="◀️ Назад", callback_data="back_to_menu")],
            ]))

    txt = f"📋 <b>Ваши товары ({len(my_items)}/{LIMIT_FREE}):</b>\n\n"
    txt += f"⏳ <b>Бесплатный период:</b> осталось {trial_days} дн.\n\n"

    for idx, it in enumerate(my_items, 1):
        mp_short = get_mp_short(it['marketplace'])
        txt += f"{idx}. [{mp_short}] {it['name'][:50]} — {format_price(it['last_price'])} ₽"
        if it.get('target_price') and it['target_price'] > 0:
            txt += f" (цель: {format_price(it['target_price'])} ₽)"
        txt += "\n"

    await safe_answer(c.message, txt, reply_markup=my_products_keyboard(my_items))

@dp.callback_query(F.data.startswith("del_"))
async def cb_del(c: CallbackQuery):
    tracked_id = int(c.data.split("_")[1])
    await delete_tracked(c.from_user.id, tracked_id)
    await safe_answer(c.message, "🗑 Товар удалён из списка отслеживания.")

@dp.callback_query(F.data.startswith("share_"))
async def cb_share(c: CallbackQuery):
    tracked_id = int(c.data.split("_")[1])
    item = await get_tracked_by_id(tracked_id)
    if not item:
        return await safe_answer(c.message, "❌ Товар не найден")

    signature = await get_user_signature(c.from_user.id)

    share_text = f"🔥 Нашёл крутую скидку!\n\n"
    share_text += f"📦 {item['name']}\n"
    share_text += f"💰 {format_price(item['last_price'])} ₽ (было {format_price(item['old_price'])} ₽)\n"
    share_text += f"📉 Скидка: -{item['discount']}%\n"
    share_text += f"🔗 {item['url']}\n"

    if signature:
        share_text += f"\n👤 Найдено через бота"

    await safe_answer(c.message,
        f"📤 <b>Текст для шаринга:</b>\n\n<code>{share_text}</code>\n\n"
        f"Скопируйте и отправьте друзьям!",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="◀️ Назад", callback_data="back_to_menu")],
        ]))

@dp.callback_query(F.data.startswith("track_"))
async def cb_track_confirm(c: CallbackQuery):
    await safe_answer(c.message, "✅ Товар уже в списке отслеживания! Я напишу, когда цена упадёт.")

@dp.message(F.text.regexp(LINK_RE))
async def handle_link(m: Message):
    match = URL_PATTERN.search(m.text)
    if not match:
        return

    full_text = m.text.strip()
    url = match.group(0).split("?")[0].rstrip("/")

    remaining = full_text.replace(match.group(0), "").strip()
    parts = remaining.split()

    target_price = 0
    promo_code = ""

    for part in parts:
        if part.replace('.', '').isdigit():
            target_price = float(part)
        elif re.search(r'[A-ZА-Я]', part.upper()):
            promo_code = part

    await safe_answer(m, "⏳ <b>Анализирую товар...</b>\n\nПроверяю актуальную цену и наличие.")

    product = await parse_any(url)
    if not product:
        return await safe_answer(m,
            "⚠️ <b>Не удалось получить данные</b>\n\n"
            "Возможные причины:\n"
            "• Маркетплейс временно заблокировал запрос\n"
            "• Ссылка устарела или битая\n\n"
            "Попробуйте отправить ссылку ещё раз через 5-10 минут.")

    if await count_tracked(m.from_user.id) >= LIMIT_FREE:
        return await safe_answer(m,
            f"🚫 <b>Достигнут лимит бесплатной версии</b>\n\n"
            f"Вы отслеживаете {LIMIT_FREE} товаров. Оформите PRO для безлимита.")

    tracked_id = await add_tracked(m.from_user.id, product, target_price, promo_code)

    mp_emoji = get_mp_emoji(product['marketplace'])
    savings = product['old_price'] - product['price']

    caption = f"{mp_emoji} <b>СНИЖЕНИЕ ЦЕНЫ -{product['discount']}% на {product['marketplace']}</b>\n\n"
    caption += f"📦 <b>{product['name']}</b>\n\n"
    caption += f"💸 Было: <s>{format_price(product['old_price'])} ₽</s>\n"
    caption += f"💰 Сейчас: <b>{format_price(product['price'])} ₽</b>\n"
    caption += f"📉 Ваша экономия: <b>{format_price(savings)} ₽</b>\n"

    if promo_code:
        caption += f"🎟 Промокод: <code>{promo_code}</code>\n"
    if target_price > 0:
        caption += f"🎯 Целевая цена: {format_price(target_price)} ₽\n"

    caption += f"\n✅ <b>Товар добавлен в список отслеживания!</b>\n"
    caption += f"Я напишу вам, когда цена упадёт"
    if target_price > 0:
        caption += f" до {format_price(target_price)} ₽"
    caption += "."

    kb = product_keyboard(product['url'], tracked_id)

    try:
        if product.get('image'):
            await safe_answer_photo(m, product['image'], caption, reply_markup=kb)
        else:
            await safe_answer(m, caption, reply_markup=kb)
    except Exception as e:
        log.error(f"Ошибка отправки карточки: {e}")
        await safe_answer(m, caption, reply_markup=kb)

# Тестовый хендлер - отвечает на любое сообщение
@dp.message()
async def echo_all(message: Message):
    """Отвечает на любое сообщение - для проверки работы бота"""
    await safe_answer(message, "🤖 Бот работает! Отправьте мне ссылку на товар с Ozon, WB или Яндекс Маркета.")
    log.info(f"Получено сообщение от {message.from_user.id}: {message.text}")

# ================= ФОНОВЫЕ ЗАДАЧИ =================
async def job_check_tracked():
    log.info("🔄 Проверка отслеживаемых товаров...")
    for item in await get_tracked_all():
        try:
            p = await parse_any(item["url"])
            if not p or p["price"] is None:
                continue

            target = item.get('target_price', 0) or 0
            should_notify = False

            if p["price"] < item["last_price"]:
                should_notify = True
            elif target > 0 and p["price"] <= target and item["last_price"] > target:
                should_notify = True

            if should_notify:
                drop = item["last_price"] - p["price"]
                await update_price(item["id"], p["price"], max(p["old_price"], item["old_price"]), p["discount"])
                try:
                    msg = f"📉 <b>ЦЕНА УПАЛА!</b>\n\n"
                    msg += f"📦 {item['name'][:60]}\n"
                    msg += f"🔗 {item['marketplace']}\n\n"
                    msg += f"Было: <s>{format_price(item['last_price'])} ₽</s>\n"
                    msg += f"Стало: <b>{format_price(p['price'])} ₽</b>\n"
                    msg += f"💸 Вы экономите: <b>{format_price(drop)} ₽</b>\n"
                    if item.get('promo_code'):
                        msg += f"🎟 Промокод: <code>{item['promo_code']}</code>\n"
                    msg += f"\n👉 {item['url']}"
                    await safe_send_message(item["tg_id"], msg)
                except Exception as e:
                    log.error(f"Ошибка уведомления: {e}")
            else:
                await update_price(item["id"], p["price"], p["old_price"], p["discount"])

            await asyncio.sleep(random.uniform(2, 5))
        except Exception as e:
            log.error(f"Ошибка проверки {item['id']}: {e}")

# ================= ЗАПУСК С АВТОПЕРЕЗАПУСКОМ =================
async def run_polling_with_retry():
    """Бесконечный polling с автоперезапуском при ошибках"""
    while True:
        try:
            log.info("🚀 Запуск polling...")
            await dp.start_polling(
                bot,
                skip_updates=True,
                timeout=60,
                allowed_updates=["message", "callback_query"],
            )
        except TelegramNetworkError as e:
            log.error(f"❌ Сетевая ошибка polling: {e}. Перезапуск через 10 сек...")
            await asyncio.sleep(10)
        except TelegramRetryAfter as e:
            log.warning(f"⏳ Telegram просит подождать {e.retry_after} сек")
            await asyncio.sleep(e.retry_after)
        except Exception as e:
            log.error(f"❌ Неожиданная ошибка polling: {e}. Перезапуск через 15 сек...")
            await asyncio.sleep(15)
        finally:
            log.info("🔄 Polling остановлен, перезапускаем...")

async def main():
    await init_db()
    log.info("⏳ Ожидание инициализации сети (10 сек)...")
    await asyncio.sleep(10)
    
    sched = AsyncIOScheduler()
    sched.add_job(job_check_tracked, "interval", hours=3)
    sched.start()
    
    log.info("✅ Бот запущен! Запускаем polling с автоперезапуском...")
    await run_polling_with_retry()

if __name__ == "__main__":
    asyncio.run(main())
