import asyncio
import logging
import re
import random
import os
import httpx
import json
from urllib.parse import quote
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, InlineKeyboardMarkup, InlineKeyboardButton
from apscheduler.schedulers.asyncio import AsyncIOScheduler
import aiosqlite

# ================= НАСТРОЙКИ =================
BOT_TOKEN = os.getenv("BOT_TOKEN")

if not BOT_TOKEN:
    raise ValueError("❌ BOT_TOKEN не найден! Добавьте его в переменные окружения Bothost.")

LIMIT_FREE = 10
MIN_DISCOUNT = 20
DB_NAME = "pricewatch.db"
# =============================================

logging.basicConfig(level=logging.INFO)
bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
LINK_RE = r"https?://(www\.)?(ozon\.ru|market\.yandex\.ru|wildberries\.ru|wb\.ru)"
URL_PATTERN = re.compile(r"https?://[^\s<>\"']+")

# ================= БАЗА ДАННЫХ =================
async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        await db.executescript("""
        CREATE TABLE IF NOT EXISTS users (tg_id INTEGER PRIMARY KEY, broadcast INTEGER DEFAULT 0, active INTEGER DEFAULT 1);
        CREATE TABLE IF NOT EXISTS tracked (id INTEGER PRIMARY KEY AUTOINCREMENT, tg_id INTEGER, url TEXT UNIQUE, marketplace TEXT, name TEXT, image TEXT, last_price REAL, old_price REAL, discount REAL);
        CREATE TABLE IF NOT EXISTS seen_deals (url TEXT PRIMARY KEY);
        """)
        await db.commit()

async def upsert_user(tg_id: int, broadcast: int = None):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("INSERT OR IGNORE INTO users(tg_id) VALUES (?)", (tg_id,))
        if broadcast is not None:
            await db.execute("UPDATE users SET broadcast=?, active=1 WHERE tg_id=?", (broadcast, tg_id))
        await db.commit()

async def count_tracked(tg_id: int) -> int:
    async with aiosqlite.connect(DB_NAME) as db:
        cur = await db.execute("SELECT COUNT(*) FROM tracked WHERE tg_id=?", (tg_id,))
        return (await cur.fetchone())[0]

async def add_tracked(tg_id, p: dict):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("INSERT OR IGNORE INTO tracked (tg_id,url,marketplace,name,image,last_price,old_price,discount) VALUES (?,?,?,?,?,?,?,?)",
            (tg_id, p["url"], p["marketplace"], p["name"], p.get("image"), p["price"], p.get("old_price", p["price"]), p.get("discount", 0)))
        await db.commit()

async def get_tracked_all():
    async with aiosqlite.connect(DB_NAME) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM tracked")
        return [dict(r) for r in await cur.fetchall()]

async def update_price(tracked_id: int, price: float, old_price: float, discount: float):
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("UPDATE tracked SET last_price=?, old_price=?, discount=? WHERE id=?", (price, old_price, discount, tracked_id))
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

# ================= ПАРСЕРЫ =================
UA_POOL = [
    "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Mobile Safari/537.36",
    "Mozilla/5.0 (Linux; Android 12; SM-G991B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Mobile Safari/537.36",
]

def parse_price(value):
    if isinstance(value, (int, float)): return float(value)
    if not isinstance(value, str): return None
    cleaned = re.sub(r"[^\d.]", "", value)
    try: return float(cleaned) if cleaned else None
    except ValueError: return None

class OzonParser:
    BASE_API = "https://api.ozon.ru/composer-api.bx/page/json/v2"
    def __init__(self):
        self.client = httpx.AsyncClient(headers={"User-Agent": random.choice(UA_POOL), "Accept": "application/json", "Referer": "https://www.ozon.ru/"}, follow_redirects=True, timeout=15.0)
    async def resolve(self, url: str) -> str:
        if "/t/" not in url: return url
        try:
            r = await self.client.get(url, follow_redirects=False)
            if r.status_code in (301, 302, 303, 307, 308): return r.headers.get("location", url)
            return str(r.url)
        except Exception: return url
    async def get_product(self, url: str):
        full = await self.resolve(url)
        m = re.search(r"product/([^/]+?)-(\d{6,})", full) or re.search(r"product/(\d{6,})", full)
        if not m: return None
        slug, pid = (m.group(1), m.group(2)) if m.lastindex == 2 else ("", m.group(1))
        path = f"/product/{slug}-{pid}/" if slug else f"/product/{pid}/"
        try:
            r = await self.client.get(f"{self.BASE_API}?url={quote(path, safe='')}")
            if r.status_code != 200: return None
            data = r.json()
        except Exception: return None
        found = {}
        def walk(obj):
            if found.get("price") and found.get("name"): return
            if isinstance(obj, dict):
                price = None
                for k in ("price", "finalPrice", "cardPrice"):
                    v = obj.get(k)
                    if isinstance(v, dict): v = v.get("value")
                    price = parse_price(v)
                    if price: break
                old = parse_price(obj.get("originalPrice") or obj.get("oldPrice"))
                name = obj.get("title") or obj.get("name")
                if price and isinstance(name, str) and len(name) > 5 and "name" not in found:
                    found.update({"price": price, "old_price": old or price, "name": name, "image": obj.get("image")})
                for v in obj.values(): walk(v)
            elif isinstance(obj, list):
                for v in obj: walk(v)
        for v in data.get("widgetStates", {}).values():
            try: walk(json.loads(v))
            except Exception: walk(v)
        walk(data)
        if "price" not in found: return None
        d = found
        disc = round((d["old_price"] - d["price"]) / d["old_price"] * 100, 1) if d["old_price"] > d["price"] else 0
        return {"name": d["name"], "price": d["price"], "old_price": d["old_price"], "discount": disc, "image": d.get("image"), "url": full, "marketplace": "Ozon"}
    async def close(self): await self.client.aclose()

class YandexMarketParser:
    def __init__(self):
        self.client = httpx.AsyncClient(headers={"User-Agent": random.choice(UA_POOL), "Accept": "text/html", "Referer": "https://market.yandex.ru/"}, follow_redirects=True, timeout=15.0)
    async def get_product(self, url: str):
        m = re.search(r"(\d{6,})", url)
        if not m: return None
        try:
            r = await self.client.get(f"https://market.yandex.ru/product--_/{m.group(1)}")
            if r.status_code != 200: return None
            html = r.text
        except Exception: return None
        name = price = old = None
        t = re.search(r'<meta property="og:title" content="([^"]+)"', html)
        if t: name = t.group(1)
        p = re.search(r'"price"\s*:\s*"?(\d+)', html)
        if p: price = float(p.group(1))
        o = re.search(r'"originalPrice"\s*:\s*"?(\d+)', html)
        if o: old = float(o.group(1))
        if not price: return None
        old = old or price
        disc = round((old - price) / old * 100, 1) if old > price else 0
        return {"name": name or "Товар ЯМ", "price": price, "old_price": old, "discount": disc, "image": None, "url": url.split("?")[0], "marketplace": "Яндекс Маркет"}
    async def close(self): await self.client.aclose()

class WBParser:
    CARD_API = "https://card.wb.ru/cards/v2/detail?appType=1&curr=rub&dest=-1257786&nm={nm}"
    def __init__(self):
        self.client = httpx.AsyncClient(headers={"User-Agent": random.choice(UA_POOL), "Accept": "application/json", "Referer": "https://www.wildberries.ru/"}, follow_redirects=True, timeout=15.0)
    @staticmethod
    def extract_nm(url: str):
        m = re.search(r"/(?:catalog|product|p)/(\d{6,})", url)
        if m: return m.group(1)
        m = re.search(r"[?&]nm=(\d{6,})", url)
        if m: return m.group(1)
        m = re.search(r"(\d{6,})", url)
        return m.group(1) if m else None
    async def get_product(self, url: str):
        nm = self.extract_nm(url)
        if not nm: return None
        try:
            r = await self.client.get(self.CARD_API.format(nm=nm))
            if r.status_code != 200: return None
            cards = r.json().get("data", {}).get("products") or []
            if not cards: return None
            card = cards[0]
        except Exception: return None
        name = card.get("name")
        brand = card.get("brand", "")
        price = old = None
        for s in card.get("sizes", []):
            p = s.get("price") or {}
            prod = parse_price(p.get("product") or p.get("total"))
            basic = parse_price(p.get("basic"))
            if prod is not None:
                if price is None or prod < price: price, old = prod, basic or old
        if not price: return None
        old = old or price
        disc = round((old - price) / old * 100, 1) if old > price else 0
        return {"name": f"{brand} {name}".strip() if brand else name, "price": price, "old_price": old, "discount": disc, "image": None, "url": f"https://www.wildberries.ru/catalog/{nm}/detail.aspx", "marketplace": "Wildberries"}
    async def close(self): await self.client.aclose()

async def parse_any(url: str):
    if "ozon.ru" in url:
        p = OzonParser()
        try: return await p.get_product(url)
        finally: await p.close()
    if "yandex" in url:
        p = YandexMarketParser()
        try: return await p.get_product(url)
        finally: await p.close()
    if "wildberries" in url or "wb.ru" in url:
        p = WBParser()
        try: return await p.get_product(url)
        finally: await p.close()
    return None

# ================= БОТ (AIОGRAM) =================
def main_kb():
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📋 Мои товары", callback_data="my_products")],
        [InlineKeyboardButton(text="🔔 Рассылка скидок ВКЛ", callback_data="broadcast_off")],
    ])

@dp.message(CommandStart())
async def cmd_start(m: Message):
    await upsert_user(m.from_user.id, broadcast=1)
    await m.answer("👋 Привет! Я слежу за ценами на Ozon, Яндекс Маркете и WB.\n\n📎 Нажми «Поделиться» в приложении маркетплейса и отправь ссылку мне. Я буду следить за ценой!", reply_markup=main_kb())

@dp.callback_query(F.data == "broadcast_off")
async def cb_boff(c):
    await upsert_user(c.from_user.id, broadcast=0)
    await c.message.edit_text("🔕 Рассылка выключена.", reply_markup=InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🔔 Включить рассылку", callback_data="broadcast_on")]]))

@dp.callback_query(F.data == "broadcast_on")
async def cb_bon(c):
    await upsert_user(c.from_user.id, broadcast=1)
    await c.message.edit_text("🔔 Рассылка включена!", reply_markup=main_kb())

@dp.callback_query(F.data == "my_products")
async def cb_my(c):
    items = await get_tracked_all()
    my_items = [i for i in items if i['tg_id'] == c.from_user.id]
    if not my_items: return await c.message.answer("📋 Пока пусто.")
    txt = "📋 <b>Ваши товары:</b>\n"
    for it in my_items: txt += f"\n{it['id']}. {it['name'][:50]} - {it['last_price']:.0f} ₽"
    await c.message.answer(txt, parse_mode="HTML")

@dp.message(F.text.regexp(LINK_RE))
async def handle_link(m: Message):
    match = URL_PATTERN.search(m.text)
    if not match: return
    url = match.group(0).split("?")[0].rstrip("/")
    await m.answer("⏳ Проверяю товар...")
    product = await parse_any(url)
    if not product: return await m.answer("⚠️ Не удалось получить цену. Попробуй позже.")
    if await count_tracked(m.from_user.id) >= LIMIT_FREE: return await m.answer(f"🚫 Лимит {LIMIT_FREE} товаров.")
    await add_tracked(m.from_user.id, product)
    cap = f"🔥 <b>Скидка -{product['discount']}%</b> на {product['marketplace']}\n\n<b>{product['name']}</b>\n\n💰 Было: <s>{product['old_price']:.0f} ₽</s>\n💰 Стало: <b>{product['price']:.0f} ₽</b>\n\n✅ Беру на отслеживание!"
    await m.answer(cap, parse_mode="HTML")

# ================= ФОНОВЫЕ ЗАДАЧИ =================
async def job_check_tracked():
    logging.info("🔄 Проверка цен...")
    for item in await get_tracked_all():
        try:
            p = await parse_any(item["url"])
            if not p or p["price"] is None: continue
            if p["price"] < item["last_price"]:
                drop = item["last_price"] - p["price"]
                await update_price(item["id"], p["price"], max(p["old_price"], item["old_price"]), p["discount"])
                try: await bot.send_message(item["tg_id"], f"📉 <b>Цена упала!</b>\n\n<b>{item['name']}</b>\nБыло: <s>{item['last_price']:.0f} ₽</s>\nСтало: <b>{p['price']:.0f} ₽</b> (−{drop:.0f} ₽)\n\n🔗 {item['url']}", parse_mode="HTML")
                except Exception: pass
            else: await update_price(item["id"], p["price"], p["old_price"], p["discount"])
            await asyncio.sleep(random.uniform(2, 5))
        except Exception as e: logging.error(f"Ошибка {item['id']}: {e}")

# ================= ЗАПУСК =================
async def main():
    await init_db()
    sched = AsyncIOScheduler()
    sched.add_job(job_check_tracked, "interval", hours=3)
    sched.start()
    logging.info("✅ Бот запущен и работает на хостинге!")
    await dp.start_polling(bot)

if __name__ == "__main__":
    asyncio.run(main())
