import asyncio
import base64
from datetime import datetime
import json
import logging
import os
import random
import re
import io
from vk_bridge 
import vk_longpoll_loop, post_to_vk_wall

import aiohttp
import asyncpg
from aiogram import Bot, Dispatcher, types, F, BaseMiddleware
from aiogram.filters import Command
from aiogram.types import (
    ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardMarkup, InlineKeyboardButton, WebAppInfo,
)
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
logger = logging.getLogger("garage_bot")


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Переменная окружения {name} не задана")
    return value


TOKEN = _required_env("TOKEN")
ADMIN_ID = int(_required_env("ADMIN_ID"))
DATABASE_URL = _required_env("DATABASE_URL")

# URL мини-аппа с каталогом (index.html на Cloudflare Pages)
CATALOG_URL = os.getenv("CATALOG_URL", "")

# Канал для публикации отзывов, например @garage_auto_shop (бот должен быть админом канала)
REVIEWS_CHANNEL = os.getenv("REVIEWS_CHANNEL", "")

# Бот сообщества ВКонтакте (если не заданы — просто не запускается)
VK_TOKEN = os.getenv("VK_TOKEN", "")
VK_GROUP_ID = os.getenv("VK_GROUP_ID", "")
VK_API = "https://api.vk.com/method/"
VK_V = "5.199"

bot = Bot(token=TOKEN)
dp = Dispatcher()

pool: asyncpg.Pool | None = None

# Текстовый фолбэк-каталог (используется только если CATALOG_URL не задан)
FALLBACK_CATALOG = [
    ("Hyundai/Kia Turbo SYN 5W-30 (4л)", "5 350 ₽ · оригинал MOBIS"),
    ("ZIC X9 5W-40 A3/B4 (4л)", "4 650 ₽ · VW, Skoda, Renault, Lada"),
    ("LUKOIL Genesis Armortech 5W-40 (4л)", "4 150 ₽ · VAG, Renault, Vesta/Granta"),
    ("Kixx G1 5W-30 API SP (4л)", "3 850 ₽ · корейцы и японцы"),
    ("Sintec Platinum 7000 5W-40 (4л)", "2 950 ₽ · ВАЗ и рабочие авто"),
    ("Фильтр Hyundai/Kia MOBIS (26300-35505)", "590 ₽"),
    ("Фильтр MANN W 914/2 (ВАЗ)", "690 ₽"),
    ("Фильтр MANN W 712/95 (VAG 1.6)", "890 ₽"),
]


class VinSearch(StatesGroup):
    waiting_vin = State()
    waiting_part = State()


class AdminSearch(StatesGroup):
    waiting_request_id = State()


class ReviewState(StatesGroup):
    waiting_text = State()


def fmt_rub(amount) -> str:
    try:
        return f"{int(round(float(amount))):,}".replace(",", " ") + " ₽"
    except (TypeError, ValueError):
        return ""


# --- Работа с БД ---
async def init_db():
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, statement_cache_size=0)
    async with pool.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS price_requests (
                request_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                user_id BIGINT NOT NULL,
                username TEXT,
                items TEXT NOT NULL,
                status TEXT DEFAULT 'new',
                created_at TIMESTAMPTZ DEFAULT now()
            );
            """
        )
        await conn.execute("ALTER TABLE price_requests ADD COLUMN IF NOT EXISTS item_ids TEXT;")
        await conn.execute("ALTER TABLE price_requests ADD COLUMN IF NOT EXISTS reject_reason TEXT;")
        await conn.execute("ALTER TABLE price_requests ADD COLUMN IF NOT EXISTS status_updated_at TIMESTAMPTZ;")
        await conn.execute("ALTER TABLE price_requests ADD COLUMN IF NOT EXISTS lead TEXT;")
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reviews (
                request_id BIGINT PRIMARY KEY,
                user_id BIGINT NOT NULL,
                name TEXT,
                rating INTEGER NOT NULL,
                text TEXT,
                can_publish BOOLEAN DEFAULT FALSE,
                published BOOLEAN DEFAULT FALSE,
                created_at TIMESTAMPTZ DEFAULT now()
            );
            """
        )
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS banned_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                reason TEXT,
                banned_at TIMESTAMPTZ DEFAULT now()
            );
            """
        )
        rows = await conn.fetch("SELECT user_id FROM banned_users")
        BANNED.clear()
        BANNED.update(r["user_id"] for r in rows)


# ---------- Антиспам: блокировки и лимит заявок ----------
BANNED: set[int] = set()
RATE_LIMIT = 5
RATE_WINDOW_MIN = 10


class BanMiddleware(BaseMiddleware):
    """Заблокированные пользователи молча игнорируются (кроме админа)."""
    async def __call__(self, handler, event, data):
        user = data.get("event_from_user")
        if user and user.id in BANNED and user.id != ADMIN_ID:
            return None
        return await handler(event, data)


async def ban_user(user_id, username=None, reason="spam"):
    if user_id == ADMIN_ID:
        return
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO banned_users (user_id, username, reason) VALUES ($1, $2, $3) "
            "ON CONFLICT (user_id) DO UPDATE SET reason = EXCLUDED.reason, banned_at = now()",
            user_id, username, reason,
        )
    BANNED.add(user_id)


async def unban_user(user_id):
    async with pool.acquire() as conn:
        await conn.execute("DELETE FROM banned_users WHERE user_id = $1", user_id)
    BANNED.discard(user_id)


async def get_banned():
    async with pool.acquire() as conn:
        return await conn.fetch("SELECT user_id, username, reason, banned_at FROM banned_users ORDER BY banned_at DESC")


async def too_many_requests(user_id) -> bool:
    if user_id == ADMIN_ID:
        return False
    async with pool.acquire() as conn:
        n = await conn.fetchval(
            "SELECT COUNT(*) FROM price_requests WHERE user_id = $1 AND created_at > now() - make_interval(mins => $2)",
            user_id, RATE_WINDOW_MIN,
        )
    return n >= RATE_LIMIT


def is_vk(user_id) -> bool:
    return user_id is not None and user_id < 0


def client_label(r) -> str:
    uid = r["user_id"]
    if is_vk(uid):
        return f"ВК: {r['username'] or 'без имени'} (vk.com/id{-uid})"
    return f"@{r['username']} (ID: {uid})"


async def notify_client(user_id, text, tg_markup=None, menu=True):
    """Сообщение клиенту туда, откуда он пришёл: ВК или Telegram."""
    try:
        if is_vk(user_id):
            await vk_send(-user_id, text, VK_MAIN_KB)
        else:
            markup = tg_markup if tg_markup is not None else (await user_menu(user_id) if menu else None)
            await bot.send_message(user_id, text, reply_markup=markup)
    except Exception:
        logger.exception("Не удалось отправить сообщение клиенту %s", user_id)


async def reject_request(request_id, reason_code):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "UPDATE price_requests SET status = 'cancelled', reject_reason = $2 "
            "WHERE request_id = $1 AND status = ANY($3::text[]) RETURNING request_id, user_id, username",
            request_id, reason_code, ACTIVE_STATUSES,
        )


async def reject_all_new_from(user_id, reason_code):
    async with pool.acquire() as conn:
        res = await conn.execute(
            "UPDATE price_requests SET status = 'cancelled', reject_reason = $2 WHERE user_id = $1 AND status = 'new'",
            user_id, reason_code,
        )
    return int(res.split()[-1])


# ---------- Статусы заказа ----------
ACTIVE_STATUSES = ["new", "ordered", "arrived"]
STATUS_LABEL = {
    "new": "🆕 Новая",
    "ordered": "📦 Заказан у поставщика",
    "arrived": "✅ Пришёл — можно забирать",
    "issued": "🤝 Выдан",
    "done": "🤝 Выдан",
    "cancelled": "❌ Отменена",
}
STATUS_CODE = {"new": "n", "ordered": "o", "arrived": "a", "issued": "d", "done": "d", "cancelled": "c"}
NEXT_STATUS = {"new": "ordered", "ordered": "arrived", "arrived": "issued"}
CLIENT_STATUS_MSG = {
    "ordered": "📦 Заказ №{n} оформлен у поставщика.\nОбычно это {lead} — напишем, как только придёт в Луганск.",
    "arrived": "✅ Заказ №{n} пришёл — можно забирать!\nСамовывоз в Луганске бесплатно (при необходимости отправим такси за ваш счёт). "
               "Чтобы договориться о времени, напиши @GarageShopHelp.",
    "issued":  "🤝 Заказ №{n} выдан. Спасибо, что выбрали «Гараж»!\n"
               "Если что-то не так — гарантия 14 дней, пиши @GarageShopHelp.",
}


async def set_status(request_id, new_status, from_statuses):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "UPDATE price_requests SET status = $2, status_updated_at = now() "
            "WHERE request_id = $1 AND status = ANY($3::text[]) RETURNING request_id, user_id, username, status, lead",
            request_id, new_status, list(from_statuses),
        )


async def get_requests_by_statuses(statuses):
    async with pool.acquire() as conn:
        return await conn.fetch(
            "SELECT request_id, user_id, username, items, status FROM price_requests "
            "WHERE status = ANY($1::text[]) ORDER BY request_id DESC",
            list(statuses),
        )


# ---------- Отзывы ----------
async def save_rating(request_id, user_id, name, rating):
    async with pool.acquire() as conn:
        res = await conn.execute(
            "INSERT INTO reviews (request_id, user_id, name, rating) VALUES ($1, $2, $3, $4) ON CONFLICT (request_id) DO NOTHING",
            request_id, user_id, name, rating,
        )
    return res.endswith("1")


async def update_review(request_id, **fields):
    sets = ", ".join(f"{k} = ${i}" for i, k in enumerate(fields, start=2))
    async with pool.acquire() as conn:
        await conn.execute(f"UPDATE reviews SET {sets} WHERE request_id = $1", request_id, *fields.values())


async def get_review(request_id):
    async with pool.acquire() as conn:
        return await conn.fetchrow("SELECT * FROM reviews WHERE request_id = $1", request_id)


async def review_stats():
    async with pool.acquire() as conn:
        return await conn.fetchrow("SELECT COUNT(*) AS n, COALESCE(AVG(rating), 0) AS avg FROM reviews")


DEFAULT_LEAD = "1–3"
LEAD_RE = re.compile(r"\d{1,2}–\d{1,2}")


def lead_text(lead):
    """«1–3» → «1–3 дня», «1–5» → «1–5 дней»."""
    lead = lead or DEFAULT_LEAD
    try:
        n = int(lead.split("–")[-1])
    except ValueError:
        return f"{lead} дней"
    word = "день" if n % 10 == 1 and n % 100 != 11 else "дня" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "дней"
    return f"{lead} {word}"


def combine_leads(leads):
    ok = [l for l in leads if isinstance(l, str) and LEAD_RE.fullmatch(l)]
    if not ok:
        return DEFAULT_LEAD
    return max(ok, key=lambda l: (int(l.split("–")[1]), int(l.split("–")[0])))


async def create_price_request(user_id, username, items_text, item_ids="", lead=None):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            "INSERT INTO price_requests (user_id, username, items, item_ids, lead) VALUES ($1, $2, $3, $4, $5) RETURNING request_id",
            user_id, username, items_text, item_ids, lead,
        )
    return row["request_id"]


async def get_recent_requests(user_id, limit=10):
    async with pool.acquire() as conn:
        return await conn.fetch(
            "SELECT request_id, status, item_ids, created_at FROM price_requests "
            "WHERE user_id = $1 ORDER BY request_id DESC LIMIT $2",
            user_id, limit,
        )


async def get_requests_by_user(user_id):
    async with pool.acquire() as conn:
        return await conn.fetch(
            "SELECT request_id, items, status FROM price_requests WHERE user_id = $1 AND status = ANY($2::text[]) ORDER BY request_id DESC",
            user_id, ACTIVE_STATUSES,
        )


async def get_requests_by_status(status):
    async with pool.acquire() as conn:
        return await conn.fetch(
            "SELECT request_id, user_id, username, items, status FROM price_requests WHERE status = $1 ORDER BY request_id DESC",
            status,
        )


async def find_request(request_id):
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "SELECT request_id, user_id, username, items, status FROM price_requests WHERE request_id = $1",
            request_id,
        )


async def cancel_request_db(request_id, user_id):
    async with pool.acquire() as conn:
        result = await conn.execute(
            "UPDATE price_requests SET status = 'cancelled' WHERE request_id = $1 AND user_id = $2 AND status = 'new'",
            request_id, user_id,
        )
    return result != "UPDATE 0"


async def get_all_requests_for_export():
    async with pool.acquire() as conn:
        return await conn.fetch(
            "SELECT request_id, user_id, username, items, status, created_at FROM price_requests ORDER BY request_id DESC"
        )


async def get_stats():
    async with pool.acquire() as conn:
        total = await conn.fetchval("SELECT COUNT(*) FROM price_requests")
        new_ = await conn.fetchval("SELECT COUNT(*) FROM price_requests WHERE status = 'new'")
        ordered_ = await conn.fetchval("SELECT COUNT(*) FROM price_requests WHERE status = 'ordered'")
        arrived_ = await conn.fetchval("SELECT COUNT(*) FROM price_requests WHERE status = 'arrived'")
        done_ = await conn.fetchval("SELECT COUNT(*) FROM price_requests WHERE status IN ('done', 'issued')")
        cancelled_ = await conn.fetchval("SELECT COUNT(*) FROM price_requests WHERE status = 'cancelled'")
        clients = await conn.fetchval("SELECT COUNT(DISTINCT user_id) FROM price_requests")
    return {
        "total": total, "new": new_, "ordered": ordered_, "arrived": arrived_, "done": done_, "cancelled": cancelled_, "clients": clients,
    }


# --- Клавиатуры ---
def catalog_button(url=None):
    url = url or CATALOG_URL
    if url:
        return KeyboardButton(text="🛍 Каталог", web_app=WebAppInfo(url=url))
    return KeyboardButton(text="🛍 Каталог")


def vin_button(url=None):
    url = url or CATALOG_URL
    if url:
        sep = "&" if "?" in url else "?"
        return KeyboardButton(text="⚙️ Поиск по VIN", web_app=WebAppInfo(url=f"{url}{sep}v=vin"))
    return KeyboardButton(text="⚙️ Поиск по VIN")


def main_menu(url=None):
    return ReplyKeyboardMarkup(
        keyboard=[
            [vin_button(url), catalog_button(url)],
            [KeyboardButton(text="📦 Мои заявки"), KeyboardButton(text="📞 Поддержка")],
        ],
        resize_keyboard=True,
    )


def admin_start_menu(url=None):
    return ReplyKeyboardMarkup(
        keyboard=[
            [vin_button(url), catalog_button(url)],
            [KeyboardButton(text="📦 Мои заявки"), KeyboardButton(text="📞 Поддержка")],
            [KeyboardButton(text="⚙️ Админ")],
        ],
        resize_keyboard=True,
    )


async def catalog_url_for(user_id):
    if not CATALOG_URL:
        return None
    try:
        rows = await get_recent_requests(user_id)
    except Exception:
        logger.exception("Не удалось получить историю заявок (user_id=%s)", user_id)
        return CATALOG_URL
    data = [
        [r["request_id"], r["created_at"].strftime("%Y-%m-%d"), STATUS_CODE.get(r["status"] or "new", "n"), r["item_ids"] or ""]
        for r in rows
    ]
    encoded = base64.urlsafe_b64encode(json.dumps(data, separators=(",", ":")).encode()).decode().rstrip("=")
    sep = "&" if "?" in CATALOG_URL else "?"
    return f"{CATALOG_URL}{sep}h={encoded}"


async def user_menu(user_id):
    url = await catalog_url_for(user_id)
    return admin_start_menu(url) if user_id == ADMIN_ID else main_menu(url)


def cancel_menu():
    return ReplyKeyboardMarkup(keyboard=[[KeyboardButton(text="❌ Отмена")]], resize_keyboard=True)


def admin_menu():
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📋 Все заявки"), KeyboardButton(text="📊 Статистика")],
            [KeyboardButton(text="🟢 Новые"), KeyboardButton(text="📦 В работе")],
            [KeyboardButton(text="✅ Выданные")],
            [KeyboardButton(text="❌ Отменённые"), KeyboardButton(text="📁 Экспорт CSV")],
            [KeyboardButton(text="🔍 Поиск заявки"), KeyboardButton(text="🚫 Заблокированные")],
            [KeyboardButton(text="⬅️ Главное меню")],
        ],
        resize_keyboard=True,
    )


def request_manage_kb(request_id, status="new"):
    nxt = NEXT_STATUS.get(status)
    if not nxt:
        return None
    step = {"ordered": "📦 Заказан у поставщика", "arrived": "✅ Пришёл", "issued": "🤝 Выдан клиенту"}[nxt]
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=step, callback_data=f"st_{request_id}_{nxt}")],
        [InlineKeyboardButton(text="❌ Отклонить" if status == "new" else "❌ Отменить заказ",
                              callback_data=f"rej_{request_id}")],
    ])


REJECT_REASONS = {
    "stock": ("Нет в наличии / не нашли",
              "😔 По заявке №{n} сейчас не удалось найти товар у поставщиков. "
              "Попробуй другой вариант или напиши в поддержку @GarageShopHelp."),
    "data":  ("Неверные данные",
              "⚠️ Заявка №{n} отклонена: в ней не хватает данных или есть ошибка. "
              "Проверь VIN или данные и отправь заново — или напиши @GarageShopHelp."),
    "none":  ("Без причины",
              "Заявка №{n} отменена менеджером. Если есть вопросы — напиши @GarageShopHelp."),
    "spam":  ("🚫 Спам — отклонить и заблокировать", None),
}


def reject_reasons_kb(request_id):
    rows = [[InlineKeyboardButton(text=label, callback_data=f"rejr_{request_id}_{code}")]
            for code, (label, _) in REJECT_REASONS.items()]
    rows.append([InlineKeyboardButton(text="↩️ Назад", callback_data=f"rejback_{request_id}")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def rating_kb(request_id):
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⭐" * n, callback_data=f"rate_{request_id}_{n}") for n in (1, 2, 3)],
        [InlineKeyboardButton(text="⭐" * n, callback_data=f"rate_{request_id}_{n}") for n in (4, 5)],
    ])


def review_admin_kb(request_id):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="📢 Опубликовать в канал", callback_data=f"pubrev_{request_id}"),
        InlineKeyboardButton(text="🙈 Не публиковать", callback_data=f"nopub_{request_id}"),
    ]])


def unban_kb(user_id):
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🔓 Разблокировать", callback_data=f"unban_{user_id}")
    ]])


def requests_kb(user_requests):
    if not user_requests:
        return None
    buttons = [
        [InlineKeyboardButton(text=f"❌ Отменить заявку #{r['request_id']}", callback_data=f"cancelreq_{r['request_id']}")]
        for r in user_requests if r["status"] == "new"
    ]
    return InlineKeyboardMarkup(inline_keyboard=buttons) if buttons else None


MENU_BUTTON_TEXTS = {
    "⚙️ Поиск по VIN", "🛍 Каталог", "📦 Мои заявки", "📞 Поддержка",
    "❌ Отмена", "⚙️ Админ", "📋 Все заявки", "📊 Статистика",
    "🟢 Новые", "📦 В работе", "✅ Выданные", "❌ Отменённые", "📁 Экспорт CSV",
    "🔍 Поиск заявки", "⬅️ Главное меню", "🚫 Заблокированные",
}


# --- /start ---
@dp.message(Command("start"))
async def start(message: types.Message):
    kb = await user_menu(message.from_user.id)
    await message.answer(
        "Добро пожаловать в «Гараж» (Луганск) 🚗\n\n"
        "Привозим оригинальные масла, фильтры и запчасти под заказ с проверенных складов за 1–3 дня.\n"
        "Самовывоз в Луганске — бесплатно.\n\n"
        "🛍 Каталог — масла, фильтры и выгодные комплекты ТО с ценами.\n"
        "⚙️ Поиск по VIN — бесплатно подберём любую запчасть под вашу машину.\n\n"
        "Выбери действие ниже:",
        reply_markup=kb,
    )


# --- Каталог (фолбэк, если CATALOG_URL не задан) ---
@dp.message(F.text == "🛍 Каталог")
async def show_catalog_fallback(message: types.Message):
    if CATALOG_URL:
        return
    text = "🛍 Масла и ТО под заказ в Луганске (1–3 дня, самовывоз бесплатно):\n\n"
    for name, desc in FALLBACK_CATALOG:
        text += f"• {name} — {desc}\n"
    text += "\nНапиши нам в 📞 Поддержку или воспользуйся поиском по VIN."
    await message.answer(text)


VIN_RE = re.compile(r"[A-HJ-NPR-Z0-9]{17}")


async def submit_vin_request(message: types.Message, vin: str, part: str):
    part = part.strip()[:300]
    uid = message.from_user.id
    username = message.from_user.username or f"id{uid}"
    items_text = f"🔢 VIN: {vin}\n⚙️ Деталь: {part}"
    request_id = await create_price_request(uid, username, items_text, "vin", "1–5")

    await bot.send_message(
        ADMIN_ID,
        f"⚙️ Новая заявка на поиск по VIN #{request_id}\nОт: @{username} (ID {uid})\n\n{items_text}",
        reply_markup=request_manage_kb(request_id),
    )
    await message.answer(
        f"✅ Заявка №{request_id} принята!\n\n{items_text}\n\nПодберём деталь на проверенных складах и напишем цену и срок.",
        reply_markup=await user_menu(uid),
    )


async def handle_vin_from_app(message: types.Message, data: dict):
    vin = str(data.get("vin", "")).strip().upper()
    part = str(data.get("part", "")).strip()
    if not VIN_RE.fullmatch(vin) or len(part) < 2:
        await message.answer(
            "Не получилось прочитать запрос по VIN. Попробуй ещё раз.",
            reply_markup=await user_menu(message.from_user.id),
        )
        return
    await submit_vin_request(message, vin, part)


TIRE_SEASONS = {"w_stud": "Зима · шип", "w_fric": "Зима · липучка", "s": "Лето", "any": "Не важно"}
TIRE_SIZE_RE = re.compile(r"\d{3}(/\d{2})? R\d{2}C?")


async def handle_tire_from_app(message: types.Message, data: dict):
    size = str(data.get("size", "")).strip().upper()
    model = str(data.get("model", "")).strip()[:80]
    season = TIRE_SEASONS.get(str(data.get("season", "any")), "Не важно")
    try:
        qty = max(1, min(20, int(data.get("qty", 4))))
    except (TypeError, ValueError):
        qty = 4
    uid = message.from_user.id
    if not TIRE_SIZE_RE.fullmatch(size):
        await message.answer("Не получилось прочитать размер шин. Попробуй ещё раз.", reply_markup=await user_menu(uid))
        return

    username = message.from_user.username or f"id{uid}"
    items_text = (
        f"🛞 Подбор шин под заказ\n"
        f"Размер: {size}\n"
        f"Модель: {model or 'любая'}\n"
        f"Сезон: {season}\n"
        f"Кол-во: {qty} шт."
    )
    request_id = await create_price_request(uid, username, items_text, "tirereq", DEFAULT_LEAD)
    await bot.send_message(
        ADMIN_ID,
        f"🛞 Новая заявка на подбор шин #{request_id}\nОт: @{username} (ID {uid})\n\n{items_text}",
        reply_markup=request_manage_kb(request_id),
    )
    await message.answer(
        f"✅ Заявка №{request_id} принята!\n\n{items_text}\n\nПроверим у поставщиков и напишем цену и срок.",
        reply_markup=await user_menu(uid),
    )


# --- Приём заявки из мини-аппа ---
@dp.message(F.web_app_data)
async def handle_web_app_data(message: types.Message):
    if await too_many_requests(message.from_user.id):
        await message.answer(
            f"⏳ Слишком много заявок подряд. Подожди {RATE_WINDOW_MIN} минут или напиши @GarageShopHelp.",
            reply_markup=await user_menu(message.from_user.id),
        )
        return
    try:
        data = json.loads(message.web_app_data.data)
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}

    if data.get("type") == "vin":
        await handle_vin_from_app(message, data)
        return
    if data.get("type") == "tire":
        await handle_tire_from_app(message, data)
        return

    items = data.get("items") if isinstance(data.get("items"), list) else []
    items = [it for it in items if isinstance(it, dict)]

    if not items:
        await message.answer("Не получилось прочитать заявку. Попробуй открыть каталог ещё раз.", reply_markup=await user_menu(message.from_user.id))
        return

    lines = []
    calc_sum = 0
    for it in items:
        name = str(it.get("name", "?"))
        try:
            price = int(it.get("price") or 0)
        except (TypeError, ValueError):
            price = 0
        if price > 0:
            calc_sum += price
            lines.append(f"• {name} — {fmt_rub(price)}")
        else:
            lines.append(f"• {name}")

    try:
        discount = max(0, int(data.get("discount") or 0))
    except (TypeError, ValueError):
        discount = 0
    try:
        total = max(0, int(data.get("total") or 0))
    except (TypeError, ValueError):
        total = max(0, calc_sum - discount)

    items_text = "\n".join(lines)
    if discount > 0:
        items_text += f"\n\n🎁 Скидка за комплект ТО: −{fmt_rub(discount)}"
    if total > 0:
        items_text += f"\n💰 Итого ориентировочно: {fmt_rub(total)}"

    item_ids = ",".join(
        str(it.get("id")) for it in items if re.fullmatch(r"[a-z0-9_]{1,40}", str(it.get("id", "")))
    )
    username = message.from_user.username or f"id{message.from_user.id}"
    lead = combine_leads([it.get("lead") for it in items])

    request_id = await create_price_request(message.from_user.id, username, items_text, item_ids, lead)

    admin_text = (
        f"📩 Новая заявка #{request_id}\n"
        f"От: @{username} (ID {message.from_user.id})\n\n"
        f"{items_text}\n\n⏳ Срок для клиента: {lead_text(lead)}"
    )
    await bot.send_message(ADMIN_ID, admin_text, reply_markup=request_manage_kb(request_id))

    await message.answer(
        f"✅ Заявка №{request_id} отправлена!\n\n{items_text}\n\n"
        f"Подтвердим наличие и точную дату прибытия в Луганск (обычно {lead_text(lead)}).\n"
        f"Самовывоз — бесплатно.",
        reply_markup=await user_menu(message.from_user.id),
    )


# --- Мои заявки ---
@dp.message(F.text == "📦 Мои заявки")
async def my_requests(message: types.Message):
    user_requests = await get_requests_by_user(message.from_user.id)
    if not user_requests:
        await message.answer("У тебя пока нет активных заявок.")
        return
    text = "📦 Твои заявки:\n\n"
    for r in user_requests:
        text += f"Заявка #{r['request_id']} — {STATUS_LABEL.get(r['status'], r['status'])}\n{r['items']}\n\n"
    await message.answer(text, reply_markup=requests_kb(user_requests))


@dp.callback_query(F.data.startswith("cancelreq_"))
async def cancel_request_cb(callback: types.CallbackQuery):
    request_id = int(callback.data.split("_")[1])
    ok = await cancel_request_db(request_id, callback.from_user.id)
    if not ok:
        await callback.answer("Заявка не найдена или уже обработана", show_alert=True)
        return
    await bot.send_message(
        ADMIN_ID,
        f"❌ Клиент @{callback.from_user.username or callback.from_user.id} отменил заявку #{request_id}.",
    )
    await callback.answer("Заявка отменена")
    await callback.message.edit_text(f"❌ Заявка #{request_id} отменена.")


# --- Вход/выход из админки ---
@dp.message(F.text == "⚙️ Админ")
async def admin_panel(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("⚙️ Админ-панель:", reply_markup=admin_menu())


@dp.message(F.text == "⬅️ Главное меню")
async def exit_admin(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("Вы вышли из админ-панели.", reply_markup=await user_menu(message.from_user.id))


# --- Все заявки (админ) ---
@dp.message(F.text == "📋 Все заявки")
async def all_requests(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_requests_by_status("new")
    if not rows:
        await message.answer("Нет новых заявок.")
        return
    for r in rows:
        text = f"Заявка #{r['request_id']}\nКлиент: {client_label(r)}\n\n{r['items']}"
        await message.answer(text, reply_markup=request_manage_kb(r["request_id"]))


@dp.message(F.text == "🟢 Новые")
async def new_requests(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_requests_by_status("new")
    if not rows:
        await message.answer("Нет новых заявок.")
        return
    for r in rows:
        text = f"🟢 Заявка #{r['request_id']}\nКлиент: {client_label(r)}\n\n{r['items']}"
        await message.answer(text, reply_markup=request_manage_kb(r["request_id"]))


@dp.message(F.text == "📦 В работе")
async def in_work_requests(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_requests_by_statuses(["ordered", "arrived"])
    if not rows:
        await message.answer("Сейчас нет заказов в работе.")
        return
    for r in rows:
        text = (f"Заказ #{r['request_id']} — {STATUS_LABEL[r['status']]}\n"
                f"Клиент: {client_label(r)}\n\n{r['items']}")
        await message.answer(text, reply_markup=request_manage_kb(r["request_id"], r["status"]))


@dp.message(F.text == "✅ Выданные")
async def done_requests(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_requests_by_statuses(["issued", "done"])
    if not rows:
        await message.answer("Выданных заказов пока нет.")
        return
    text = "🤝 Выданные заказы:\n\n"
    for r in rows[:20]:
        text += f"#{r['request_id']} — {client_label(r)}\n"
    await message.answer(text)


@dp.message(F.text == "❌ Отменённые")
async def cancelled_requests(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_requests_by_status("cancelled")
    if not rows:
        await message.answer("Нет отменённых заявок.")
        return
    text = "❌ Отменённые заявки:\n\n"
    for r in rows[:20]:
        text += f"#{r['request_id']} — {client_label(r)}\n"
    await message.answer(text)


@dp.message(F.text == "📊 Статистика")
async def stats(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    s = await get_stats()
    rs = await review_stats()
    s["reviews"], s["avg_rating"] = rs["n"], float(rs["avg"])
    text = (
        f"📊 Статистика заявок\n\n"
        f"👥 Клиентов: {s['clients']}\n"
        f"📩 Всего заявок: {s['total']}\n\n"
        f"🆕 Новые: {s['new']}\n"
        f"📦 Заказаны у поставщика: {s['ordered']}\n"
        f"✅ Пришли, ждут клиента: {s['arrived']}\n"
        f"🤝 Выданы: {s['done']}\n"
        f"❌ Отменённые: {s['cancelled']}\n"
        f"\n⭐ Отзывов: {s['reviews']} · средняя оценка {s['avg_rating']:.1f}\n"
    )
    await message.answer(text)


async def apply_status(callback: types.CallbackQuery, request_id: int, new_status: str, from_statuses):
    r = await set_status(request_id, new_status, from_statuses)
    if not r:
        cur = await find_request(request_id)
        label = STATUS_LABEL.get(cur["status"], cur["status"]) if cur else "не найдена"
        await callback.answer(f"Статус уже другой: {label}", show_alert=True)
        if cur:
            await callback.message.edit_reply_markup(reply_markup=request_manage_kb(request_id, cur["status"]))
        return
    msg = CLIENT_STATUS_MSG.get(new_status)
    if msg:
        await notify_client(r["user_id"], msg.format(n=request_id, lead=lead_text(r["lead"])))
        try:
            if new_status == "issued" and r["user_id"] != ADMIN_ID and not is_vk(r["user_id"]):
                await bot.send_message(
                    r["user_id"],
                    f"Как вам заказ №{request_id}? Оцените — это займёт секунду 🙏",
                    reply_markup=rating_kb(request_id),
                )
        except Exception:
            logger.exception("Не удалось уведомить клиента о заказе #%s", request_id)
    stamp = datetime.now().strftime("%d.%m %H:%M")
    await callback.message.edit_text(
        (callback.message.text or f"Заявка #{request_id}") + f"\n{STATUS_LABEL[new_status]} · {stamp}",
        reply_markup=request_manage_kb(request_id, new_status),
    )
    await callback.answer(STATUS_LABEL[new_status])


@dp.callback_query(F.data.startswith("st_"))
async def status_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("Нет доступа")
        return
    _, rid, new_status = callback.data.split("_", 2)
    prev = [s for s, n in NEXT_STATUS.items() if n == new_status]
    if not prev:
        await callback.answer("Неизвестный статус")
        return
    await apply_status(callback, int(rid), new_status, prev)


@dp.callback_query(F.data.startswith("done_"))
async def done_request_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("Нет доступа")
        return
    await apply_status(callback, int(callback.data.split("_")[1]), "issued", ACTIVE_STATUSES)


@dp.callback_query(F.data.startswith("rej_"))
async def reject_menu_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("Нет доступа")
        return
    request_id = int(callback.data.split("_")[1])
    await callback.message.edit_reply_markup(reply_markup=reject_reasons_kb(request_id))
    await callback.answer("Выбери причину")


@dp.callback_query(F.data.startswith("rejback_"))
async def reject_back_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        return
    request_id = int(callback.data.split("_")[1])
    cur = await find_request(request_id)
    await callback.message.edit_reply_markup(reply_markup=request_manage_kb(request_id, cur["status"] if cur else "new"))
    await callback.answer()


@dp.callback_query(F.data.startswith("rejr_"))
async def reject_confirm_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        await callback.answer("Нет доступа")
        return
    _, rid, code = callback.data.split("_", 2)
    request_id = int(rid)
    if code not in REJECT_REASONS:
        await callback.answer("Неизвестная причина")
        return

    r = await reject_request(request_id, code)
    if not r:
        await callback.answer("Заявка уже закрыта", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=None)
        return

    label, user_text = REJECT_REASONS[code]
    note = f"❌ Отклонена: {label}"
    kb = None
    if code == "spam":
        if r["user_id"] == ADMIN_ID:
            note = "❌ Отклонена (свой аккаунт не блокируется)"
        else:
            await ban_user(r["user_id"], r["username"], "spam")
            extra = await reject_all_new_from(r["user_id"], "spam")
            note = "🚫 Спам: заявка отклонена, пользователь заблокирован"
            if extra:
                note += f", снято ещё {extra} {('заявка' if extra == 1 else 'заявки' if extra < 5 else 'заявок')}"
            kb = unban_kb(r["user_id"])
    elif user_text:
        await notify_client(r["user_id"], user_text.format(n=request_id))

    await callback.message.edit_text((callback.message.text or f"Заявка #{request_id}") + f"\n\n{note}",
                                     reply_markup=kb)
    await callback.answer("Готово")


@dp.callback_query(F.data.startswith("unban_"))
async def unban_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        return
    user_id = int(callback.data.split("_")[1])
    await unban_user(user_id)
    await callback.message.edit_text((callback.message.text or "") + "\n🔓 Пользователь разблокирован")
    await callback.answer("Разблокирован")


@dp.message(F.text == "🚫 Заблокированные")
async def banned_list(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_banned()
    if not rows:
        await message.answer("Заблокированных пользователей нет.")
        return
    for r in rows[:30]:
        who = f"@{r['username']}" if r["username"] else "без username"
        await message.answer(
            f"🚫 {who} (ID {r['user_id']})\nПричина: {r['reason'] or '—'}\nС {r['banned_at']:%d.%m.%Y %H:%M}",
            reply_markup=unban_kb(r["user_id"]),
        )


@dp.message(Command("ban"))
async def ban_cmd(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Использование: /ban <ID пользователя>")
        return
    uid = int(parts[1])
    if uid == ADMIN_ID:
        await message.answer("Себя заблокировать нельзя 🙂")
        return
    await ban_user(uid, None, "вручную")
    n = await reject_all_new_from(uid, "spam")
    await message.answer(f"🚫 Пользователь {uid} заблокирован. Снято открытых заявок: {n}.", reply_markup=unban_kb(uid))


@dp.message(Command("unban"))
async def unban_cmd(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Использование: /unban <ID пользователя>")
        return
    await unban_user(int(parts[1]))
    await message.answer(f"🔓 Пользователь {parts[1]} разблокирован.")


@dp.message(F.text == "🔍 Поиск заявки")
async def ask_request_id(message: types.Message, state: FSMContext):
    if message.from_user.id != ADMIN_ID:
        return
    await message.answer("Введи номер заявки (например, 3).\n\nИли нажми «❌ Отмена».", reply_markup=cancel_menu())
    await state.set_state(AdminSearch.waiting_request_id)


@dp.message(AdminSearch.waiting_request_id)
async def find_request_by_id(message: types.Message, state: FSMContext):
    if message.text == "❌ Отмена":
        await state.clear()
        await message.answer("Поиск отменён.", reply_markup=admin_menu())
        return
    if not message.text or not message.text.isdigit():
        await message.answer("Нужно число. Попробуй ещё раз или нажми «❌ Отмена».")
        return

    request_id = int(message.text)
    r = await find_request(request_id)
    if not r:
        await message.answer(f"Заявка #{request_id} не найдена.", reply_markup=admin_menu())
        await state.clear()
        return

    text = (
        f"Заявка #{r['request_id']}\n"
        f"Клиент: {client_label(r)}\n"
        f"Статус: {STATUS_LABEL.get(r['status'], r['status'])}\n\n"
        f"{r['items']}"
    )
    await message.answer(text, reply_markup=admin_menu())
    await state.clear()


@dp.message(F.text == "📁 Экспорт CSV")
async def export_csv(message: types.Message):
    if message.from_user.id != ADMIN_ID:
        return
    rows = await get_all_requests_for_export()
    if not rows:
        await message.answer("Заявок пока нет.")
        return

    from aiogram.types import BufferedInputFile

    csv_data = "request_id,user_id,username,items,status,created_at\n"
    for r in rows:
        items_clean = r["items"].replace("\n", " | ").replace(",", ";")
        csv_data += f"{r['request_id']},{r['user_id']},{r['username']},\"{items_clean}\",{r['status']},{r['created_at']}\n"

    file = BufferedInputFile(csv_data.encode("utf-8-sig"), filename="price_requests.csv")
    await message.answer_document(file, caption=f"📁 Экспорт заявок ({len(rows)} шт.)")


# --- Поддержка ---
@dp.message(F.text == "📞 Поддержка")
async def support(message: types.Message):
    text = (
        "📞 Поддержка магазина «Гараж» (Луганск)\n\n"
        "💬 Менеджер: @GarageShopHelp\n"
        "📢 Наш канал: @garage_auto_shop\n"
        "🤖 Бот для заказов: @Garage_2026_bot\n\n"
        "━━━━━━━━━━━━━━━\n\n"
        "⚙️ ПОИСК ЗАПЧАСТИ ПО VIN\n\n"
        "1. Присылаешь VIN и название детали\n"
        "2. Находим на проверенных складах\n"
        "3. Сообщаем цену и срок поставки в Луганск\n"
        "4. После согласия — оформляем заказ\n\n"
        "🛍 КАТАЛОГ МАСЕЛ И ТО\n\n"
        "Выбираешь масло, фильтр или комплект ТО (выгода 90 ₽ за пару) и отправляешь заявку — "
        "подтвердим наличие и точную дату (обычно 1–3 дня).\n\n"
        "━━━━━━━━━━━━━━━\n\n"
        "💳 ОПЛАТА\n\n"
        "— Наличные при получении\n"
        "— Или предоплата 50% переводом\n\n"
        "📍 ПОЛУЧЕНИЕ В ЛУГАНСКЕ\n\n"
        "— Самовывоз в Луганске — бесплатно\n"
        "— По запросу отправим такси/курьером по тарифу за счёт клиента\n\n"
        "━━━━━━━━━━━━━━━\n\n"
        "🔄 ГАРАНТИЯ И ВОЗВРАТ\n\n"
        "✅ Гарантия 14 дней с момента получения.\n"
        "🔧 Брак — замена или полный возврат за наш счёт.\n"
        "📦 Не подошло — возврат в течение 14 дней в сохранной упаковке.\n\n"
        "━━━━━━━━━━━━━━━\n\n"
        "⏰ Время работы: пн–сб, 10:00–20:00"
    )
    await message.answer(text)


# --- Поиск запчасти по VIN ---
@dp.message(F.text == "⚙️ Поиск по VIN")
async def vin_search(message: types.Message, state: FSMContext):
    await state.clear()
    await message.answer(
        "⚙️ Поиск запчасти по VIN\n\n"
        "Шаг 1/2: Пришли VIN-номер (17 символов).\n\n"
        "Пример: XW8ZZZ61ZJG012345",
        reply_markup=cancel_menu(),
    )
    await state.set_state(VinSearch.waiting_vin)


@dp.message(F.text == "❌ Отмена")
async def cancel_any(message: types.Message, state: FSMContext):
    await state.clear()
    if message.from_user.id == ADMIN_ID:
        await message.answer("Действие отменено.", reply_markup=admin_menu())
    else:
        await message.answer("Действие отменено.", reply_markup=await user_menu(message.from_user.id))


@dp.message(VinSearch.waiting_vin)
async def get_vin(message: types.Message, state: FSMContext):
    text = message.text.strip().upper() if message.text else ""
    vin_match = re.search(r"[A-HJ-NPR-Z0-9]{17}", text)

    if not vin_match:
        await message.answer(
            "⚠️ Это не похоже на VIN.\n\n"
            "VIN — 17 символов (буквы и цифры, без I, O, Q).\n"
            "Попробуй ещё раз или нажми «❌ Отмена».",
            reply_markup=cancel_menu(),
        )
        return

    await state.update_data(vin=vin_match.group(0))
    await message.answer(
        "✅ VIN принят.\n\n"
        "Шаг 2/2: Что нужно найти? Напиши название детали.\n\n"
        "Пример: передние тормозные колодки",
        reply_markup=cancel_menu(),
    )
    await state.set_state(VinSearch.waiting_part)


@dp.message(VinSearch.waiting_part)
async def get_part(message: types.Message, state: FSMContext):
    if not message.text or len(message.text.strip()) < 2:
        await message.answer("⚠️ Напиши название детали подробнее.", reply_markup=cancel_menu())
        return

    data = await state.get_data()
    vin = data.get("vin", "")
    await state.clear()
    if await too_many_requests(message.from_user.id):
        await message.answer(
            f"⏳ Слишком много заявок подряд. Подожди {RATE_WINDOW_MIN} минут или напиши @GarageShopHelp.",
            reply_markup=await user_menu(message.from_user.id),
        )
        return
    await submit_vin_request(message, vin, message.text)


# --- Отзывы ---
def stars(n):
    return "⭐" * n + "☆" * (5 - n)


@dp.callback_query(F.data.startswith("rate_"))
async def rate_cb(callback: types.CallbackQuery, state: FSMContext):
    _, rid, n = callback.data.split("_")
    request_id, rating = int(rid), int(n)
    r = await find_request(request_id)
    if not r or r["user_id"] != callback.from_user.id or r["status"] not in ("issued", "done") or not 1 <= rating <= 5:
        await callback.answer("Не получилось сохранить оценку", show_alert=True)
        return
    if not await save_rating(request_id, callback.from_user.id, callback.from_user.first_name, rating):
        await callback.answer("Вы уже оценили этот заказ 🙂", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=None)
        return
    await callback.answer("Спасибо!")
    skip = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="Пропустить", callback_data=f"revskip_{request_id}")]])
    if rating >= 4:
        ask = f"{stars(rating)}\nСпасибо! Напишите пару слов о заказе одним сообщением — нам очень поможет."
    else:
        ask = f"{stars(rating)}\nЖаль, что не всё понравилось 😔 Напишите, что пошло не так — сообщение прочитает руководитель."
    await callback.message.edit_text(ask, reply_markup=skip)
    await state.set_state(ReviewState.waiting_text)
    await state.update_data(review_id=request_id, rating=rating)


@dp.callback_query(F.data.startswith("revskip_"))
async def review_skip_cb(callback: types.CallbackQuery, state: FSMContext):
    request_id = int(callback.data.split("_")[1])
    await state.clear()
    rv = await get_review(request_id)
    await callback.message.edit_text("Спасибо за оценку! 🙌")
    await callback.answer()
    if rv:
        await bot.send_message(ADMIN_ID, f"⭐ Оценка по заказу #{request_id}: {stars(rv['rating'])}\nОт: {rv['name']} (ID {rv['user_id']}), без текста.")


@dp.message(ReviewState.waiting_text)
async def review_text(message: types.Message, state: FSMContext):
    data = await state.get_data()
    request_id, rating = data.get("review_id"), data.get("rating", 0)
    text = (message.text or "").strip()
    if len(text) < 2:
        await message.answer("Напишите отзыв текстом или нажмите «Пропустить» выше.")
        return
    text = text[:1000]
    await update_review(request_id, text=text)
    await state.clear()

    if rating >= 4:
        kb = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="✅ Да, можно", callback_data=f"revok_{request_id}_1"),
            InlineKeyboardButton(text="Нет, только для магазина", callback_data=f"revok_{request_id}_0"),
        ]])
        await message.answer("Спасибо за отзыв! 🙌 Можно опубликовать его в нашем канале (с вашим именем)?", reply_markup=kb)
    else:
        await message.answer("Спасибо, что написали. Мы разберёмся и свяжемся с вами. 🙏",
                             reply_markup=await user_menu(message.from_user.id))
        await bot.send_message(
            ADMIN_ID,
            f"⚠️ Негативный отзыв по заказу #{request_id}: {stars(rating)}\n"
            f"От: {message.from_user.full_name} @{message.from_user.username or '—'} (ID {message.from_user.id})\n\n«{text}»",
        )


@dp.callback_query(F.data.startswith("revok_"))
async def review_consent_cb(callback: types.CallbackQuery):
    _, rid, ok = callback.data.split("_")
    request_id, ok = int(rid), ok == "1"
    rv = await get_review(request_id)
    if not rv or rv["user_id"] != callback.from_user.id:
        await callback.answer("Отзыв не найден", show_alert=True)
        return
    await update_review(request_id, can_publish=ok)
    await callback.message.edit_text("Спасибо! 🙌" + (" Отзыв появится в канале после проверки." if ok else ""))
    await callback.answer()
    note = "✅ Клиент разрешил публикацию" if ok else "🔒 Клиент просил не публиковать"
    kb = review_admin_kb(request_id) if ok and REVIEWS_CHANNEL else None
    await bot.send_message(
        ADMIN_ID,
        f"⭐ Отзыв по заказу #{request_id}: {stars(rv['rating'])}\nОт: {rv['name']} (ID {rv['user_id']})\n\n«{rv['text']}»\n\n{note}"
        + ("" if REVIEWS_CHANNEL or not ok else "\n(Чтобы публиковать из бота, задайте REVIEWS_CHANNEL.)"),
        reply_markup=kb,
    )


@dp.callback_query(F.data.startswith("pubrev_"))
async def publish_review_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        return
    request_id = int(callback.data.split("_")[1])
    rv = await get_review(request_id)
    if not rv or not rv["can_publish"] or not rv["text"]:
        await callback.answer("Этот отзыв нельзя опубликовать", show_alert=True)
        return
    if rv["published"]:
        await callback.answer("Уже опубликован")
        return
    post = (f"{stars(rv['rating'])}\n\n«{rv['text']}»\n\n— {rv['name'] or 'Покупатель'}, покупатель «Гаража»\n\n"
            f"🛍 Каталог и заявки: @Garage_2026_bot")
    try:
        await bot.send_message(REVIEWS_CHANNEL, post)
    except Exception:
        logger.exception("Не удалось опубликовать отзыв #%s", request_id)
        await callback.answer("Не получилось. Бот — админ канала с правом публикации?", show_alert=True)
        return
    await update_review(request_id, published=True)
    await callback.message.edit_text((callback.message.text or "") + "\n\n📢 Опубликован в канале")
    await callback.answer("Опубликовано")


@dp.callback_query(F.data.startswith("nopub_"))
async def no_publish_cb(callback: types.CallbackQuery):
    if callback.from_user.id != ADMIN_ID:
        return
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.answer("Ок, не публикуем")


# --- Обработка всех прочих сообщений ---
@dp.message()
async def handle_unknown_message(message: types.Message):
    if not message.text or message.text.startswith("/"):
        return
    if message.text in MENU_BUTTON_TEXTS:
        return
    await message.answer("Не понял сообщение 🤔\n\nВоспользуйся кнопками меню или напиши /start.")


# =====================================================================
#                      БОТ СООБЩЕСТВА ВКОНТАКТЕ
# =====================================================================
_vk_session: aiohttp.ClientSession | None = None
vk_state: dict[int, dict] = {}


def _btn(label, cmd, color="secondary"):
    return {"action": {"type": "text", "label": label, "payload": json.dumps({"cmd": cmd})}, "color": color}


def _kb(rows, one_time=False):
    return json.dumps({"one_time": one_time, "buttons": rows}, ensure_ascii=False)


VK_MAIN_KB = _kb([
    [_btn("⚙️ Поиск по VIN", "vin", "primary"), _btn("🛒 Масла и ТО", "catalog", "primary")],
    [_btn("📦 Мои заявки", "my"), _btn("📞 Поддержка", "support")],
])
VK_CANCEL_KB = _kb([[_btn("❌ Отмена", "cancel", "negative")]])


async def vk_call(method, **params):
    global _vk_session
    if _vk_session is None:
        _vk_session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=40))
    params.update(access_token=VK_TOKEN, v=VK_V)
    async with _vk_session.post(VK_API + method, data=params) as resp:
        data = await resp.json(content_type=None)
    if "error" in data:
        raise RuntimeError(f"VK {method}: {data['error'].get('error_msg')}")
    return data.get("response")


async def vk_send(peer_id, text, keyboard=None):
    params = {"peer_id": peer_id, "message": text[:4000], "random_id": random.randint(1, 2**31 - 1)}
    if keyboard:
        params["keyboard"] = keyboard
    await vk_call("messages.send", **params)


async def vk_user_name(vk_id):
    try:
        u = (await vk_call("users.get", user_ids=vk_id))[0]
        return f"{u.get('first_name', '')} {u.get('last_name', '')}".strip()
    except Exception:
        return f"id{vk_id}"


async def vk_submit(vk_id, items_text, item_ids, lead, title):
    uid = -vk_id
    if await too_many_requests(uid):
        await vk_send(vk_id, f"⏳ Слишком много заявок подряд. Подождите {RATE_WINDOW_MIN} минут.", VK_MAIN_KB)
        return
    name = await vk_user_name(vk_id)
    request_id = await create_price_request(uid, name, items_text, item_ids, lead)
    await bot.send_message(
        ADMIN_ID,
        f"{title} #{request_id} 🟦 из ВК\nОт: {name} (vk.com/id{vk_id})\n\n{items_text}"
        + (f"\n\n⏳ Срок для клиента: {lead_text(lead)}" if lead else ""),
        reply_markup=request_manage_kb(request_id),
    )
    await vk_send(
        vk_id,
        f"✅ Заявка №{request_id} принята!\n\n{items_text}\n\nПодтвердим наличие и напишем вам здесь.",
        VK_MAIN_KB,
    )


VK_HELLO = (
    "Добро пожаловать в «Гараж» (Луганск) 🚗\n\n"
    "Оригинальные масла, фильтры и запчасти под заказ с проверенных складов за 1–3 дня.\n"
    "Самовывоз в Луганске — бесплатно.\n\n"
    "⚙️ Поиск по VIN — подберём любую запчасть бесплатно\n"
    "🛒 Масла и ТО — ходовые масла и комплекты ТО\n\n"
    "Выберите действие на кнопках ниже 👇"
)
VK_CATALOG = (
    "🛒 Ходовые масла и фильтры (1–3 дня, самовывоз в Луганске бесплатно):\n\n"
    "• Hyundai/Kia Turbo SYN 5W-30 (4л) — 5 350 ₽\n"
    "• ZIC X9 5W-40 A3/B4 (4л) — 4 650 ₽\n"
    "• LUKOIL Genesis Armortech 5W-40 (4л) — 4 150 ₽\n"
    "• Kixx G1 5W-30 API SP (4л) — 3 850 ₽\n"
    "• Sintec Platinum 7000 5W-40 (4л) — 2 950 ₽\n"
    "• Фильтры MOBIS / MANN — от 590 ₽ (скидка 90 ₽ в комплекте с маслом)\n\n"
    "Напишите одним сообщением, что нужно, или откройте витрину в Telegram: t.me/Garage_2026_bot"
)
VK_SUPPORT = (
    "📞 Поддержка «Гаража» (Луганск)\n\n"
    "Пишите прямо сюда или в Telegram: @GarageShopHelp\n\n"
    "💳 Оплата: наличными при получении или предоплата 50% переводом\n"
    "📍 Самовывоз в Луганске — бесплатно (по запросу отправим такси за ваш счёт)\n"
    "🔄 Гарантия 14 дней\n"
    "⏰ Пн–сб, 10:00–20:00"
)


async def vk_handle(msg):
    vk_id = msg.get("from_id", 0)
    if vk_id <= 0 or msg.get("peer_id") != vk_id:
        return
    if -vk_id in BANNED:
        return
    text = (msg.get("text") or "").strip()
    cmd = None
    if msg.get("payload"):
        try:
            pl = json.loads(msg["payload"])
            cmd = pl.get("cmd")
            if pl.get("command") == "start":
                cmd = "start"
        except (ValueError, AttributeError):
            cmd = None
    st = vk_state.get(vk_id)

    if cmd in ("start", "cancel") or text.lower() in ("начать", "старт", "/start", "отмена"):
        vk_state.pop(vk_id, None)
        await vk_send(vk_id, VK_HELLO if cmd != "cancel" else "Действие отменено.", VK_MAIN_KB)
        return
    if cmd == "vin":
        vk_state[vk_id] = {"step": "vin"}
        await vk_send(vk_id, "⚙️ Шаг 1/2: пришлите VIN-номер (17 символов).\nПример: XW8ZZZ61ZJG012345", VK_CANCEL_KB)
        return
    if cmd == "catalog":
        vk_state[vk_id] = {"step": "free"}
        await vk_send(vk_id, VK_CATALOG, VK_CANCEL_KB)
        return
    if cmd == "support":
        vk_state.pop(vk_id, None)
        await vk_send(vk_id, VK_SUPPORT, VK_MAIN_KB)
        return
    if cmd == "my":
        vk_state.pop(vk_id, None)
        rows = await get_requests_by_user(-vk_id)
        if not rows:
            await vk_send(vk_id, "У вас пока нет активных заявок.", VK_MAIN_KB)
            return
        out = "📦 Ваши заявки:\n\n" + "\n\n".join(
            f"№{r['request_id']} — {STATUS_LABEL.get(r['status'], r['status'])}\n{r['items']}" for r in rows)
        await vk_send(vk_id, out, VK_MAIN_KB)
        return

    if not st:
        await vk_send(vk_id, "Выберите действие на кнопках ниже 👇", VK_MAIN_KB)
        return

    step = st["step"]
    if step == "vin":
        m = VIN_RE.search(text.upper().replace("О", "0"))
        if not m:
            await vk_send(vk_id, "⚠️ Не похоже на VIN: нужно 17 символов, буквы и цифры (без I, O, Q). Попробуйте ещё раз.", VK_CANCEL_KB)
            return
        st.update(step="vin_part", vin=m.group(0))
        await vk_send(vk_id, "✅ VIN принят.\n\nШаг 2/2: что нужно найти? Например: передние тормозные колодки", VK_CANCEL_KB)
    elif step == "vin_part":
        if len(text) < 2:
            await vk_send(vk_id, "Напишите название детали подробнее.", VK_CANCEL_KB)
            return
        vk_state.pop(vk_id, None)
        await vk_submit(vk_id, f"🔢 VIN: {st['vin']}\n⚙️ Деталь: {text[:300]}", "vin", "1–5",
                        "⚙️ Новая заявка на поиск по VIN")
    elif step == "free":
        if len(text) < 2:
            await vk_send(vk_id, "Напишите, что нужно, одним сообщением.", VK_CANCEL_KB)
            return
        vk_state.pop(vk_id, None)
        await vk_submit(vk_id, f"• {text[:500]}", "", DEFAULT_LEAD, "📩 Новая заявка")


async def vk_polling():
    logger.info("ВК-бот запущен (сообщество %s)", VK_GROUP_ID)
    server = None
    while True:
        try:
            if server is None:
                server = await vk_call("groups.getLongPollServer", group_id=VK_GROUP_ID)
            async with _vk_session.get(server["server"], params={
                "act": "a_check", "key": server["key"], "ts": server["ts"], "wait": 25,
            }) as resp:
                data = await resp.json(content_type=None)
            if "failed" in data:
                if data["failed"] == 1:
                    server["ts"] = data["ts"]
                else:
                    server = None
                continue
            server["ts"] = data["ts"]
            for upd in data.get("updates", []):
                if upd.get("type") == "message_new":
                    try:
                        await vk_handle(upd["object"]["message"])
                    except Exception:
                        logger.exception("Ошибка обработки сообщения ВК")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("ВК Long Poll: ошибка, переподключаюсь через 5 секунд")
            server = None
            await asyncio.sleep(5)


async def main():
    await init_db()
    dp.message.outer_middleware(BanMiddleware())
    dp.callback_query.outer_middleware(BanMiddleware())
    vk_task = asyncio.create_task(vk_polling()) if VK_TOKEN and VK_GROUP_ID else None
    if not vk_task:
        logger.info("VK_TOKEN / VK_GROUP_ID не заданы — бот ВК не запущен")
    try:
        await dp.start_polling(bot)
    finally:
        if vk_task:
            vk_task.cancel()
        if _vk_session is not None:
            await _vk_session.close()
        if pool is not None:
            await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
