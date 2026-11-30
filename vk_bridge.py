import asyncio
import html
import json
import logging
import os
import random
import re
from typing import Optional

import aiohttp

VK_API_VERSION = "5.199"
VK_GROUP_TOKEN = os.getenv("VK_GROUP_TOKEN", "")
VK_USER_TOKEN = os.getenv("VK_USER_TOKEN", "")
VK_GROUP_ID = os.getenv("VK_GROUP_ID", "")
ADMIN_ID = int(os.getenv("ADMIN_ID", "0"))

# Простое хранение выбранного раздела для контекста заявки
_user_topic: dict[int, str] = {}

MAIN_KEYBOARD = json.dumps(
    {
        "one_time": False,
        "buttons": [
            [
                {"action": {"type": "text", "label": "Подбор по VIN"}, "color": "primary"},
                {"action": {"type": "text", "label": "Комплекты ТО"}, "color": "primary"},
            ],
            [
                {"action": {"type": "text", "label": "Шины"}, "color": "secondary"},
                {"action": {"type": "text", "label": "Самовывоз и контакты"}, "color": "secondary"},
            ],
        ],
    },
    ensure_ascii=False,
)

MENU_REPLIES = {
    "начать": (
        "Привет! Это «Гараж» — автозапчасти, масла и шины в Луганске.\n\n"
        "Выберите раздел кнопкой ниже или сразу напишите, что нужно на машину — "
        "подберём и посчитаем цену со склада."
    ),
    "меню": "Выберите нужный раздел кнопкой ниже или напишите ваш запрос в чат:",
    "подбор по vin": (
        "Бесплатный подбор новых запчастей по VIN (оригинал и проверенные аналоги, срок 1–3 дня).\n\n"
        "Напишите одним сообщением:\n"
        "1. VIN-код (17 символов)\n"
        "2. Какие детали нужны\n"
        "3. Номер телефона (по желанию)\n\n"
        "Проверим наличие и скинем варианты с ценами."
    ),
    "комплекты то": (
        "Собираем комплекты масло + фильтры напрямую со склада (S-Oil, Liqui Moly для VAG, ZIC, Kixx, LUKOIL, Sintec, Hyundai/Kia).\n\n"
        "Напишите марку, модель, год, объём двигателя и пожелания по маслу — посчитаем готовый комплект."
    ),
    "шины": (
        "Подбираем шины со складов под ваш размер и бюджет.\n\n"
        "Напишите нужный размер (например, 205/55 R16), сезон и примерный бюджет — ответим с актуальными вариантами."
    ),
    "самовывоз и контакты": (
        "• Самовывоз в Луганске — бесплатно.\n"
        "• Отправка по городу — на такси за счёт клиента.\n"
        "• Наш каталог в Telegram: t.me/Garage_2026_bot\n"
        "• Прямой контакт в Telegram: @GarageShopHelp\n\n"
        "Если удобнее прямо здесь — просто напишите ваш вопрос в этот чат."
    ),
}


async def vk_call(
    session: aiohttp.ClientSession,
    method: str,
    params: dict,
    token: Optional[str] = None,
) -> dict:
    payload = {
        **params,
        "access_token": token or VK_GROUP_TOKEN,
        "v": VK_API_VERSION,
    }
    async with session.post(f"https://api.vk.com/method/{method}", data=payload, timeout=30) as resp:
        data = await resp.json()
        if "error" in data:
            logging.error("VK API error in %s: %s", method, data["error"])
        return data


async def vk_send_message(
    session: aiohttp.ClientSession,
    peer_id: int,
    text: str,
    keyboard: Optional[str] = MAIN_KEYBOARD,
) -> None:
    params = {
        "peer_id": peer_id,
        "random_id": random.randint(1, 2_147_483_647),
        "message": text,
    }
    if keyboard:
        params["keyboard"] = keyboard
    await vk_call(session, "messages.send", params)


async def get_vk_user_name(session: aiohttp.ClientSession, user_id: int) -> str:
    data = await vk_call(session, "users.get", {"user_ids": user_id})
    users = data.get("response") or []
    if users:
        u = users[0]
        return f"{u.get('first_name', '')} {u.get('last_name', '')}".strip()
    return f"id{user_id}"


async def handle_vk_message(session: aiohttp.ClientSession, tg_bot, msg: dict) -> None:
    user_id = msg.get("from_id", 0)
    if user_id <= 0:
        return

    text = (msg.get("text") or "").strip()
    key = text.lower()

    if key in MENU_REPLIES:
        if key in ("подбор по vin", "комплекты то", "шины"):
            _user_topic[user_id] = text
        await vk_send_message(session, user_id, MENU_REPLIES[key], MAIN_KEYBOARD)
        return

    # Любое обычное сообщение клиента пересылаем в Telegram админу
    topic = _user_topic.pop(user_id, "Сообщение из ЛС")
    user_name = await get_vk_user_name(session, user_id)
    dialog_url = f"https://vk.com/gim{VK_GROUP_ID}?sel={user_id}"

    safe_name = html.escape(user_name)
    safe_topic = html.escape(topic)
    safe_text = html.escape(text or "[вложение без текста]")

    if ADMIN_ID:
        tg_text = (
            f"📩 <b>Заявка из ВК ({safe_topic})</b>\n"
            f"👤 <b>Клиент:</b> {safe_name}\n"
            f"💬 <b>Текст:</b>\n{safe_text}\n\n"
            f"👉 <a href=\"{dialog_url}\">Открыть диалог в ВК</a>"
        )
        await tg_bot.send_message(ADMIN_ID, tg_text, parse_mode="HTML", disable_web_page_preview=True)

    await vk_send_message(
        session,
        user_id,
        "Приняли! Передали запрос менеджеру — скоро ответим прямо в этом чате.",
        MAIN_KEYBOARD,
    )


async def vk_longpoll_loop(tg_bot) -> None:
    if not VK_GROUP_TOKEN or not VK_GROUP_ID:
        logging.warning("VK_GROUP_TOKEN или VK_GROUP_ID не заданы — VK-мост не запущен.")
        return

    async with aiohttp.ClientSession() as session:
        server = key = ts = None
        logging.info("VK Long Poll запущен для группы %s", VK_GROUP_ID)

        while True:
            try:
                if not server:
                    lp = await vk_call(session, "groups.getLongPollServer", {"group_id": VK_GROUP_ID})
                    resp = lp.get("response")
                    if not resp:
                        await asyncio.sleep(10)
                        continue
                    server, key, ts = resp["server"], resp["key"], resp["ts"]

                url = f"{server}?act=a_check&key={key}&ts={ts}&wait=25"
                async with session.get(url, timeout=35) as r:
                    data = await r.json()

                if "failed" in data:
                    if data["failed"] == 1:
                        ts = data["ts"]
                    else:
                        server = None
                    continue

                ts = data["ts"]
                for event in data.get("updates", []):
                    if event.get("type") == "message_new":
                        msg = event["object"]["message"]
                        await handle_vk_message(session, tg_bot, msg)

            except asyncio.CancelledError:
                break
            except Exception as exc:
                logging.exception("Ошибка в цикле VK Long Poll: %s", exc)
                server = None
                await asyncio.sleep(5)


def adapt_post_text_for_vk(text: str) -> str:
    # Убираем прямые ссылки на Telegram, чтобы ВК не резал охваты
    cleaned = re.sub(r"https?://t\.me/\S+", "", text)
    cleaned = re.sub(r"@[A-Za-z0-9_]+", "", cleaned).strip()
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    footer = "\n\n📩 Подбор по VIN, масла и шины — пишите в сообщения сообщества."
    return f"{cleaned}{footer}".strip()


async def post_to_vk_wall(text: str, photo_bytes: Optional[bytes] = None) -> bool:
    if not VK_USER_TOKEN or not VK_GROUP_ID:
        logging.info("Автопостинг на стену ВК пропущен: не задан VK_USER_TOKEN.")
        return False

    vk_text = adapt_post_text_for_vk(text)
    attachments = ""

    async with aiohttp.ClientSession() as session:
        if photo_bytes:
            up = await vk_call(
                session,
                "photos.getWallUploadServer",
                {"group_id": VK_GROUP_ID},
                token=VK_USER_TOKEN,
            )
            upload_url = (up.get("response") or {}).get("upload_url")
            if upload_url:
                form = aiohttp.FormData()
                form.add_field("photo", photo_bytes, filename="post.jpg", content_type="image/jpeg")
                async with session.post(upload_url, data=form, timeout=30) as r:
                    uploaded = await r.json()

                saved = await vk_call(
                    session,
                    "photos.saveWallPhoto",
                    {
                        "group_id": VK_GROUP_ID,
                        "photo": uploaded["photo"],
                        "server": uploaded["server"],
                        "hash": uploaded["hash"],
                    },
                    token=VK_USER_TOKEN,
                )
                items = saved.get("response") or []
                if items:
                    attachments = f"photo{items[0]['owner_id']}_{items[0]['id']}"

        res = await vk_call(
            session,
            "wall.post",
            {
                "owner_id": f"-{VK_GROUP_ID}",
                "from_group": 1,
                "message": vk_text,
                "attachments": attachments,
            },
            token=VK_USER_TOKEN,
        )
        return "response" in res