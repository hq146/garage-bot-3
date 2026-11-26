# ==================== VK BRIDGE (НАЧАЛО) ====================
import asyncio
import html
import io
import json
import logging
import os
import random
import re
from typing import Optional
import aiohttp

VK_API_VERSION = "5.199"
_vk_user_topic: dict[int, str] = {}

VK_MAIN_KEYBOARD = json.dumps(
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

VK_MENU_REPLIES = {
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
        "Собираем комплекты масло + фильтры напрямую со склада (ZIC, Kixx, LUKOIL, Sintec, Hyundai/Kia, RAVENOL).\n\n"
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


def _vk_cfg():
    group_token = os.getenv("VK_GROUP_TOKEN", "").strip()
    user_token = os.getenv("VK_USER_TOKEN", "").strip()
    group_id = os.getenv("VK_GROUP_ID", "").strip().lstrip("-")
    admin_raw = os.getenv("ADMIN_ID", "0").strip()
    admin_id = int(admin_raw) if admin_raw.lstrip("-").isdigit() else 0
    return group_token, user_token, group_id, admin_id


async def _vk_call(
    session: aiohttp.ClientSession,
    method: str,
    params: dict,
    token: Optional[str] = None,
) -> dict:
    group_token, _, _, _ = _vk_cfg()
    payload = {
        **params,
        "access_token": token or group_token,
        "v": VK_API_VERSION,
    }
    async with session.post(f"https://api.vk.com/method/{method}", data=payload, timeout=30) as resp:
        data = await resp.json()
        if "error" in data:
            logging.error("VK API error in %s: %s", method, data["error"])
        return data


async def _vk_send(session: aiohttp.ClientSession, peer_id: int, text: str) -> None:
    await _vk_call(
        session,
        "messages.send",
        {
            "peer_id": peer_id,
            "random_id": random.randint(1, 2_147_483_647),
            "message": text,
            "keyboard": VK_MAIN_KEYBOARD,
        },
    )


async def _vk_user_name(session: aiohttp.ClientSession, user_id: int) -> str:
    data = await _vk_call(session, "users.get", {"user_ids": user_id})
    users = data.get("response") or []
    if users:
        u = users[0]
        return f"{u.get('first_name', '')} {u.get('last_name', '')}".strip()
    return f"id{user_id}"


async def _vk_handle_message(session: aiohttp.ClientSession, tg_bot, msg: dict) -> None:
    _, _, group_id, admin_id = _vk_cfg()
    user_id = msg.get("from_id", 0)
    if user_id <= 0:
        return

    text = (msg.get("text") or "").strip()
    key = text.lower()

    if key in VK_MENU_REPLIES:
        if key in ("подбор по vin", "комплекты то", "шины"):
            _vk_user_topic[user_id] = text
        await _vk_send(session, user_id, VK_MENU_REPLIES[key])
        return

    topic = _vk_user_topic.pop(user_id, "Сообщение из ЛС")
    user_name = await _vk_user_name(session, user_id)
    dialog_url = f"https://vk.com/gim{group_id}?sel={user_id}"

    if admin_id:
        tg_text = (
            f"📩 <b>Заявка из ВК ({html.escape(topic)})</b>\n"
            f"👤 <b>Клиент:</b> {html.escape(user_name)}\n"
            f"💬 <b>Текст:</b>\n{html.escape(text or '[вложение без текста]')}\n\n"
            f"👉 <a href=\"{dialog_url}\">Открыть диалог в ВК</a>"
        )
        await tg_bot.send_message(admin_id, tg_text, parse_mode="HTML", disable_web_page_preview=True)

    await _vk_send(
        session,
        user_id,
        "Приняли! Передали запрос менеджеру — скоро ответим прямо в этом чате.",
    )


async def _vk_longpoll_loop(tg_bot) -> None:
    group_token, _, group_id, _ = _vk_cfg()
    if not group_token or not group_id:
        logging.warning("VK_GROUP_TOKEN или VK_GROUP_ID не заданы — VK-мост не запущен.")
        return

    async with aiohttp.ClientSession() as session:
        server = key = ts = None
        logging.info("VK Long Poll запущен для группы %s", group_id)

        while True:
            try:
                if not server:
                    lp = await _vk_call(session, "groups.getLongPollServer", {"group_id": group_id})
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
                        await _vk_handle_message(session, tg_bot, event["object"]["message"])

            except asyncio.CancelledError:
                break
            except Exception as exc:
                logging.exception("Ошибка в цикле VK Long Poll: %s", exc)
                server = None
                await asyncio.sleep(5)


async def _vk_post_wall(text: str, photo_bytes: Optional[bytes] = None) -> bool:
    _, user_token, group_id, _ = _vk_cfg()
    if not user_token or not group_id:
        return False

    cleaned = re.sub(r"https?://t\.me/\S+", "", text)
    cleaned = re.sub(r"@[A-Za-z0-9_]+", "", cleaned).strip()
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    vk_text = f"{cleaned}\n\n📩 Подбор по VIN, масла и шины — пишите в сообщения сообщества.".strip()
    attachments = ""

    async with aiohttp.ClientSession() as session:
        if photo_bytes:
            up = await _vk_call(
                session,
                "photos.getWallUploadServer",
                {"group_id": group_id},
                token=user_token,
            )
            upload_url = (up.get("response") or {}).get("upload_url")
            if upload_url:
                form = aiohttp.FormData()
                form.add_field("photo", photo_bytes, filename="post.jpg", content_type="image/jpeg")
                async with session.post(upload_url, data=form, timeout=30) as r:
                    uploaded = await r.json()
                saved = await _vk_call(
                    session,
                    "photos.saveWallPhoto",
                    {
                        "group_id": group_id,
                        "photo": uploaded["photo"],
                        "server": uploaded["server"],
                        "hash": uploaded["hash"],
                    },
                    token=user_token,
                )
                items = saved.get("response") or []
                if items:
                    attachments = f"photo{items[0]['owner_id']}_{items[0]['id']}"

        res = await _vk_call(
            session,
            "wall.post",
            {
                "owner_id": f"-{group_id}",
                "from_group": 1,
                "message": vk_text,
                "attachments": attachments,
            },
            token=user_token,
        )
        return "response" in res


def setup_vk_bridge(dp, bot):
    @dp.channel_post()
    async def _mirror_channel_post_to_vk(message):
        channel_username = os.getenv("TG_CHANNEL_ID", "@garage_auto_shop").lstrip("@").lower()
        if (message.chat.username or "").lower() != channel_username:
            return
        text = message.text or message.caption or ""
        photo_bytes = None
        if message.photo:
            buf = io.BytesIO()
            await bot.download(message.photo[-1], destination=buf)
            photo_bytes = buf.getvalue()
        if text or photo_bytes:
            await _vk_post_wall(text, photo_bytes)

    return asyncio.create_task(_vk_longpoll_loop(bot))
# ==================== VK BRIDGE (КОНЕЦ) ====================
