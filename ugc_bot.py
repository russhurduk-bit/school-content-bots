"""
UGC Video Bot — an aiogram wrapper around n8n workflows.

The bot shows videos pulled from Google Sheets and triggers n8n for processing.
The heavy lifting (Whisper, Gemini, Drive) happens inside n8n.

Flow:
1. Operator picks a count (5/10/20)
2. Videos shown one by one from the sheet
3. Approve -> buttons:
   SRT — triggers the Transcriber WF, then returns links from the sheet
   Photo — triggers the Model Ref WF, then returns a link
   Next
4. Reject -> next
"""
import os
import sys
import asyncio
import logging

from aiogram import Bot, Dispatcher, F
from aiogram.filters import CommandStart, Command
from aiogram.types import (
    Message, CallbackQuery,
    InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton,
)
import tempfile
import aiohttp
from dotenv import load_dotenv

load_dotenv()
sys.path.insert(0, os.path.dirname(__file__))
import n8n_client
import sheets_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("ugc_bot")

# n8n webhook for video transcription + translation
N8N_TRANSLATE_WEBHOOK = os.environ.get(
    "N8N_TRANSLATE_WEBHOOK",
    "http://localhost:5678/webhook/ugc-bot-translate",
)

BOT_TOKEN = os.environ.get("UGC_BOT_TOKEN", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0"))
SHEET_ID = os.environ.get("UGC_SHEET_ID", "")
SHEET_NAME = "Found Videos"
SA_KEY_PATH = os.environ.get("GOOGLE_SA_KEY", "service-account.json")

# n8n Workflow IDs
WF_FINDER = os.environ.get("WF_UGC_FINDER", "")
WF_MODEL_REF = os.environ.get("WF_UGC_MODEL_REF", "")
WF_TRANSCRIBER = os.environ.get("WF_UGC_TRANSCRIBER", "")

ALLOWED_IDS: set[int] = set()
_raw = os.environ.get("UGC_ALLOWED_IDS", "")
if _raw:
    ALLOWED_IDS = {int(x.strip()) for x in _raw.split(",") if x.strip()}
    if OWNER_ID:
        ALLOWED_IDS.add(OWNER_ID)

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
sessions: dict[int, dict] = {}
# Users waiting to upload video for translation
translate_waiting: set[int] = set()


def is_allowed(user_id: int) -> bool:
    if not ALLOWED_IDS:
        return True
    return user_id in ALLOWED_IDS


# === Keyboards ===

def main_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📋 Новые видео"), KeyboardButton(text="📊 Статус")],
            [KeyboardButton(text="🎬 Перевод видео"), KeyboardButton(text="ℹ️ Помощь")],
        ],
        resize_keyboard=True,
    )


def count_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="5", callback_data="count:5"),
        InlineKeyboardButton(text="10", callback_data="count:10"),
        InlineKeyboardButton(text="20", callback_data="count:20"),
    ]])


def review_kb(idx: int, total: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Одобрить", callback_data="ok"),
            InlineKeyboardButton(text="❌ Отклонить", callback_data="no"),
        ],
        [InlineKeyboardButton(text=f"📍 {idx + 1} из {total}", callback_data="noop")],
    ])


def action_kb(has_srt: bool, has_photo: bool) -> InlineKeyboardMarkup:
    buttons = []
    if not has_srt:
        buttons.append([InlineKeyboardButton(text="📝 Получить SRT (ориг + иврит)", callback_data="srt")])
    else:
        buttons.append([InlineKeyboardButton(text="📝 Показать SRT ссылки", callback_data="show_srt")])
    if not has_photo:
        buttons.append([InlineKeyboardButton(text="📸 Сгенерировать фото модели", callback_data="photo")])
    else:
        buttons.append([InlineKeyboardButton(text="📸 Показать фото модели", callback_data="show_photo")])
    buttons.append([InlineKeyboardButton(text="➡️ Следующее видео", callback_data="next")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


# === Data ===

# Column mapping (based on actual sheet)
COL = {
    "timestamp": 0, "video_url": 1, "video_file": 2, "author": 3,
    "views": 4, "gemini_score": 5, "status": 6,
    "model_ref": 7, "original_srt": 8, "hebrew_srt": 9,
}


async def load_sheet_data() -> list[list[str]]:
    """Load all rows from the sheet."""
    rows = await sheets_client.read_sheet(SHEET_ID, f"'{SHEET_NAME}'!A1:Z5000")
    return rows


def detect_columns(headers: list[str]) -> dict:
    """Auto-detect columns from the header row."""
    mapping = {}
    h_lower = [h.lower().strip() for h in headers]
    col_patterns = {
        "video_url": ["video url", "video_url", "url", "link"],
        "video_file": ["video file", "video_file", "file"],
        "author": ["author", "account", "username"],
        "views": ["views", "view_count"],
        "gemini_score": ["gemini_score", "gemini score", "score"],
        "status": ["status", "phase"],
        "model_ref": ["model reference link", "model_ref", "photo_url", "model photo"],
        "original_srt": ["original srt", "original_srt", "srt_url"],
        "hebrew_srt": ["hebrew srt", "hebrew_srt"],
    }
    for key, patterns in col_patterns.items():
        for p in patterns:
            if p in h_lower:
                mapping[key] = h_lower.index(p)
                break
    return mapping


def get_cell(row: list[str], cols: dict, key: str) -> str:
    idx = cols.get(key)
    if idx is not None and idx < len(row):
        return row[idx].strip()
    return ""


async def load_pending(limit: int) -> tuple[dict, list[tuple[int, list[str]]]]:
    """Load videos for review: score >= 65, not yet processed."""
    rows = await load_sheet_data()
    if len(rows) < 2:
        return {}, []

    cols = detect_columns(rows[0])
    pending = []
    for i, row in enumerate(rows[1:], start=2):
        status = get_cell(row, cols, "status").lower()
        if status in ("rejected", "done", "exported", "completed"):
            continue
        # Must have a score
        score_str = get_cell(row, cols, "gemini_score")
        if score_str:
            try:
                if float(score_str) < 65:
                    continue
            except ValueError:
                pass

        pending.append((i, row))  # i = sheet row number
        if len(pending) >= limit:
            break

    return cols, pending


def format_card(cols: dict, row: list[str], idx: int, total: int) -> str:
    author = get_cell(row, cols, "author") or "?"
    views = get_cell(row, cols, "views")
    score = get_cell(row, cols, "gemini_score")
    url = get_cell(row, cols, "video_url")
    status = get_cell(row, cols, "status")
    has_srt = bool(get_cell(row, cols, "original_srt"))
    has_photo = bool(get_cell(row, cols, "model_ref"))

    lines = [f"🎬 *Видео {idx + 1}/{total}*\n"]
    lines.append(f"👤 {author}")
    if views:
        lines.append(f"👁 {views} просмотров")
    if score:
        lines.append(f"⭐ Gemini: {score}")
    if status:
        lines.append(f"📝 `{status}`")
    lines.append(f"📝 SRT: {'✅' if has_srt else '⏳'}")
    lines.append(f"📸 Фото: {'✅' if has_photo else '⏳'}")
    if url:
        lines.append(f"\n🔗 {url}")
    return "\n".join(lines)


# === Handlers ===

@dp.message(CommandStart())
async def cmd_start(msg: Message):
    if not is_allowed(msg.from_user.id):
        return await msg.answer("⛔ Нет доступа.")
    await msg.answer(
        "🎬 *UGC Video Bot*\n\n"
        "Нажми *📋 Новые видео* чтобы начать.",
        reply_markup=main_kb(), parse_mode="Markdown",
    )


@dp.message(Command("help"))
@dp.message(F.text == "ℹ️ Помощь")
async def cmd_help(msg: Message):
    if not is_allowed(msg.from_user.id):
        return
    await msg.answer(
        "📖 *Как работать:*\n\n"
        "1. *📋 Новые видео* → выбери 5/10/20\n"
        "2. Видео по одному:\n"
        "   ✅ Одобрить → кнопки действий:\n"
        "     📝 *SRT* — n8n скачает видео, сделает Whisper,\n"
        "     переведёт на иврит, зальёт в Drive\n"
        "     📸 *Фото* — n8n извлечёт кадр, сгенерит\n"
        "     фото модели для motion control\n"
        "   ❌ Отклонить → следующее\n\n"
        "🎬 *Перевод видео* — отправь своё видео,\n"
        "   получи SRT (оригинал + иврит перевод)\n\n"
        "📊 *Статус* — общая статистика",
        parse_mode="Markdown",
    )


@dp.message(F.text == "📋 Новые видео")
@dp.message(Command("review"))
async def cmd_review(msg: Message):
    if not is_allowed(msg.from_user.id):
        return
    await msg.answer("Сколько видео показать?", reply_markup=count_kb())


@dp.callback_query(F.data.startswith("count:"))
async def cb_count(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    limit = int(callback.data.split(":")[1])
    await callback.answer()
    status_msg = await callback.message.edit_text(f"⏳ Загружаю {limit} видео...")

    cols, pending = await load_pending(limit)
    if not pending:
        return await status_msg.edit_text("📋 Нет новых видео. Парсинг каждые 6ч — проверь позже.")

    sessions[callback.from_user.id] = {"cols": cols, "rows": pending, "index": 0}
    await _send_current(callback.from_user.id, status_msg)


async def _send_current(uid: int, edit_msg=None):
    """Send the current video."""
    s = sessions.get(uid)
    if not s:
        return

    idx = s["index"]
    rows = s["rows"]
    cols = s["cols"]

    if idx >= len(rows):
        msg = f"✅ Все {len(rows)} видео просмотрены!"
        if edit_msg:
            return await edit_msg.edit_text(msg)
        return await bot.send_message(uid, msg, reply_markup=main_kb())

    _, row = rows[idx]
    text = format_card(cols, row, idx, len(rows))
    kb = review_kb(idx, len(rows))

    # Try sending video
    video_url = get_cell(row, cols, "video_url")
    if video_url:
        if edit_msg:
            try:
                await edit_msg.delete()
            except Exception:
                pass
        try:
            await bot.send_video(uid, video=video_url, caption=text, parse_mode="Markdown", reply_markup=kb)
            return
        except Exception:
            pass

    if edit_msg:
        try:
            await edit_msg.edit_text(text, reply_markup=kb, parse_mode="Markdown", disable_web_page_preview=True)
            return
        except Exception:
            pass
    await bot.send_message(uid, text, reply_markup=kb, parse_mode="Markdown", disable_web_page_preview=True)


# --- Approve / Reject / Next ---

@dp.callback_query(F.data == "ok")
async def cb_ok(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    idx = s["index"]
    _, row = s["rows"][idx]
    cols = s["cols"]
    has_srt = bool(get_cell(row, cols, "original_srt"))
    has_photo = bool(get_cell(row, cols, "model_ref"))

    await callback.answer("✅ Одобрено!")
    await callback.message.edit_reply_markup(reply_markup=action_kb(has_srt, has_photo))


@dp.callback_query(F.data == "no")
async def cb_no(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    await callback.answer("❌ Отклонено")
    s["index"] += 1
    try:
        await callback.message.delete()
    except Exception:
        pass
    await _send_current(callback.from_user.id)


@dp.callback_query(F.data == "next")
async def cb_next(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    s["index"] += 1
    await callback.answer()
    try:
        await callback.message.delete()
    except Exception:
        pass
    await _send_current(callback.from_user.id)


# --- SRT ---

@dp.callback_query(F.data == "srt")
async def cb_srt(callback: CallbackQuery):
    """Trigger the n8n Transcriber -> wait for result -> send SRT files to chat."""
    if not is_allowed(callback.from_user.id):
        return
    await callback.answer()

    status_msg = await bot.send_message(
        callback.from_user.id,
        "⏳ Запускаю n8n Transcriber...\n"
        "WF скачает видео → Whisper → SRT → перевод на иврит → Drive.\n"
        "Это может занять 1-3 минуты."
    )

    result = await n8n_client.execute_workflow(WF_TRANSCRIBER)
    if result.get("error"):
        await status_msg.edit_text(f"❌ Ошибка: `{result.get('detail', '?')[:300]}`", parse_mode="Markdown")
        return

    exec_id = result.get("id", "?")
    await status_msg.edit_text(
        f"✅ Transcriber запущен! (`{exec_id}`)\n⏳ Жду результат...",
        parse_mode="Markdown",
    )

    # Poll for SRT links in the sheet (max 3 min)
    s = sessions.get(callback.from_user.id)
    if not s:
        return

    row_num, _ = s["rows"][s["index"]]
    cols = s["cols"]
    orig_srt = ""
    heb_srt = ""

    for attempt in range(18):  # 18 * 10s = 3 min
        await asyncio.sleep(10)
        try:
            rows = await load_sheet_data()
            if row_num - 1 < len(rows):
                fresh_row = rows[row_num - 1]
                cols = detect_columns(rows[0])
                orig_srt = get_cell(fresh_row, cols, "original_srt")
                heb_srt = get_cell(fresh_row, cols, "hebrew_srt")
                if orig_srt or heb_srt:
                    break
        except Exception:
            pass

    if orig_srt or heb_srt:
        lines = ["✅ *SRT готов!*\n"]
        if orig_srt:
            lines.append(f"🔤 Оригинал: [Скачать]({orig_srt})")
        if heb_srt:
            lines.append(f"🇮🇱 Иврит: [Скачать]({heb_srt})")
        await status_msg.edit_text("\n".join(lines), parse_mode="Markdown", disable_web_page_preview=True)

        # Try to download and send SRT files directly to chat
        try:
            import aiohttp
            async with aiohttp.ClientSession() as http_session:
                for label, url in [("Original", orig_srt), ("Hebrew", heb_srt)]:
                    if not url:
                        continue
                    # Convert Drive link to direct download
                    dl_url = url
                    if "drive.google.com" in url:
                        file_id = url.split("/d/")[1].split("/")[0] if "/d/" in url else ""
                        if file_id:
                            dl_url = f"https://www.googleapis.com/drive/v3/files/{file_id}?alt=media"
                    from google.oauth2 import service_account
                    from google.auth.transport.requests import Request
                    sa_creds = service_account.Credentials.from_service_account_file(
                        SA_KEY_PATH,
                        scopes=["https://www.googleapis.com/auth/drive.readonly"]
                    )
                    sa_creds.refresh(Request())
                    headers = {"Authorization": f"Bearer {sa_creds.token}"}
                    async with http_session.get(dl_url, headers=headers) as resp:
                        if resp.status == 200:
                            content = await resp.read()
                            from aiogram.types import BufferedInputFile
                            doc = BufferedInputFile(content, filename=f"{label}.srt")
                            await bot.send_document(callback.from_user.id, doc, caption=f"📝 {label}.srt")
        except Exception as e:
            logger.error(f"Failed to send SRT files: {e}")
    else:
        await status_msg.edit_text(
            f"⏳ SRT ещё не готов (3 мин прошло).\n"
            f"Нажми *📝 Показать SRT ссылки* позже.",
            parse_mode="Markdown",
        )

    # Action buttons
    has_photo = bool(get_cell(s["rows"][s["index"]][1], s["cols"], "model_ref")) if s else False
    buttons = [
        [InlineKeyboardButton(text="📝 Показать SRT ссылки", callback_data="show_srt")],
    ]
    if not has_photo:
        buttons.append([InlineKeyboardButton(text="📸 Сгенерировать фото модели", callback_data="photo")])
    else:
        buttons.append([InlineKeyboardButton(text="📸 Показать фото / 🔄 Перегенерить", callback_data="show_photo")])
    buttons.append([InlineKeyboardButton(text="➡️ Следующее видео", callback_data="next")])
    await bot.send_message(callback.from_user.id, "Что дальше?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@dp.callback_query(F.data == "show_srt")
async def cb_show_srt(callback: CallbackQuery):
    """Re-read the sheet and show SRT links for the current video."""
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    await callback.answer()
    status_msg = await bot.send_message(callback.from_user.id, "⏳ Проверяю таблицу...")

    # Reload sheet to get fresh data
    rows = await load_sheet_data()
    if len(rows) < 2:
        return await status_msg.edit_text("⚠️ Таблица пуста")

    cols = detect_columns(rows[0])
    row_num, _ = s["rows"][s["index"]]

    if row_num - 1 < len(rows):
        fresh_row = rows[row_num - 1]  # row_num is 1-based including header
        orig_srt = get_cell(fresh_row, cols, "original_srt")
        heb_srt = get_cell(fresh_row, cols, "hebrew_srt")

        if orig_srt or heb_srt:
            lines = ["📝 *SRT файлы:*\n"]
            if orig_srt:
                lines.append(f"🔤 [Оригинал]({orig_srt})")
            if heb_srt:
                lines.append(f"🇮🇱 [Иврит]({heb_srt})")
            await status_msg.edit_text("\n".join(lines), parse_mode="Markdown", disable_web_page_preview=True)
        else:
            await status_msg.edit_text(
                "⏳ SRT ещё не готов.\n"
                "Transcriber может ещё работать — попробуй через минуту."
            )
    else:
        await status_msg.edit_text("⚠️ Не нашёл строку в таблице")

    # Keep action buttons
    await bot.send_message(
        callback.from_user.id, "Что дальше?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Обновить SRT", callback_data="show_srt")],
            [InlineKeyboardButton(text="📸 Фото модели", callback_data="photo")],
            [InlineKeyboardButton(text="➡️ Следующее видео", callback_data="next")],
        ]),
    )


# --- Photo ---

@dp.callback_query(F.data == "photo")
async def cb_photo(callback: CallbackQuery):
    """Trigger the n8n Model Ref WF -> wait -> send the photo to chat."""
    if not is_allowed(callback.from_user.id):
        return
    await callback.answer()

    status_msg = await bot.send_message(
        callback.from_user.id,
        "⏳ Генерирую фото модели...\n"
        "WF извлечёт кадр → Gemini → фото модели → Drive.\n"
        "Это может занять 1-2 минуты."
    )

    result = await n8n_client.execute_workflow(WF_MODEL_REF)
    if result.get("error"):
        await status_msg.edit_text(f"❌ Ошибка: `{result.get('detail', '?')[:300]}`", parse_mode="Markdown")
        return

    await status_msg.edit_text("✅ Генерация запущена! ⏳ Жду результат...")

    # Poll for photo in sheet
    s = sessions.get(callback.from_user.id)
    if not s:
        return

    row_num, _ = s["rows"][s["index"]]
    photo_url = ""

    for attempt in range(12):  # 12 * 10s = 2 min
        await asyncio.sleep(10)
        try:
            rows = await load_sheet_data()
            if row_num - 1 < len(rows):
                cols = detect_columns(rows[0])
                fresh_row = rows[row_num - 1]
                photo_url = get_cell(fresh_row, cols, "model_ref")
                if photo_url:
                    break
        except Exception:
            pass

    if photo_url:
        await status_msg.edit_text("✅ Фото готово!")
        # Send photo to chat
        await _send_photo_to_chat(callback.from_user.id, photo_url)
        # Regen button
        await bot.send_message(
            callback.from_user.id, "Что дальше?",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="🔄 Перегенерить фото", callback_data="photo")],
                [InlineKeyboardButton(text="📝 SRT", callback_data="srt")],
                [InlineKeyboardButton(text="➡️ Следующее видео", callback_data="next")],
            ]),
        )
    else:
        await status_msg.edit_text(
            "⏳ Фото ещё не готово. Нажми кнопку ниже позже.",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="📸 Показать фото", callback_data="show_photo")],
                [InlineKeyboardButton(text="➡️ Следующее видео", callback_data="next")],
            ]),
        )


async def _send_photo_to_chat(uid: int, drive_url: str):
    """Download photo from Drive and send to chat."""
    try:
        import aiohttp
        from google.oauth2 import service_account
        from google.auth.transport.requests import Request
        from aiogram.types import BufferedInputFile

        file_id = ""
        if "/d/" in drive_url:
            file_id = drive_url.split("/d/")[1].split("/")[0]
        elif "id=" in drive_url:
            file_id = drive_url.split("id=")[1].split("&")[0]

        if not file_id:
            await bot.send_message(uid, f"📸 [Фото модели]({drive_url})", parse_mode="Markdown", disable_web_page_preview=True)
            return

        dl_url = f"https://www.googleapis.com/drive/v3/files/{file_id}?alt=media"
        sa_creds = service_account.Credentials.from_service_account_file(
            SA_KEY_PATH,
            scopes=["https://www.googleapis.com/auth/drive.readonly"]
        )
        sa_creds.refresh(Request())

        async with aiohttp.ClientSession() as session:
            async with session.get(dl_url, headers={"Authorization": f"Bearer {sa_creds.token}"}) as resp:
                if resp.status == 200:
                    content = await resp.read()
                    ct = resp.headers.get("Content-Type", "image/png")
                    ext = "png" if "png" in ct else "jpg"
                    photo = BufferedInputFile(content, filename=f"model_photo.{ext}")
                    await bot.send_photo(uid, photo, caption="📸 Фото модели для motion control")
                    return

        await bot.send_message(uid, f"📸 [Фото модели]({drive_url})", parse_mode="Markdown", disable_web_page_preview=True)
    except Exception as e:
        logger.error(f"Failed to send photo: {e}")
        await bot.send_message(uid, f"📸 [Фото модели]({drive_url})", parse_mode="Markdown", disable_web_page_preview=True)


@dp.callback_query(F.data == "show_photo")
async def cb_show_photo(callback: CallbackQuery):
    """Re-read the sheet and show the model photo in chat."""
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    await callback.answer()
    status_msg = await bot.send_message(callback.from_user.id, "⏳ Проверяю таблицу...")

    rows = await load_sheet_data()
    if len(rows) < 2:
        return await status_msg.edit_text("⚠️ Таблица пуста")

    cols = detect_columns(rows[0])
    row_num, _ = s["rows"][s["index"]]

    if row_num - 1 < len(rows):
        fresh_row = rows[row_num - 1]
        photo_url = get_cell(fresh_row, cols, "model_ref")

        if photo_url:
            await status_msg.edit_text("✅ Фото найдено!")
            await _send_photo_to_chat(callback.from_user.id, photo_url)
        else:
            await status_msg.edit_text("⏳ Фото ещё не готово. Попробуй через минуту.")
    else:
        await status_msg.edit_text("⚠️ Не нашёл строку")

    await bot.send_message(
        callback.from_user.id, "Что дальше?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🔄 Перегенерить фото", callback_data="photo")],
            [InlineKeyboardButton(text="📝 SRT", callback_data="show_srt")],
            [InlineKeyboardButton(text="➡️ Следующее видео", callback_data="next")],
        ]),
    )


@dp.callback_query(F.data == "noop")
async def cb_noop(callback: CallbackQuery):
    await callback.answer()


# === Video Translation Feature ===

@dp.message(F.text == "🎬 Перевод видео")
@dp.message(Command("translate"))
async def cmd_translate(msg: Message):
    """Start translation mode — user sends a video, receives SRT."""
    if not is_allowed(msg.from_user.id):
        return
    translate_waiting.add(msg.from_user.id)
    await msg.answer(
        "🎬 *Перевод видео*\n\n"
        "Отправь видео (файлом или обычным видео) — я сделаю:\n"
        "1️⃣ Транскрипцию (Whisper)\n"
        "2️⃣ Перевод субтитров на иврит\n"
        "3️⃣ Отправлю оба .srt файла\n\n"
        "⏳ Жду видео...",
        parse_mode="Markdown",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❌ Отмена", callback_data="cancel_translate")],
        ]),
    )


@dp.callback_query(F.data == "cancel_translate")
async def cb_cancel_translate(callback: CallbackQuery):
    translate_waiting.discard(callback.from_user.id)
    await callback.answer("Отменено")
    await callback.message.edit_text("❌ Перевод отменён.")


@dp.message(F.video | F.document | F.video_note)
async def handle_video_for_translate(msg: Message):
    """Receive a video from the user -> download -> POST to the n8n webhook -> n8n does Whisper + translation -> sends SRT back to chat."""
    if not is_allowed(msg.from_user.id):
        return
    if msg.from_user.id not in translate_waiting:
        return  # Not in translate mode

    translate_waiting.discard(msg.from_user.id)

    # Determine file
    if msg.video:
        file_obj = msg.video
        file_name = msg.video.file_name or "video.mp4"
    elif msg.document:
        mime = msg.document.mime_type or ""
        if not mime.startswith(("video/", "audio/")):
            await msg.answer("⚠️ Отправь именно видео-файл.")
            translate_waiting.add(msg.from_user.id)
            return
        file_obj = msg.document
        file_name = msg.document.file_name or "video.mp4"
    elif msg.video_note:
        file_obj = msg.video_note
        file_name = "videonote.mp4"
    else:
        return

    # Check file size (Telegram Bot API limit: 20MB for download)
    if file_obj.file_size and file_obj.file_size > 20 * 1024 * 1024:
        await msg.answer(
            "⚠️ Файл слишком большой (>20MB). Telegram Bot API не может скачать.\n"
            "Сожми видео или отправь файлом поменьше."
        )
        return

    status_msg = await msg.answer("⏳ Скачиваю видео и отправляю на обработку...")

    try:
        # Download video from Telegram
        file = await bot.get_file(file_obj.file_id)
        with tempfile.NamedTemporaryFile(suffix=os.path.splitext(file_name)[1] or ".mp4") as tmp:
            await bot.download_file(file.file_path, tmp.name)

            # Send video to n8n webhook as multipart with chat_id
            await status_msg.edit_text(
                "⏳ Обработка в n8n...\n"
                "Whisper транскрипция → перевод на иврит.\n"
                "Результат придёт в этот чат (1-3 мин)."
            )

            async with aiohttp.ClientSession() as session:
                with open(tmp.name, "rb") as f:
                    form = aiohttp.FormData()
                    form.add_field("data", f, filename=file_name, content_type="video/mp4")
                    webhook_url = f"{N8N_TRANSLATE_WEBHOOK}?chat_id={msg.from_user.id}"
                    async with session.post(webhook_url, data=form) as resp:
                        if resp.status != 200:
                            text = await resp.text()
                            await status_msg.edit_text(f"❌ n8n ошибка: {resp.status}\n{text[:200]}")
                            return

        await status_msg.edit_text(
            "✅ *Видео отправлено на обработку!*\n\n"
            "n8n делает Whisper → перевод на иврит.\n"
            "SRT файлы придут в этот чат через 1-3 мин.\n\n"
            "Нажми *🎬 Перевод видео* чтобы перевести ещё.",
            parse_mode="Markdown",
        )

    except Exception as e:
        logger.error(f"Translation error: {e}", exc_info=True)
        await status_msg.edit_text(f"❌ Ошибка: {str(e)[:300]}")


# --- Status ---

@dp.message(F.text == "📊 Статус")
@dp.message(Command("status"))
async def cmd_status(msg: Message):
    if not is_allowed(msg.from_user.id):
        return
    status_msg = await msg.answer("⏳ Загружаю...")

    rows = await load_sheet_data()
    if len(rows) < 2:
        return await status_msg.edit_text("📋 Таблица пуста")

    cols = detect_columns(rows[0])
    data = rows[1:]
    total = len(data)

    with_score = sum(1 for r in data if get_cell(r, cols, "gemini_score"))
    passed = 0
    for r in data:
        try:
            if float(get_cell(r, cols, "gemini_score") or 0) >= 65:
                passed += 1
        except ValueError:
            pass
    with_srt = sum(1 for r in data if get_cell(r, cols, "original_srt"))
    with_photo = sum(1 for r in data if get_cell(r, cols, "model_ref"))

    # Last finder run
    finder_info = ""
    execs = await n8n_client.get_executions(WF_FINDER, limit=1)
    if execs:
        ex = execs[0]
        st = "✅" if ex.get("finished") else "⏳"
        started = ex.get("startedAt", "?")[:16].replace("T", " ")
        finder_info = f"\n🔄 Последний парсинг: {st} {started}"

    await status_msg.edit_text(
        f"📊 *UGC Video*\n\n"
        f"📦 Всего: {total}\n"
        f"⭐ Оценено: {with_score}\n"
        f"✅ Прошли фильтр (≥65): {passed}\n"
        f"📝 SRT готов: {with_srt}\n"
        f"📸 Фото готово: {with_photo}"
        f"{finder_info}",
        parse_mode="Markdown",
    )


async def main():
    logger.info("UGC Video Bot starting...")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
