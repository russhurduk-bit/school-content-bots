"""
Carousel Bot — an aiogram wrapper around n8n workflows.

The bot shows carousels pulled from Google Sheets and triggers n8n for processing.

Sheet columns (Pipeline v2):
Carousel ID | Source URL | Author | Engagement | Slides Count |
Original Folder | Hebrew Folder | OCR Status | Translation Status |
Generation Status | QC Score | Status | Error | Timestamp

Flow:
1. Operator picks 5/10/20
2. Carousels shown one by one with info
3. Approve -> buttons:
   Translate (OCR + translation) — triggers n8n
   Generate images — triggers the n8n generator
   Show Drive folders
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
from dotenv import load_dotenv

load_dotenv()
sys.path.insert(0, os.path.dirname(__file__))
import n8n_client
import sheets_client

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(name)s] %(levelname)s: %(message)s")
logger = logging.getLogger("carousel_bot")

BOT_TOKEN = os.environ.get("CAROUSEL_BOT_TOKEN", "")
OWNER_ID = int(os.environ.get("OWNER_ID", "0"))
SHEET_ID = os.environ.get("CAROUSEL_SHEET_ID", "")
SHEET_NAME = "Pipeline v2"
SA_KEY_PATH = os.environ.get("GOOGLE_SA_KEY", "service-account.json")
BRAND_NAME = os.environ.get("BRAND_NAME", "Your Brand")

# n8n Workflow IDs — Carousel Pipeline
WF_OCR = os.environ.get("WF_CAROUSEL_OCR", "")
WF_TRANSLATOR = os.environ.get("WF_CAROUSEL_TRANSLATOR", "")
WF_GENERATOR = os.environ.get("WF_CAROUSEL_GENERATOR", "")
WF_QC_EXPORT = os.environ.get("WF_QC_EXPORT", "")

ALLOWED_IDS: set[int] = set()
_raw = os.environ.get("CAROUSEL_ALLOWED_IDS", "")
if _raw:
    ALLOWED_IDS = {int(x.strip()) for x in _raw.split(",") if x.strip()}
if OWNER_ID:
    ALLOWED_IDS.add(OWNER_ID)

bot = Bot(token=BOT_TOKEN)
dp = Dispatcher()
sessions: dict[int, dict] = {}


def is_allowed(user_id: int) -> bool:
    if not ALLOWED_IDS:
        return True
    return user_id in ALLOWED_IDS


# === Column detection ===
# Real headers: Carousel ID, Source URL, Author, Engagement, Slides Count,
# Original Folder, Hebrew Folder, OCR Status, Translation Status,
# Generation Status, QC Score, Status, Error, Timestamp

COL_PATTERNS = {
    "id": ["carousel id", "id"],
    "source_url": ["source url", "source_url", "url"],
    "author": ["author", "account", "username"],
    "engagement": ["engagement"],
    "slides": ["slides count", "slides_count", "slides"],
    "orig_folder": ["original folder", "original_folder"],
    "hebrew_folder": ["hebrew folder", "hebrew_folder"],
    "ocr_status": ["ocr status", "ocr_status"],
    "translation_status": ["translation status", "translation_status"],
    "generation_status": ["generation status", "generation_status"],
    "qc_score": ["qc score", "qc_score"],
    "status": ["status"],
    "error": ["error"],
}


def detect_columns(headers: list[str]) -> dict:
    mapping = {}
    h_lower = [h.lower().strip() for h in headers]
    for key, patterns in COL_PATTERNS.items():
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


# === Keyboards ===

def main_kb() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="📋 Новые карусели"), KeyboardButton(text="📊 Статус")],
            [KeyboardButton(text="ℹ️ Помощь")],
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


def action_kb(cols: dict, row: list[str]) -> InlineKeyboardMarkup:
    ocr = get_cell(row, cols, "ocr_status")
    trans = get_cell(row, cols, "translation_status")
    gen = get_cell(row, cols, "generation_status")
    orig_folder = get_cell(row, cols, "orig_folder")
    heb_folder = get_cell(row, cols, "hebrew_folder")

    buttons = []

    # OCR + Translation
    if ocr != "done" and trans != "done":
        buttons.append([InlineKeyboardButton(text="🔄 Перевести (OCR → иврит)", callback_data="translate")])
    else:
        buttons.append([InlineKeyboardButton(text="✅ Перевод готов", callback_data="noop")])

    # Generation
    if gen != "done":
        buttons.append([InlineKeyboardButton(text="🎨 Сгенерировать картинки", callback_data="generate")])
    else:
        buttons.append([InlineKeyboardButton(text="📸 Показать картинки / Перегенерить", callback_data="show_images")])

    # Drive folders
    folder_btns = []
    if orig_folder:
        folder_btns.append(InlineKeyboardButton(text="📁 Оригинал", url=orig_folder))
    if heb_folder:
        folder_btns.append(InlineKeyboardButton(text="📁 Иврит", url=heb_folder))
    if folder_btns:
        buttons.append(folder_btns)

    buttons.append([InlineKeyboardButton(text="🔄 Обновить статус", callback_data="refresh")])
    buttons.append([InlineKeyboardButton(text="➡️ Следующая карусель", callback_data="next")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


# === Data ===

async def load_sheet_data() -> list[list[str]]:
    return await sheets_client.read_sheet(SHEET_ID, f"'{SHEET_NAME}'!A1:Z5000")


async def load_pending(limit: int) -> tuple[dict, list[tuple[int, list[str]]]]:
    rows = await load_sheet_data()
    if len(rows) < 2:
        return {}, []
    cols = detect_columns(rows[0])
    pending = []
    for i, row in enumerate(rows[1:], start=2):
        status = get_cell(row, cols, "status").lower()
        if status in ("rejected", "exported", "done"):
            continue
        pending.append((i, row))
        if len(pending) >= limit:
            break
    return cols, pending


def format_card(cols: dict, row: list[str], idx: int, total: int) -> str:
    cid = get_cell(row, cols, "id")
    author = get_cell(row, cols, "author") or "?"
    slides = get_cell(row, cols, "slides")
    engagement = get_cell(row, cols, "engagement")
    source = get_cell(row, cols, "source_url")
    status = get_cell(row, cols, "status")
    ocr = get_cell(row, cols, "ocr_status")
    trans = get_cell(row, cols, "translation_status")
    gen = get_cell(row, cols, "generation_status")
    qc = get_cell(row, cols, "qc_score")
    error = get_cell(row, cols, "error")

    lines = [f"🎠 *Карусель {idx + 1}/{total}* (#{cid})\n"]
    lines.append(f"👤 {author}")
    if slides:
        lines.append(f"🖼 Слайдов: {slides}")
    if engagement:
        lines.append(f"💬 Engagement: {engagement}")
    lines.append(f"📝 Статус: `{status}`")
    lines.append(f"🔍 OCR: `{ocr}`")
    lines.append(f"🔄 Перевод: `{trans}`")
    lines.append(f"🎨 Генерация: `{gen}`")
    if qc:
        lines.append(f"⭐ QC: {qc}")
    if error:
        lines.append(f"⚠️ Ошибка: {error}")
    if source:
        lines.append(f"\n🔗 {source}")
    return "\n".join(lines)


# === Handlers ===

@dp.message(CommandStart())
async def cmd_start(msg: Message):
    if not is_allowed(msg.from_user.id):
        return await msg.answer("⛔ Нет доступа.")
    await msg.answer(
        "🎠 *Carousel Bot*\n\n"
        "Нажми *📋 Новые карусели* чтобы начать.",
        reply_markup=main_kb(), parse_mode="Markdown",
    )


@dp.message(Command("help"))
@dp.message(F.text == "ℹ️ Помощь")
async def cmd_help(msg: Message):
    if not is_allowed(msg.from_user.id):
        return
    await msg.answer(
        "📖 *Как работать:*\n\n"
        "1. *📋 Новые карусели* → выбери 5/10/20\n"
        "2. По одной:\n"
        "   ✅ Одобрить → кнопки:\n"
        "     🔄 *Перевести* — n8n сделает OCR + перевод на иврит\n"
        "     🎨 *Сгенерировать* — n8n перегенерит\n"
        "     картинки\n"
        "     📁 *Папки Drive* — оригинал и иврит\n"
        "   ❌ Отклонить → следующая\n\n"
        "📊 *Статус* — общая статистика",
        parse_mode="Markdown",
    )


@dp.message(F.text == "📋 Новые карусели")
@dp.message(Command("review"))
async def cmd_review(msg: Message):
    if not is_allowed(msg.from_user.id):
        return
    await msg.answer("Сколько каруселей показать?", reply_markup=count_kb())


@dp.callback_query(F.data.startswith("count:"))
async def cb_count(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    limit = int(callback.data.split(":")[1])
    await callback.answer()
    status_msg = await callback.message.edit_text(f"⏳ Загружаю {limit} каруселей...")

    cols, pending = await load_pending(limit)
    if not pending:
        return await status_msg.edit_text("📋 Нет новых каруселей. Парсинг работает по расписанию.")

    sessions[callback.from_user.id] = {"cols": cols, "rows": pending, "index": 0}
    await _send_current(callback.from_user.id, status_msg)


async def _send_current(uid: int, edit_msg=None):
    s = sessions.get(uid)
    if not s:
        return

    idx = s["index"]
    rows = s["rows"]
    cols = s["cols"]

    if idx >= len(rows):
        msg = f"✅ Все {len(rows)} каруселей просмотрены!"
        if edit_msg:
            return await edit_msg.edit_text(msg)
        return await bot.send_message(uid, msg, reply_markup=main_kb())

    _, row = rows[idx]
    text = format_card(cols, row, idx, len(rows))
    kb = review_kb(idx, len(rows))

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

    _, row = s["rows"][s["index"]]
    await callback.answer("✅ Одобрено!")
    await callback.message.edit_reply_markup(reply_markup=action_kb(s["cols"], row))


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


# --- Translate (OCR + Hebrew) ---

@dp.callback_query(F.data == "translate")
async def cb_translate(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    await callback.answer()
    status_msg = await bot.send_message(
        callback.from_user.id,
        "⏳ Запускаю перевод...\n"
        "1️⃣ OCR — распознаю текст на слайдах\n"
        "2️⃣ Перевод на иврит\n"
        "Может занять 2-5 минут."
    )
    # Step 1: OCR
    result = await n8n_client.execute_workflow(WF_OCR)
    if result.get("error"):
        await status_msg.edit_text(f"❌ OCR ошибка: `{result.get('detail', '?')[:200]}`", parse_mode="Markdown")
        return

    await status_msg.edit_text("✅ OCR запущен!\n⏳ Запускаю перевод на иврит...")

    # Step 2: Translate
    result = await n8n_client.execute_workflow(WF_TRANSLATOR)
    if result.get("error"):
        await status_msg.edit_text(f"❌ Ошибка: `{result.get('detail', '?')[:300]}`", parse_mode="Markdown")
    else:
        await status_msg.edit_text(
            f"✅ Запущен! (`{result.get('id', '?')}`)\n\n"
            f"Нажми 🔄 *Обновить статус* через пару минут.",
            parse_mode="Markdown",
        )


# --- Generate ---

@dp.callback_query(F.data == "generate")
async def cb_generate(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    await callback.answer()
    status_msg = await bot.send_message(
        callback.from_user.id,
        "⏳ Запускаю генерацию картинок...\n"
        f"Генератор создаст слайды с ивритом + бренд {BRAND_NAME}."
    )
    result = await n8n_client.execute_workflow(WF_GENERATOR)
    if result.get("error"):
        await status_msg.edit_text(f"❌ Ошибка: `{result.get('detail', '?')[:300]}`", parse_mode="Markdown")
    else:
        await status_msg.edit_text(
            f"✅ Генерация запущена! (`{result.get('id', '?')}`)\n\n"
            f"Когда будет готово — нажми *📸 Показать картинки*.",
            parse_mode="Markdown",
        )
        await bot.send_message(
            callback.from_user.id, "Что дальше?",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="📸 Показать картинки", callback_data="show_images")],
                [InlineKeyboardButton(text="🔄 Обновить статус", callback_data="refresh")],
                [InlineKeyboardButton(text="➡️ Следующая карусель", callback_data="next")],
            ]),
        )


# --- Refresh ---

@dp.callback_query(F.data == "refresh")
async def cb_refresh(callback: CallbackQuery):
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    await callback.answer("🔄 Обновляю...")

    # Reload sheet
    rows = await load_sheet_data()
    if len(rows) < 2:
        return await callback.message.edit_text("⚠️ Таблица пуста")

    cols = detect_columns(rows[0])
    s["cols"] = cols

    row_num, _ = s["rows"][s["index"]]
    if row_num - 1 < len(rows):
        fresh_row = rows[row_num - 1]
        s["rows"][s["index"]] = (row_num, fresh_row)
        text = format_card(cols, fresh_row, s["index"], len(s["rows"]))
        try:
            await callback.message.edit_text(
                text, reply_markup=action_kb(cols, fresh_row),
                parse_mode="Markdown", disable_web_page_preview=True,
            )
        except Exception:
            pass


@dp.callback_query(F.data == "noop")
async def cb_noop(callback: CallbackQuery):
    await callback.answer()


# --- Show images + per-slide regen ---

async def _list_drive_folder_images(folder_url: str) -> list[dict]:
    """List images in a Google Drive folder. Returns [{id, name, mimeType}]."""
    import aiohttp
    from google.oauth2 import service_account
    from google.auth.transport.requests import Request

    folder_id = ""
    if "/folders/" in folder_url:
        folder_id = folder_url.split("/folders/")[1].split("?")[0].split("/")[0]
    if not folder_id:
        return []

    sa_creds = service_account.Credentials.from_service_account_file(
        SA_KEY_PATH,
        scopes=["https://www.googleapis.com/auth/drive.readonly"]
    )
    sa_creds.refresh(Request())

    url = f"https://www.googleapis.com/drive/v3/files?q='{folder_id}'+in+parents+and+mimeType+contains+'image'&fields=files(id,name,mimeType)&orderBy=name"
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers={"Authorization": f"Bearer {sa_creds.token}"}) as resp:
            if resp.status == 200:
                data = await resp.json()
                return data.get("files", [])
    return []


async def _download_drive_file(file_id: str) -> bytes | None:
    """Download file from Drive by ID."""
    import aiohttp
    from google.oauth2 import service_account
    from google.auth.transport.requests import Request

    sa_creds = service_account.Credentials.from_service_account_file(
        SA_KEY_PATH,
        scopes=["https://www.googleapis.com/auth/drive.readonly"]
    )
    sa_creds.refresh(Request())

    url = f"https://www.googleapis.com/drive/v3/files/{file_id}?alt=media"
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers={"Authorization": f"Bearer {sa_creds.token}"}) as resp:
            if resp.status == 200:
                return await resp.read()
    return None


@dp.callback_query(F.data == "show_images")
async def cb_show_images(callback: CallbackQuery):
    """Show all generated images from Hebrew folder with per-slide regen buttons."""
    if not is_allowed(callback.from_user.id):
        return
    s = sessions.get(callback.from_user.id)
    if not s:
        return await callback.answer("Сессия истекла.", show_alert=True)

    await callback.answer()
    status_msg = await bot.send_message(callback.from_user.id, "⏳ Загружаю картинки...")

    _, row = s["rows"][s["index"]]
    cols = s["cols"]
    heb_folder = get_cell(row, cols, "hebrew_folder")
    cid = get_cell(row, cols, "id")

    if not heb_folder:
        return await status_msg.edit_text("⚠️ Нет папки с ивритом. Сначала сгенерируй картинки.")

    images = await _list_drive_folder_images(heb_folder)
    if not images:
        return await status_msg.edit_text("⚠️ Папка пуста или нет доступа.")

    await status_msg.edit_text(f"📸 Карусель #{cid} — {len(images)} слайдов:")

    # Send each image with regen button
    from aiogram.types import BufferedInputFile
    for img in sorted(images, key=lambda x: x.get("name", "")):
        try:
            content = await _download_drive_file(img["id"])
            if content:
                ext = "png" if "png" in img.get("mimeType", "") else "jpg"
                photo = BufferedInputFile(content, filename=img["name"])
                kb = InlineKeyboardMarkup(inline_keyboard=[
                    [InlineKeyboardButton(
                        text=f"🔄 Перегенерить {img['name']}",
                        callback_data=f"regen:{cid}:{img['name']}"
                    )]
                ])
                await bot.send_photo(callback.from_user.id, photo, caption=f"📷 {img['name']}", reply_markup=kb)
        except Exception as e:
            logger.error(f"Failed to send image {img['name']}: {e}")
            await bot.send_message(callback.from_user.id, f"⚠️ Не удалось загрузить {img['name']}")

    await bot.send_message(
        callback.from_user.id, "Что дальше?",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="🎨 Перегенерить ВСЕ", callback_data="generate")],
            [InlineKeyboardButton(text="🔄 Обновить статус", callback_data="refresh")],
            [InlineKeyboardButton(text="➡️ Следующая карусель", callback_data="next")],
        ]),
    )


@dp.callback_query(F.data.startswith("regen:"))
async def cb_regen_slide(callback: CallbackQuery):
    """Regenerate a single carousel slide."""
    if not is_allowed(callback.from_user.id):
        return
    parts = callback.data.split(":")
    if len(parts) < 3:
        return await callback.answer("Ошибка данных", show_alert=True)

    cid = parts[1]
    slide_name = parts[2]
    await callback.answer(f"🔄 Перегенерирую {slide_name}...")

    status_msg = await bot.send_message(
        callback.from_user.id,
        f"⏳ Перегенерирую слайд {slide_name} карусели #{cid}...\n"
        f"Запускаю генератор."
    )

    # Trigger regen WF with specific carousel and slide
    result = await n8n_client.execute_workflow(WF_GENERATOR, data={
        "carousel_id": cid,
        "slide_name": slide_name,
        "single_slide": True,
    })

    if result.get("error"):
        await status_msg.edit_text(f"❌ Ошибка: `{result.get('detail', '?')[:200]}`", parse_mode="Markdown")
    else:
        await status_msg.edit_text(
            f"✅ Перегенерация {slide_name} запущена!\n"
            f"Нажми *📸 Показать картинки* когда будет готово.",
            parse_mode="Markdown",
        )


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

    # Count by status
    statuses: dict[str, int] = {}
    ocr_done = trans_done = gen_done = 0
    for row in data:
        st = get_cell(row, cols, "status").lower() or "new"
        statuses[st] = statuses.get(st, 0) + 1
        if get_cell(row, cols, "ocr_status").lower() == "done":
            ocr_done += 1
        if get_cell(row, cols, "translation_status").lower() == "done":
            trans_done += 1
        if get_cell(row, cols, "generation_status").lower() == "done":
            gen_done += 1

    lines = [f"📊 *Carousel — {SHEET_NAME}*\n"]
    lines.append(f"📦 Всего: {total}")
    for st, cnt in sorted(statuses.items(), key=lambda x: -x[1]):
        lines.append(f"• `{st}`: {cnt}")
    lines.append(f"\n🔍 OCR: {ocr_done}/{total}")
    lines.append(f"🔄 Перевод: {trans_done}/{total}")
    lines.append(f"🎨 Генерация: {gen_done}/{total}")

    await status_msg.edit_text("\n".join(lines), parse_mode="Markdown")


async def main():
    logger.info("Carousel Bot starting...")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
