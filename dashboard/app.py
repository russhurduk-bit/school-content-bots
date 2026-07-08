"""
School Bots Dashboard — FastAPI web interface.
Shows carousel & UGC video pipelines, statuses, actions.
Detail pages for individual carousels and videos with media preview.
"""
import asyncio
import json
import os
import re
import sys
import time
import logging
from pathlib import Path

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, Response, JSONResponse
from pydantic import BaseModel

# Add parent dir for shared modules
sys.path.insert(0, str(Path(__file__).parent.parent))
from sheets_client import read_sheet, get_sheet_names, update_cell, delete_row, get_sheet_id
from n8n_client import execute_workflow, get_executions
from drive_client import (list_folder, download_file, extract_file_id, get_file_metadata,
                          create_folder, upload_file, replace_file, find_subfolder,
                          delete_file as drive_delete_file, delete_folder_recursive)
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent.parent / ".env")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CAROUSEL_SHEET = os.getenv("CAROUSEL_SHEET_ID", "")
UGC_SHEET = os.getenv("UGC_SHEET_ID", "")
DASHBOARD_BASE_URL = os.getenv("DASHBOARD_BASE_URL", "http://localhost:8000")
BRAND_NAME = os.getenv("BRAND_NAME", "Your Brand")

# n8n Workflow IDs
WF = {
    "carousel_ocr": os.getenv("WF_CAROUSEL_OCR", ""),
    "carousel_translator": os.getenv("WF_CAROUSEL_TRANSLATOR", ""),
    "carousel_generator": os.getenv("WF_CAROUSEL_GENERATOR", ""),
    "carousel_qc": os.getenv("WF_CAROUSEL_QC", ""),
    "ugc_finder": os.getenv("WF_UGC_FINDER", ""),
    "ugc_model_ref": os.getenv("WF_UGC_MODEL_REF", ""),
    "ugc_transcriber": os.getenv("WF_UGC_TRANSCRIBER", ""),
    "ugc_translate": os.getenv("WF_UGC_TRANSLATE", ""),
}

app = FastAPI(title="School Bots Dashboard")


@app.on_event("startup")
async def preload_cache():
    """Preload data on startup so first request is instant."""
    logger.info("Preloading cache...")
    try:
        await _get_carousel_data()
        await _get_ugc_data()
        logger.info("Cache preloaded OK")
    except Exception as e:
        logger.error(f"Cache preload failed: {e}")


async def _background_refresh():
    """Background task to keep cache warm."""
    while True:
        await asyncio.sleep(CACHE_TTL - 10)  # Refresh before expiry
        try:
            _invalidate()
            await _get_carousel_data()
            await _get_ugc_data()
        except Exception:
            pass


@app.on_event("startup")
async def start_background_refresh():
    asyncio.create_task(_background_refresh())

# ──────────── Cache ────────────
_cache = {}
CACHE_TTL = 300  # 5 minutes — Sheets data doesn't change that often

async def _cached(key: str, ttl: int, fetcher):
    now = time.time()
    if key in _cache and now - _cache[key]["t"] < ttl:
        return _cache[key]["v"]
    val = await fetcher()
    _cache[key] = {"v": val, "t": now}
    return val

def _invalidate(prefix: str = ""):
    keys = [k for k in _cache if k.startswith(prefix)] if prefix else list(_cache.keys())
    for k in keys:
        _cache.pop(k, None)


# ──────────── Helpers ────────────

CAROUSEL_FIELDS = [
    "Carousel ID", "Post ID", "Source URL", "Platform", "Author", "Engagement",
    "Slides Count", "Original Folder", "Hebrew Folder", "OCR Status",
    "Translation Status", "Generation Status", "QC Score", "Status",
]


# ──────────── Rate Limiter ────────────
_rate_limits: dict[str, float] = {}
RATE_LIMIT_SECONDS = 10  # min seconds between expensive operations per endpoint

def _check_rate_limit(key: str) -> bool:
    """Returns True if allowed, False if rate limited."""
    now = time.time()
    last = _rate_limits.get(key, 0)
    if now - last < RATE_LIMIT_SECONDS:
        return False
    _rate_limits[key] = now
    return True


CAROUSEL_SHEET_NAME = "Pipeline v2"
UGC_SHEET_NAME = "Found Videos"


async def _get_carousel_data() -> dict:
    async def fetch():
        sheet_name = CAROUSEL_SHEET_NAME
        rows = await read_sheet(CAROUSEL_SHEET, f"'{sheet_name}'!A1:Z1000")
        if not rows:
            return {"headers": CAROUSEL_FIELDS, "data": [], "total": 0, "sheet_name": sheet_name}
        data = []
        for i, row in enumerate(rows[1:], 1):
            item = {"_row": i + 1, "_index": i}
            for j, h in enumerate(CAROUSEL_FIELDS):
                item[h] = row[j] if j < len(row) else ""
            data.append(item)
        return {"headers": CAROUSEL_FIELDS, "data": data, "total": len(data), "sheet_name": sheet_name}
    return await _cached("carousel_data", CACHE_TTL, fetch)


async def _get_ugc_data() -> dict:
    async def fetch():
        sheet_name = UGC_SHEET_NAME
        rows = await read_sheet(UGC_SHEET, f"'{sheet_name}'!A1:Z1000")
        if not rows:
            return {"headers": [], "data": [], "total": 0, "sheet_name": sheet_name}
        headers = rows[0]
        data = []
        for i, row in enumerate(rows[1:], 1):
            item = {"_row": i + 1, "_index": i}
            for j, h in enumerate(headers):
                item[h] = row[j] if j < len(row) else ""
            data.append(item)
        return {"headers": headers, "data": data, "total": len(data), "sheet_name": sheet_name}
    return await _cached("ugc_data", CACHE_TTL, fetch)


# ──────────── API: Data ────────────

@app.get("/api/carousels")
async def api_carousels():
    d = await _get_carousel_data()
    return {"headers": d["headers"], "data": d["data"], "total": d["total"]}


@app.get("/api/carousels/{index}")
async def api_carousel_detail(index: int):
    d = await _get_carousel_data()
    for item in d["data"]:
        if item["_index"] == index:
            return {"item": item, "headers": d["headers"], "sheet_name": d["sheet_name"]}
    return JSONResponse({"error": "Not found"}, 404)


@app.get("/api/ugc")
async def api_ugc():
    d = await _get_ugc_data()
    return {"headers": d["headers"], "data": d["data"], "total": d["total"]}


@app.get("/api/ugc/{index}")
async def api_ugc_detail(index: int):
    d = await _get_ugc_data()
    for item in d["data"]:
        if item["_index"] == index:
            return {"item": item, "headers": d["headers"], "sheet_name": d["sheet_name"]}
    return JSONResponse({"error": "Not found"}, 404)


@app.get("/api/stats")
async def api_stats():
    carousels = await api_carousels()
    ugc = await api_ugc()
    c_data = carousels["data"]
    u_data = ugc["data"]

    def count_status(data, field, value):
        return sum(1 for d in data if value.lower() in d.get(field, "").lower())

    return {
        "carousel": {
            "total": len(c_data),
            "approved": count_status(c_data, "Status", "approved"),
            "rejected": count_status(c_data, "Status", "rejected"),
            "done": count_status(c_data, "Status", "done") + count_status(c_data, "Status", "exported"),
            "pending": count_status(c_data, "Status", "работе") + count_status(c_data, "Status", "pending"),
        },
        "ugc": {
            "total": len(u_data),
            "done": count_status(u_data, "Status", "done") + count_status(u_data, "Status", "completed") + count_status(u_data, "Status", "lipsync done"),
            "with_srt": sum(1 for d in u_data if d.get("Original SRT", "").strip()),
            "with_hebrew": sum(1 for d in u_data if d.get("Hebrew SRT", "").strip()),
        },
    }


# ──────────── API: Drive ────────────

@app.get("/api/drive/folder/{folder_id}")
async def api_drive_folder(folder_id: str):
    async def fetch():
        return await list_folder(folder_id)
    files = await _cached(f"folder_{folder_id}", 120, fetch)
    return {"files": files}


DRIVE_FILE_CACHE_DIR = Path("/tmp/school-drive-cache")
DRIVE_FILE_CACHE_DIR.mkdir(exist_ok=True)

@app.get("/api/drive/file/{file_id}")
async def api_drive_file(file_id: str):
    # Check disk cache first
    cache_path = DRIVE_FILE_CACHE_DIR / file_id
    meta_path = DRIVE_FILE_CACHE_DIR / f"{file_id}.meta"

    if cache_path.exists() and meta_path.exists():
        data = cache_path.read_bytes()
        meta = json.loads(meta_path.read_text())
        return Response(
            content=data,
            media_type=meta.get("mime", "application/octet-stream"),
            headers={
                "Content-Disposition": f'inline; filename="{meta.get("name", "file")}"',
                "Cache-Control": "public, max-age=604800",
            },
        )

    data, mime, name = await download_file(file_id)
    if not data:
        return JSONResponse({"error": "File not found"}, 404)

    # Save to disk cache
    try:
        cache_path.write_bytes(data)
        meta_path.write_text(json.dumps({"mime": mime, "name": name}))
    except Exception:
        pass

    return Response(
        content=data,
        media_type=mime,
        headers={
            "Content-Disposition": f'inline; filename="{name}"',
            "Cache-Control": "public, max-age=604800",
        },
    )


# ──────────── API: Status Update ────────────

class StatusUpdate(BaseModel):
    status: str

@app.patch("/api/carousel/{index}/status")
async def api_carousel_status(index: int, body: StatusUpdate):
    d = await _get_carousel_data()
    col = "N"  # Status is at position 13 = column N
    row_num = index + 1
    result = await update_cell(CAROUSEL_SHEET, f"'{d['sheet_name']}'!{col}{row_num}", body.status)
    _invalidate("carousel")
    return {"ok": result}


@app.patch("/api/ugc/{index}/status")
async def api_ugc_status(index: int, body: StatusUpdate):
    d = await _get_ugc_data()
    headers = d["headers"]
    col_idx = next((i for i, h in enumerate(headers) if h.lower() == "status"), None)
    if col_idx is None:
        return JSONResponse({"error": "Status column not found"}, 400)
    col = chr(ord('A') + col_idx)
    row_num = index + 1
    result = await update_cell(UGC_SHEET, f"'{d['sheet_name']}'!{col}{row_num}", body.status)
    _invalidate("ugc")
    return {"ok": result}


# ──────────── API: Delete Content ────────────

@app.delete("/api/carousel/{index}")
async def api_delete_carousel(index: int):
    """Delete carousel: remove row from Sheet + Drive folders."""
    d = await _get_carousel_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Not found"}, 404)

    # Delete Drive folders
    for folder_key in ["Original Folder", "Hebrew Folder"]:
        fid = extract_file_id(item.get(folder_key, ""))
        if fid:
            try:
                await delete_folder_recursive(fid)
            except Exception:
                pass  # SA may not have delete permission

    # Delete row from Sheet (row_index is 0-based, _row is 1-based)
    sheet_id = await get_sheet_id(CAROUSEL_SHEET, d["sheet_name"])
    if sheet_id is not None:
        await delete_row(CAROUSEL_SHEET, sheet_id, item["_row"] - 1)

    _invalidate()
    return {"ok": True}


@app.delete("/api/ugc/{index}")
async def api_delete_ugc(index: int):
    """Delete UGC video: remove row from Sheet + Drive files."""
    d = await _get_ugc_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Not found"}, 404)

    # Delete Drive files (video, SRT, model ref, heygen)
    for key in ["Video File", "Original SRT", "Hebrew SRT", "Model Reference Link"]:
        fid = extract_file_id(item.get(key, ""))
        if fid:
            try:
                await drive_delete_file(fid)
            except Exception:
                pass

    # Delete row from Sheet
    sheet_id = await get_sheet_id(UGC_SHEET, d["sheet_name"])
    if sheet_id is not None:
        await delete_row(UGC_SHEET, sheet_id, item["_row"] - 1)

    _invalidate()
    return {"ok": True}


# ──────────── API: UGC Direct Actions ────────────

OPENAI_KEY = os.getenv("OPENAI_API_KEY", "")

LOCAL_FILES_DIR = Path(__file__).parent / "files"
LOCAL_FILES_DIR.mkdir(exist_ok=True)
(LOCAL_FILES_DIR / "srt").mkdir(exist_ok=True)
(LOCAL_FILES_DIR / "models").mkdir(exist_ok=True)

@app.get("/files/{path:path}")
async def serve_local_file(path: str):
    """Serve locally saved files (SRT, model refs)."""
    file_path = (LOCAL_FILES_DIR / path).resolve()
    # Security: prevent path traversal
    if not str(file_path).startswith(str(LOCAL_FILES_DIR.resolve())):
        return JSONResponse({"error": "Forbidden"}, 403)
    if not file_path.exists() or not file_path.is_file():
        return JSONResponse({"error": "File not found"}, 404)
    mime = "text/plain" if path.endswith(".srt") else "image/jpeg"
    return Response(
        content=file_path.read_bytes(),
        media_type=mime,
        headers={"Content-Disposition": f'inline; filename="{file_path.name}"', "Cache-Control": "public, max-age=3600"},
    )


@app.post("/api/ugc/{index}/create-srt")
async def api_create_srt(index: int):
    """Download video, transcribe via Whisper, translate to Hebrew, save SRTs locally, update Sheet."""
    if not _check_rate_limit(f"srt_{index}"):
        return JSONResponse({"error": "Подождите перед повторным запросом"}, 429)
    import aiohttp as _aiohttp
    import tempfile

    d = await _get_ugc_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Not found"}, 404)

    video_file_id = extract_file_id(item.get("Video File", ""))
    if not video_file_id:
        return JSONResponse({"error": "No video file linked"}, 400)

    video_bytes, video_mime, video_name = await download_file(video_file_id)
    if not video_bytes:
        return JSONResponse({"error": "Failed to download video"}, 500)

    tmp = tempfile.NamedTemporaryFile(suffix=".mp4", delete=False)
    tmp.write(video_bytes)
    tmp.close()

    try:
        # Whisper transcription → SRT
        async with _aiohttp.ClientSession() as session:
            fh = open(tmp.name, "rb")
            form = _aiohttp.FormData()
            form.add_field("file", fh, filename="video.mp4", content_type="video/mp4")
            form.add_field("model", "whisper-1")
            form.add_field("response_format", "srt")
            form.add_field("language", "en")

            async with session.post(
                "https://api.openai.com/v1/audio/transcriptions",
                headers={"Authorization": f"Bearer {OPENAI_KEY}"},
                data=form,
                timeout=_aiohttp.ClientTimeout(total=120),
            ) as resp:
                fh.close()
                if resp.status != 200:
                    err = await resp.text()
                    return JSONResponse({"error": f"Whisper: {err[:200]}"}, 500)
                orig_srt = await resp.text()

        # Translate to Hebrew
        async with _aiohttp.ClientSession() as session:
            async with session.post(
                "https://api.openai.com/v1/chat/completions",
                headers={"Authorization": f"Bearer {OPENAI_KEY}", "Content-Type": "application/json"},
                json={
                    "model": "gpt-4o-mini",
                    "messages": [
                        {"role": "system", "content": "Translate the following SRT subtitles to Hebrew. Keep the SRT format exactly (numbers, timestamps). Only translate the text lines. Return ONLY the translated SRT, nothing else."},
                        {"role": "user", "content": orig_srt[:8000]},
                    ],
                    "max_tokens": 4000,
                },
                timeout=_aiohttp.ClientTimeout(total=60),
            ) as resp:
                if resp.status != 200:
                    err = await resp.text()
                    return JSONResponse({"error": f"Translation: {err[:200]}"}, 500)
                tr_data = await resp.json()
                hebrew_srt = tr_data["choices"][0]["message"]["content"]
                # Clean markdown if GPT wrapped it
                hebrew_srt = hebrew_srt.replace("```srt\n", "").replace("```\n", "").replace("```", "").strip()

        # Save locally
        base = f"ugc_{index}"
        orig_path = LOCAL_FILES_DIR / "srt" / f"{base}_original.srt"
        hebrew_path = LOCAL_FILES_DIR / "srt" / f"{base}_hebrew.srt"
        orig_path.write_text(orig_srt, encoding="utf-8")
        hebrew_path.write_text(hebrew_srt, encoding="utf-8")

        # Update Sheet — local URLs served by dashboard
        sheet_name = UGC_SHEET_NAME
        row_num = item["_row"]
        base_url = DASHBOARD_BASE_URL
        orig_url = f"{base_url}/files/srt/{base}_original.srt"
        hebrew_url = f"{base_url}/files/srt/{base}_hebrew.srt"

        await update_cell(UGC_SHEET, f"'{sheet_name}'!L{row_num}", orig_url)
        await update_cell(UGC_SHEET, f"'{sheet_name}'!M{row_num}", hebrew_url)
        await update_cell(UGC_SHEET, f"'{sheet_name}'!J{row_num}", "с субтитрами")

        _invalidate("ugc")
        return {"ok": True, "original_srt_url": orig_url, "hebrew_srt_url": hebrew_url}

    finally:
        os.unlink(tmp.name)


@app.post("/api/ugc/{index}/generate-model")
async def api_generate_model(index: int):
    """Extract best frame from video as model reference. Later: replace with Gemini NanoBanana."""
    if not _check_rate_limit(f"model_{index}"):
        return JSONResponse({"error": "Подождите перед повторным запросом"}, 429)
    d = await _get_ugc_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Not found"}, 404)

    video_file_id = extract_file_id(item.get("Video File", ""))
    if not video_file_id:
        return JSONResponse({"error": "No video file"}, 400)

    video_bytes, _, video_name = await download_file(video_file_id)
    if not video_bytes:
        return JSONResponse({"error": "Failed to download video"}, 500)

    import tempfile
    tmp_video = tempfile.NamedTemporaryFile(suffix=".mp4", delete=False)
    tmp_video.write(video_bytes)
    tmp_video.close()

    tmp_frame = tempfile.NamedTemporaryFile(suffix=".jpg", delete=False)
    tmp_frame.close()

    try:
        # Extract frame at 1 second
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-i", tmp_video.name, "-ss", "1", "-frames:v", "1",
            "-q:v", "2", tmp_frame.name,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()

        if not os.path.exists(tmp_frame.name) or os.path.getsize(tmp_frame.name) == 0:
            return JSONResponse({"error": "Failed to extract frame"}, 500)

        frame_bytes = open(tmp_frame.name, "rb").read()

        # Save locally
        base = f"ugc_{index}"
        model_path = LOCAL_FILES_DIR / "models" / f"{base}_model.jpg"
        model_path.write_bytes(frame_bytes)

        # Update Sheet — column K (Model Reference Link)
        sheet_name = UGC_SHEET_NAME
        row_num = item["_row"]
        base_url = DASHBOARD_BASE_URL
        model_url = f"{base_url}/files/models/{base}_model.jpg"
        await update_cell(UGC_SHEET, f"'{sheet_name}'!K{row_num}", model_url)

        _invalidate("ugc")
        return {"ok": True, "model_url": model_url}

    finally:
        os.unlink(tmp_video.name)
        try:
            os.unlink(tmp_frame.name)
        except Exception:
            pass


# ──────────── API: Workflows ────────────

@app.post("/api/workflow/{name}")
async def api_run_workflow(name: str):
    wf_id = WF.get(name)
    if not wf_id:
        return {"error": f"Unknown workflow: {name}"}
    result = await execute_workflow(wf_id)
    _invalidate()
    return result


@app.post("/api/carousel/{index}/regenerate")
async def api_carousel_regenerate(index: int):
    """Run initial generation via n8n WF (for first-time generation)."""
    result = await execute_workflow(WF["carousel_generator"], {"row": index})
    _invalidate("carousel")
    _invalidate("folder_")
    return result


class RegenRequest(BaseModel):
    slide_name: str  # e.g. "1.png"

@app.post("/api/carousel/{index}/regen-slide")
async def api_regen_slide(index: int, body: RegenRequest):
    """Regenerate a single slide: download original + hebrew data, call /regenerate endpoint,
    save result to _regen temp folder in Drive."""
    if not _check_rate_limit(f"regen_{index}_{body.slide_name}"):
        return JSONResponse({"error": "Подождите перед повторным запросом"}, 429)
    import aiohttp as _aiohttp
    import base64 as _b64

    d = await _get_carousel_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Carousel not found"}, 404)

    # Get folder IDs
    orig_folder_id = extract_file_id(item.get("Original Folder", ""))
    hebrew_folder_id = extract_file_id(item.get("Hebrew Folder", ""))
    if not orig_folder_id or not hebrew_folder_id:
        return JSONResponse({"error": "Folder IDs not found"}, 400)

    # Find the original slide file
    orig_files = await list_folder(orig_folder_id, dedupe=True)
    slide_file = None
    for f in orig_files:
        if f["name"] == body.slide_name:
            slide_file = f
            break
    if not slide_file:
        return JSONResponse({"error": f"Original slide {body.slide_name} not found"}, 404)

    # Download original image
    img_bytes, mime, _ = await download_file(slide_file["id"])
    if not img_bytes:
        return JSONResponse({"error": "Failed to download original"}, 500)

    img_b64 = _b64.b64encode(img_bytes).decode()

    # Build slide_data for regeneration (minimal — the prompt handles branding)
    slide_data = {
        "layout_type": "text-on-image",
        "original_image_base64": img_b64,
        "ocr_data": {"texts": []},
        "hebrew_texts": [],
        "branding": {"logo_text": BRAND_NAME, "logo_color": "#FFFFFF", "show_logo": True},
    }

    # Call carousel-generator /regenerate endpoint
    try:
        async with _aiohttp.ClientSession() as session:
            async with session.post(
                "http://localhost:3200/regenerate",
                json=slide_data,
                timeout=_aiohttp.ClientTimeout(total=180),
            ) as resp:
                if resp.status != 200:
                    err = await resp.text()
                    return JSONResponse({"error": f"Generation failed: {err[:200]}"}, 500)
                new_img = await resp.read()
    except Exception as e:
        return JSONResponse({"error": f"Generation error: {str(e)}"}, 500)

    # Find or create _regen temp folder inside hebrew folder
    regen_folder_id = await find_subfolder(hebrew_folder_id, "_regen")
    if not regen_folder_id:
        regen_folder_id = await create_folder("_regen", hebrew_folder_id)
    if not regen_folder_id:
        return JSONResponse({"error": "Failed to create _regen folder"}, 500)

    # Upload new version to _regen folder
    new_file_id = await upload_file(body.slide_name, regen_folder_id, new_img, "image/png")
    if not new_file_id:
        return JSONResponse({"error": "Failed to upload regenerated slide"}, 500)

    _invalidate("folder_")
    return {"ok": True, "file_id": new_file_id, "regen_folder_id": regen_folder_id}


class ApproveRequest(BaseModel):
    slide_name: str
    regen_file_id: str

@app.post("/api/carousel/{index}/approve-slide")
async def api_approve_slide(index: int, body: ApproveRequest):
    """Approve a regenerated slide — replace the current hebrew version with the new one."""
    d = await _get_carousel_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Carousel not found"}, 404)

    hebrew_folder_id = extract_file_id(item.get("Hebrew Folder", ""))
    if not hebrew_folder_id:
        return JSONResponse({"error": "Hebrew folder not found"}, 400)

    # Download the regenerated file from _regen
    new_bytes, mime, _ = await download_file(body.regen_file_id)
    if not new_bytes:
        return JSONResponse({"error": "Failed to download regen file"}, 500)

    # Find the current hebrew file with this name and replace it
    hebrew_files = await list_folder(hebrew_folder_id, dedupe=True)
    replaced = False
    for f in hebrew_files:
        if f["name"] == body.slide_name:
            ok = await replace_file(f["id"], new_bytes, "image/png")
            if ok:
                replaced = True
            break

    if not replaced:
        # No existing file — upload as new
        new_id = await upload_file(body.slide_name, hebrew_folder_id, new_bytes, "image/png")
        if not new_id:
            return JSONResponse({"error": "Failed to upload approved slide"}, 500)

    _invalidate("folder_")
    return {"ok": True, "replaced": replaced}


@app.get("/api/carousel/{index}/regen-preview")
async def api_regen_preview(index: int):
    """Get list of regenerated slides in _regen folder (pending approval)."""
    d = await _get_carousel_data()
    item = None
    for row in d["data"]:
        if row["_index"] == index:
            item = row
            break
    if not item:
        return JSONResponse({"error": "Carousel not found"}, 404)

    hebrew_folder_id = extract_file_id(item.get("Hebrew Folder", ""))
    if not hebrew_folder_id:
        return {"files": []}

    regen_folder_id = await find_subfolder(hebrew_folder_id, "_regen")
    if not regen_folder_id:
        return {"files": []}

    files = await list_folder(regen_folder_id, dedupe=True)
    return {"files": files, "regen_folder_id": regen_folder_id}


@app.get("/api/executions/{name}")
async def api_executions(name: str, limit: int = 5):
    wf_id = WF.get(name)
    if not wf_id:
        return {"error": f"Unknown workflow: {name}"}
    return await get_executions(wf_id, limit)


# ──────────── Favicon ────────────

FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32">
<rect width="32" height="32" rx="6" fill="#7c4dff"/>
<text x="16" y="23" text-anchor="middle" font-family="Arial,sans-serif" font-weight="bold" font-size="20" fill="white">S</text>
</svg>"""

@app.get("/favicon.svg")
async def favicon():
    return Response(content=FAVICON_SVG, media_type="image/svg+xml",
                    headers={"Cache-Control": "public, max-age=604800"})

@app.get("/favicon.ico")
async def favicon_ico():
    return Response(content=FAVICON_SVG, media_type="image/svg+xml",
                    headers={"Cache-Control": "public, max-age=604800"})


# ──────────── Shared CSS/JS ────────────

SHARED_STYLES = """
* { margin:0; padding:0; box-sizing:border-box; }
body { font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif; background:#0a0a0f; color:#e0e0e0; }
a { color:#7c4dff; text-decoration:none; }
a:hover { text-decoration:underline; }

.header { background:linear-gradient(135deg,#1a1a2e,#16213e); padding:16px 24px; display:flex; align-items:center; justify-content:space-between; border-bottom:1px solid #333; }
.header h1 { font-size:20px; font-weight:700; }
.header h1 span { color:#7c4dff; }
.header-nav { display:flex; gap:12px; align-items:center; }
.header-nav a { color:#999; font-size:13px; }
.header-nav a:hover { color:#fff; }

.tabs { display:flex; gap:4px; padding:12px 24px; background:#111; border-bottom:1px solid #222; }
.tab { padding:8px 20px; border-radius:8px; cursor:pointer; font-size:14px; font-weight:500; background:#1a1a2e; border:1px solid #333; color:#999; transition:all .2s; text-decoration:none; }
.tab:hover { border-color:#555; color:#ccc; text-decoration:none; }
.tab.active { background:#7c4dff; border-color:#7c4dff; color:#fff; }

.stats { display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px; padding:20px 24px; }
.stat-card { background:#1a1a2e; border:1px solid #333; border-radius:12px; padding:16px; text-align:center; }
.stat-card .number { font-size:32px; font-weight:700; color:#7c4dff; }
.stat-card .label { font-size:12px; color:#888; margin-top:4px; }

.toolbar { padding:12px 24px; display:flex; gap:8px; flex-wrap:wrap; align-items:center; }
.btn { padding:8px 16px; border-radius:8px; border:1px solid #444; background:#1a1a2e; color:#e0e0e0; cursor:pointer; font-size:13px; transition:all .2s; display:inline-flex; align-items:center; gap:6px; }
.btn:hover { background:#2d2d44; border-color:#666; }
.btn.primary { background:#7c4dff; border-color:#7c4dff; color:#fff; }
.btn.primary:hover { background:#9c6fff; }
.btn.success { background:#2e7d32; border-color:#43a047; color:#fff; }
.btn.danger { background:#c62828; border-color:#e53935; color:#fff; }
.btn:disabled { opacity:0.5; cursor:not-allowed; pointer-events:none; }
.btn.sm { padding:5px 10px; font-size:12px; }
.btn .spinner { display:inline-block; width:14px; height:14px; border:2px solid rgba(255,255,255,0.3); border-top-color:#fff; border-radius:50%; animation:spin .6s linear infinite; }
@keyframes spin { to { transform:rotate(360deg); } }

.table-wrap { padding:0 24px 24px; overflow-x:auto; }
table { width:100%; border-collapse:collapse; font-size:13px; }
th { background:#1a1a2e; padding:10px 12px; text-align:left; font-weight:600; color:#888; border-bottom:2px solid #333; position:sticky; top:0; white-space:nowrap; }
td { padding:8px 12px; border-bottom:1px solid #1a1a2e; }
tr:hover td { background:#111; }
tr.clickable { cursor:pointer; }
tr.clickable:hover td { background:#1a1a3e; }

.status { padding:2px 8px; border-radius:10px; font-size:11px; font-weight:600; display:inline-block; cursor:pointer; white-space:nowrap; }
.status.done, .status.exported, .status.completed { background:#2e7d32; color:#fff; }
.status.approved, .status.active { background:#1565c0; color:#fff; }
.status.rejected { background:#c62828; color:#fff; }
.status.pending, .status.new, .status.in-progress { background:#f57f17; color:#000; }
.status.error { background:#b71c1c; color:#fff; }

.loading { text-align:center; padding:40px; color:#666; }
.search { padding:6px 12px; background:#1a1a2e; border:1px solid #444; border-radius:8px; color:#e0e0e0; font-size:13px; width:200px; }
.search:focus { outline:none; border-color:#7c4dff; }

.toast { position:fixed; bottom:20px; right:20px; background:#2e7d32; color:#fff; padding:12px 20px; border-radius:8px; display:none; z-index:999; font-size:14px; box-shadow:0 4px 12px rgba(0,0,0,0.4); }
.toast.error { background:#c62828; }

.modal-overlay { position:fixed; top:0; left:0; width:100%; height:100%; background:rgba(0,0,0,0.7); display:none; z-index:100; justify-content:center; align-items:center; }
.modal-overlay.show { display:flex; }
.modal { background:#1a1a2e; border:1px solid #444; border-radius:12px; padding:24px; min-width:300px; max-width:500px; }
.modal h3 { margin-bottom:16px; }
.modal select { width:100%; padding:8px 12px; background:#0a0a0f; border:1px solid #444; border-radius:8px; color:#e0e0e0; font-size:14px; margin-bottom:12px; }
.modal-actions { display:flex; gap:8px; justify-content:flex-end; }

.detail-container { padding:24px; max-width:1400px; margin:0 auto; }
.detail-info { display:grid; grid-template-columns:repeat(auto-fill,minmax(200px,1fr)); gap:12px; margin-bottom:24px; }
.detail-info .info-card { background:#1a1a2e; border:1px solid #333; border-radius:12px; padding:14px; }
.detail-info .info-card .label { font-size:11px; color:#888; text-transform:uppercase; margin-bottom:4px; }
.detail-info .info-card .value { font-size:14px; color:#e0e0e0; word-break:break-all; }

.slides-grid { display:grid; grid-template-columns:repeat(auto-fill, minmax(260px, 1fr)); gap:16px; margin-top:16px; }
.slide-card { background:#1a1a2e; border:1px solid #333; border-radius:12px; overflow:hidden; transition:border-color .2s; }
.slide-card:hover { border-color:#7c4dff; }
.slide-card img { width:100%; height:auto; display:block; cursor:pointer; }
.slide-card .slide-info { padding:10px 12px; display:flex; justify-content:space-between; align-items:center; }
.slide-card .slide-name { font-size:13px; color:#ccc; }

.video-layout { display:grid; grid-template-columns:2fr 1fr; gap:24px; margin-top:16px; }
.video-player { background:#000; border-radius:12px; overflow:hidden; }
.video-player video { width:100%; height:auto; display:block; }
.video-panel { display:flex; flex-direction:column; gap:16px; }
.panel-card { background:#1a1a2e; border:1px solid #333; border-radius:12px; padding:16px; }
.panel-card h4 { color:#7c4dff; margin-bottom:8px; font-size:14px; }
.panel-card p { font-size:13px; color:#aaa; line-height:1.5; }

.lightbox { position:fixed; top:0; left:0; width:100%; height:100%; background:rgba(0,0,0,0.9); display:none; z-index:200; justify-content:center; align-items:center; cursor:pointer; }
.lightbox.show { display:flex; }
.lightbox img { max-width:90%; max-height:90%; object-fit:contain; border-radius:8px; }

@media(max-width:768px) {
    .stats { grid-template-columns:1fr 1fr; }
    .toolbar { flex-direction:column; }
    .search { width:100%; }
    .detail-info { grid-template-columns:1fr; }
    .video-layout { grid-template-columns:1fr; }
    .slides-grid { grid-template-columns:repeat(auto-fill, minmax(180px, 1fr)); }
}
"""

SHARED_JS = """
// Translate status to Russian for display
const STATUS_RU = {
    'pending': 'Ожидает',
    'in progress': 'В процессе',
    'in_progress': 'В процессе',
    'approved': 'Одобрено',
    'rejected': 'Отклонено',
    'done': 'Готово',
    'exported': 'Экспортировано',
    'completed': 'Завершено',
    'error': 'Ошибка',
    'failed': 'Ошибка',
    'success': 'Успешно',
    'new': 'Новый',
    'active': 'Активен',
    'в работе': 'В работе',
    'с субтитрами': 'С субтитрами',
    'lipsync done': 'Липсинк готов',
};

function statusRu(val) {
    if (!val) return '—';
    return STATUS_RU[val.toLowerCase().trim()] || val;
}

function showToast(msg, isError) {
    const t = document.getElementById('toast');
    t.textContent = msg;
    t.className = 'toast' + (isError ? ' error' : '');
    t.style.display = 'block';
    setTimeout(() => t.style.display = 'none', 4000);
}

function statusClass(val) {
    if (!val) return '';
    const v = val.toLowerCase().trim();
    if (['done','exported','completed','success','lipsync done','готово','завершено','экспортировано'].includes(v)) return 'done';
    if (['approved','active','с субтитрами','одобрено'].includes(v)) return 'approved';
    if (['rejected','отклонено'].includes(v)) return 'rejected';
    if (['pending','new','in progress','in_progress','в работе','ожидает','в процессе'].includes(v)) return 'pending';
    if (['error','failed','ошибка'].includes(v)) return 'error';
    return '';
}

async function apiPost(url, btn) {
    if (btn) { btn.disabled = true; btn.innerHTML = '<span class="spinner"></span> Запуск...'; }
    showToast('Запускаю...');
    try {
        const resp = await fetch(url, {method:'POST'});
        const data = await resp.json();
        if (data.error) {
            showToast('Ошибка: ' + (data.detail || data.error), true);
            if (btn) { btn.disabled = false; btn.innerHTML = btn.dataset.label || 'Повторить'; }
        } else {
            showToast('Запущено! ID: ' + (data.id || 'OK'));
            if (btn) { btn.innerHTML = 'Запущено'; setTimeout(() => { btn.disabled = false; btn.innerHTML = btn.dataset.label || 'Готово'; }, 5000); }
        }
        return data;
    } catch(e) {
        showToast('Ошибка: ' + e.message, true);
        if (btn) { btn.disabled = false; btn.innerHTML = btn.dataset.label || 'Повторить'; }
    }
}

async function updateStatus(type, index, newStatus) {
    try {
        const resp = await fetch('/api/' + type + '/' + index + '/status', {
            method: 'PATCH',
            headers: {'Content-Type': 'application/json'},
            body: JSON.stringify({status: newStatus}),
        });
        const data = await resp.json();
        if (data.ok) { showToast('Статус: ' + statusRu(newStatus)); return true; }
        else { showToast('Ошибка обновления', true); return false; }
    } catch(e) { showToast('Ошибка: ' + e.message, true); return false; }
}

function showStatusModal(type, index, currentStatus) {
    const statuses = type === 'carousel'
        ? ['в работе', 'pending', 'approved', 'rejected', 'done', 'exported']
        : ['pending', 'с субтитрами', 'lipsync done', 'done', 'completed', 'rejected'];
    let html = '<div class="modal"><h3>Изменить статус</h3><select id="newStatus">';
    statuses.forEach(s => {
        html += '<option value="'+s+'" '+(s===currentStatus?'selected':'')+'>'+statusRu(s)+ ' ('+s+')</option>';
    });
    html += '</select><div class="modal-actions">';
    html += '<button class="btn" onclick="closeModal()">Отмена</button>';
    html += '<button class="btn primary" onclick="confirmStatus(\\''+type+'\\','+index+')">Сохранить</button>';
    html += '</div></div>';
    const overlay = document.getElementById('modal');
    overlay.innerHTML = html;
    overlay.classList.add('show');
}

async function confirmStatus(type, index) {
    const val = document.getElementById('newStatus').value;
    const ok = await updateStatus(type, index, val);
    closeModal();
    if (ok && typeof onStatusChanged === 'function') onStatusChanged();
}

function closeModal() {
    document.getElementById('modal').classList.remove('show');
}

// Header translations
const HEADER_RU = {
    'Carousel ID': 'ID',
    'Platform': 'Платформа',
    'Author': 'Автор',
    'Engagement': 'Охват',
    'Slides Count': 'Слайдов',
    'OCR Status': 'OCR',
    'Translation Status': 'Перевод',
    'Generation Status': 'Генерация',
    'Status': 'Статус',
    'Video URL': 'Видео',
    'Views': 'Просмотры',
    'Original SRT': 'Оригинал SRT',
    'Hebrew SRT': 'Иврит SRT',
    'HeyGen Video': 'HeyGen',
};

function headerRu(h) { return HEADER_RU[h] || h; }
"""


# ──────────── Dashboard HTML (Main page) ────────────

@app.get("/", response_class=HTMLResponse)
async def dashboard():
    return f"""<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>School Bots — Панель управления</title>
    <link rel="icon" type="image/svg+xml" href="/favicon.svg">
    <style>{SHARED_STYLES}</style>
</head>
<body>
    <div class="header">
        <h1><span>School Bots</span> Панель управления</h1>
        <div class="header-nav">
            <span style="font-size:12px;color:#666;" id="lastUpdate">Загрузка...</span>
        </div>
    </div>

    <div class="tabs">
        <div class="tab active" onclick="switchTab('carousel')">Карусели</div>
        <div class="tab" onclick="switchTab('ugc')">UGC Видео</div>
    </div>

    <div id="statsArea" class="stats"></div>

    <div class="toolbar">
        <input type="text" class="search" id="search" placeholder="Поиск..." oninput="filterTable()">
        <div id="workflowBtns" style="display:flex;gap:8px;flex-wrap:wrap;"></div>
    </div>

    <div class="table-wrap">
        <div id="tableArea" class="loading">Загрузка данных...</div>
    </div>

    <div class="toast" id="toast"></div>
    <div class="modal-overlay" id="modal" onclick="if(event.target===this)closeModal()"></div>

<script>
{SHARED_JS}

let currentTab = 'carousel';
let carouselData = null;
let ugcData = null;
let statsData = null;

function onStatusChanged() {{ fetchData(); }}

async function fetchData() {{
    try {{
        const [cResp, uResp, sResp] = await Promise.all([
            fetch('/api/carousels'), fetch('/api/ugc'), fetch('/api/stats'),
        ]);
        carouselData = await cResp.json();
        ugcData = await uResp.json();
        statsData = await sResp.json();
        document.getElementById('lastUpdate').textContent = new Date().toLocaleTimeString();
        renderAll();
    }} catch(e) {{
        document.getElementById('tableArea').innerHTML = '<div class="loading">Ошибка: ' + e.message + '</div>';
    }}
}}

function switchTab(tab) {{
    currentTab = tab;
    document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
    document.querySelector('.tab[onclick*="' + tab + '"]').classList.add('active');
    renderAll();
}}

function renderAll() {{ renderStats(); renderToolbar(); renderTable(); }}

function renderStats() {{
    if (!statsData) return;
    const area = document.getElementById('statsArea');
    if (currentTab === 'carousel') {{
        const s = statsData.carousel;
        area.innerHTML = `
            <div class="stat-card"><div class="number">${{s.total}}</div><div class="label">Всего</div></div>
            <div class="stat-card"><div class="number" style="color:#f57f17">${{s.pending}}</div><div class="label">В работе</div></div>
            <div class="stat-card"><div class="number" style="color:#1565c0">${{s.approved}}</div><div class="label">Одобрено</div></div>
            <div class="stat-card"><div class="number" style="color:#2e7d32">${{s.done}}</div><div class="label">Готово</div></div>
            <div class="stat-card"><div class="number" style="color:#c62828">${{s.rejected}}</div><div class="label">Отклонено</div></div>
        `;
    }} else {{
        const s = statsData.ugc;
        area.innerHTML = `
            <div class="stat-card"><div class="number">${{s.total}}</div><div class="label">Всего</div></div>
            <div class="stat-card"><div class="number" style="color:#2e7d32">${{s.done}}</div><div class="label">Завершено</div></div>
            <div class="stat-card"><div class="number" style="color:#1565c0">${{s.with_srt}}</div><div class="label">С субтитрами</div></div>
            <div class="stat-card"><div class="number" style="color:#7c4dff">${{s.with_hebrew}}</div><div class="label">Иврит SRT</div></div>
        `;
    }}
}}

function renderToolbar() {{
    const btns = document.getElementById('workflowBtns');
    btns.innerHTML = '<button class="btn" onclick="fetchData()">Обновить</button>';
}}

function renderTable() {{
    const data = currentTab === 'carousel' ? carouselData : ugcData;
    if (!data || !data.data.length) {{
        document.getElementById('tableArea').innerHTML = '<div class="loading">Нет данных</div>';
        return;
    }}
    const headers = data.headers;
    const rows = data.data;
    const search = document.getElementById('search').value.toLowerCase();
    const detailBase = currentTab === 'carousel' ? '/carousel/' : '/video/';

    const showCols = currentTab === 'carousel'
        ? ['Carousel ID','Platform','Author','Engagement','Slides Count','OCR Status','Translation Status','Generation Status','Status']
        : ['Video URL','Author','Views','Status','Original SRT','Hebrew SRT','HeyGen Video'];
    const colHeaders = showCols.filter(c => headers.includes(c));

    let html = '<table><thead><tr><th>#</th>';
    colHeaders.forEach(h => {{ html += '<th>' + headerRu(h) + '</th>'; }});
    html += '<th></th></tr></thead><tbody>';

    rows.forEach((row, i) => {{
        const vals = headers.map(h => row[h] || '');
        const match = search ? vals.some(v => v.toLowerCase().includes(search)) : true;
        if (!match) return;

        const idx = row._index;
        html += '<tr class="clickable" onclick="location.href=\\'' + detailBase + idx + '\\'">';
        html += '<td>' + idx + '</td>';

        colHeaders.forEach(h => {{
            const val = row[h] || '';
            const isStatus = h.toLowerCase().includes('status');
            const isUrl = val.startsWith('http');
            const isDriveUrl = val.includes('drive.google.com');

            if (isStatus) {{
                html += '<td><span class="status ' + statusClass(val) + '" onclick="event.stopPropagation();showStatusModal(\\'' + currentTab + '\\',' + idx + ',\\'' + val.replace(/'/g,"") + '\\')">' + statusRu(val) + '</span></td>';
            }} else if (isDriveUrl) {{
                html += '<td><a href="' + val + '" target="_blank" onclick="event.stopPropagation()">Drive</a></td>';
            }} else if (isUrl) {{
                html += '<td><a href="' + val + '" target="_blank" onclick="event.stopPropagation()">Ссылка</a></td>';
            }} else {{
                html += '<td>' + (val.length > 35 ? val.substring(0,35)+'...' : val) + '</td>';
            }}
        }});

        html += '<td><a href="' + detailBase + idx + '" class="btn sm" onclick="event.stopPropagation()">Открыть</a></td>';
        html += '</tr>';
    }});

    html += '</tbody></table>';
    document.getElementById('tableArea').innerHTML = html;
}}

function filterTable() {{ renderTable(); }}

fetchData();
setInterval(fetchData, 60000);
</script>
</body>
</html>"""


# ──────────── Carousel Detail Page ────────────

@app.get("/carousel/{index}", response_class=HTMLResponse)
async def carousel_detail_page(index: int):
    return f"""<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Карусель — School Bots</title>
    <link rel="icon" type="image/svg+xml" href="/favicon.svg">
    <style>{SHARED_STYLES}</style>
</head>
<body>
    <div class="header">
        <h1><span>School Bots</span> Карусель #{index}</h1>
        <div class="header-nav">
            <a href="/">назад к списку</a>
        </div>
    </div>

    <div class="tabs" id="folderTabs"></div>
    <div class="detail-container">
        <div class="detail-info" id="infoArea"><div class="loading">Загрузка...</div></div>
        <div class="toolbar" id="actionBar"></div>
        <div id="slidesArea"></div>
    </div>

    <div class="toast" id="toast"></div>
    <div class="modal-overlay" id="modal" onclick="if(event.target===this)closeModal()"></div>
    <div class="lightbox" id="lightbox" onclick="this.classList.remove('show')"><img id="lightboxImg"></div>

<script>
{SHARED_JS}

const INDEX = {index};
let itemData = null;
let currentFolder = 'original';
let regenPreviews = {{}};  // slide_name -> {{file_id, regen_folder_id}}

function onStatusChanged() {{ loadData(); }}

function extractFolderId(url) {{
    if (!url) return null;
    const m = url.match(/\\/folders\\/([a-zA-Z0-9_-]+)/);
    return m ? m[1] : null;
}}

async function loadData() {{
    try {{
        const resp = await fetch('/api/carousels/' + INDEX);
        const data = await resp.json();
        if (data.error) {{ document.getElementById('infoArea').innerHTML = '<div class="loading">Не найдено</div>'; return; }}
        itemData = data.item;
        renderInfo();
        renderTabs();
        renderActions();
        loadSlides();
    }} catch(e) {{
        document.getElementById('infoArea').innerHTML = '<div class="loading">Ошибка: '+e.message+'</div>';
    }}
}}

function renderInfo() {{
    const d = itemData;
    const pairs = [
        ['ID', d['Carousel ID'] || INDEX],
        ['Платформа', d['Platform'] || '—'],
        ['Автор', d['Author'] || '—'],
        ['Охват', d['Engagement'] || '—'],
        ['Слайдов', d['Slides Count'] || '—'],
        ['OCR', d['OCR Status'] || '—'],
        ['Перевод', d['Translation Status'] || '—'],
        ['Генерация', d['Generation Status'] || '—'],
        ['QC', d['QC Score'] || '—'],
        ['Статус', d['Status'] || '—'],
    ];
    let html = '';
    pairs.forEach(([label, value]) => {{
        const isStatus = ['OCR','Перевод','Генерация','QC','Статус'].includes(label);
        const display = isStatus
            ? '<span class="status '+statusClass(value)+'" onclick="showStatusModal(\\'carousel\\','+INDEX+',\\''+value.replace(/'/g,"")+'\\')" style="cursor:pointer">'+statusRu(value)+'</span>'
            : value;
        html += '<div class="info-card"><div class="label">'+label+'</div><div class="value">'+display+'</div></div>';
    }});
    const src = d['Source URL'] || '';
    if (src.startsWith('http')) {{
        html += '<div class="info-card"><div class="label">Источник</div><div class="value"><a href="'+src+'" target="_blank">Открыть оригинал</a></div></div>';
    }}
    document.getElementById('infoArea').innerHTML = html;
}}

function renderTabs() {{
    const origFolder = extractFolderId(itemData['Original Folder'] || '');
    const hebrewFolder = extractFolderId(itemData['Hebrew Folder'] || '');
    let html = '';
    if (origFolder) html += '<div class="tab '+(currentFolder==='original'?'active':'')+'" onclick="currentFolder=\\'original\\';renderTabs();renderActions();loadSlides()">Оригинал</div>';
    if (hebrewFolder) html += '<div class="tab '+(currentFolder==='hebrew'?'active':'')+'" onclick="currentFolder=\\'hebrew\\';renderTabs();renderActions();loadSlides()">Иврит (генерация)</div>';
    document.getElementById('folderTabs').innerHTML = html;
}}

function renderActions() {{
    let html = '<button class="btn" data-label="Распознать текст" onclick="apiPost(\\'/api/workflow/carousel_ocr\\',this)">Распознать текст</button>';
    html += '<button class="btn" data-label="Перевести" onclick="apiPost(\\'/api/workflow/carousel_translator\\',this)">Перевести</button>';
    if (currentFolder === 'hebrew') {{
        html += '<button class="btn primary" data-label="Перегенерировать все" onclick="regenAllSlides(this)">Перегенерировать все</button>';
    }}
    html += '<button class="btn success" data-label="Экспорт" onclick="apiPost(\\'/api/workflow/carousel_qc\\',this)">Экспорт</button>';
    html += '<button class="btn danger" onclick="deleteCarousel()">Удалить</button>';
    document.getElementById('actionBar').innerHTML = html;
}}

async function regenAllSlides(btn) {{
    // First try to regenerate via n8n WF (initial generation)
    await apiPost('/api/carousel/'+INDEX+'/regenerate', btn);
    setTimeout(loadSlides, 10000);
}}

async function regenSlide(slideName, btn) {{
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner"></span> Генерация...';
    showToast('Перегенерация ' + slideName + '...');
    try {{
        const resp = await fetch('/api/carousel/'+INDEX+'/regen-slide', {{
            method: 'POST',
            headers: {{'Content-Type': 'application/json'}},
            body: JSON.stringify({{slide_name: slideName}}),
        }});
        const data = await resp.json();
        if (data.error) {{
            showToast('Ошибка: ' + data.error, true);
            btn.disabled = false;
            btn.textContent = 'Перегенерировать';
        }} else {{
            showToast('Готово! Проверьте новый вариант');
            regenPreviews[slideName] = {{file_id: data.file_id, regen_folder_id: data.regen_folder_id}};
            loadSlides();
        }}
    }} catch(e) {{
        showToast('Ошибка: ' + e.message, true);
        btn.disabled = false;
        btn.textContent = 'Перегенерировать';
    }}
}}

function dismissRegen(slideName) {{
    delete regenPreviews[slideName];
    showToast('Оставляем текущую версию');
    loadSlides();
}}

async function approveSlide(slideName) {{
    const regen = regenPreviews[slideName];
    if (!regen) {{ showToast('Нет превью для одобрения', true); return; }}
    showToast('Сохраняю...');
    try {{
        const resp = await fetch('/api/carousel/'+INDEX+'/approve-slide', {{
            method: 'POST',
            headers: {{'Content-Type': 'application/json'}},
            body: JSON.stringify({{slide_name: slideName, regen_file_id: regen.file_id}}),
        }});
        const data = await resp.json();
        if (data.ok) {{
            showToast('Слайд одобрен и заменён!');
            delete regenPreviews[slideName];
            loadSlides();
        }} else {{
            showToast('Ошибка: ' + (data.error || 'неизвестно'), true);
        }}
    }} catch(e) {{ showToast('Ошибка: ' + e.message, true); }}
}}

async function loadSlides() {{
    const origFolder = extractFolderId(itemData['Original Folder'] || '');
    const hebrewFolder = extractFolderId(itemData['Hebrew Folder'] || '');
    const folderId = currentFolder === 'hebrew' ? hebrewFolder : origFolder;
    const isHebrew = currentFolder === 'hebrew';

    if (!folderId) {{
        document.getElementById('slidesArea').innerHTML = '<div class="loading">Папка не найдена</div>';
        return;
    }}

    document.getElementById('slidesArea').innerHTML = '<div class="loading">Загрузка слайдов...</div>';

    try {{
        const resp = await fetch('/api/drive/folder/' + folderId);
        const data = await resp.json();
        const files = data.files || [];

        // If hebrew tab is empty — show big "Generate" button
        if (isHebrew && !files.length) {{
            document.getElementById('slidesArea').innerHTML = `
                <div style="text-align:center;padding:60px 20px;">
                    <div style="font-size:48px;margin-bottom:16px;color:#333;">📂</div>
                    <h3 style="margin-bottom:8px;color:#888;">Иврит версия ещё не создана</h3>
                    <p style="color:#666;margin-bottom:24px;">Нажмите кнопку чтобы запустить перевод и генерацию слайдов</p>
                    <button class="btn primary" style="padding:16px 32px;font-size:16px;" data-label="Перевести и сгенерировать"
                        onclick="generateFirst(this)">Перевести и сгенерировать</button>
                </div>
            `;
            return;
        }}

        // Also load regen previews if on hebrew tab
        if (isHebrew) {{
            try {{
                const regenResp = await fetch('/api/carousel/'+INDEX+'/regen-preview');
                const regenData = await regenResp.json();
                (regenData.files || []).forEach(f => {{
                    regenPreviews[f.name] = {{file_id: f.id, regen_folder_id: regenData.regen_folder_id}};
                }});
            }} catch(e) {{}}
        }}

        let html = '<h3 style="margin-bottom:12px;">' + files.length + ' слайдов'
            + (isHebrew ? ' (иврит)' : ' (оригинал)') + '</h3><div class="slides-grid">';

        files.forEach((f, i) => {{
            const imgUrl = '/api/drive/file/' + f.id;
            const hasRegen = isHebrew && regenPreviews[f.name];
            const regenUrl = hasRegen ? '/api/drive/file/' + regenPreviews[f.name].file_id : null;

            html += '<div class="slide-card"' + (hasRegen ? ' style="border-color:#f57f17;"' : '') + '>';

            if (hasRegen) {{
                // Show both: current on left, new on right
                html += '<div style="display:grid;grid-template-columns:1fr 1fr;gap:4px;">';
                html += '<div style="position:relative;cursor:pointer;" onclick="openLightbox(\\''+imgUrl+'\\')"><img src="'+imgUrl+'" style="width:100%;display:block;" /><div style="position:absolute;top:4px;left:4px;background:#c62828;color:#fff;padding:3px 8px;border-radius:4px;font-size:11px;font-weight:600;">Текущий</div></div>';
                html += '<div style="position:relative;cursor:pointer;" onclick="openLightbox(\\''+regenUrl+'\\')"><img src="'+regenUrl+'" style="width:100%;display:block;" /><div style="position:absolute;top:4px;left:4px;background:#2e7d32;color:#fff;padding:3px 8px;border-radius:4px;font-size:11px;font-weight:600;">Новый</div></div>';
                html += '</div>';
                html += '<div class="slide-info" style="flex-direction:column;gap:8px;padding:12px;">';
                html += '<span class="slide-name" style="text-align:center;">'+f.name+'</span>';
                html += '<div style="display:flex;gap:6px;justify-content:center;">';
                html += '<button class="btn sm" onclick="event.stopPropagation();dismissRegen(\\''+f.name+'\\')">Оставить прошлую</button>';
                html += '<button class="btn sm success" onclick="event.stopPropagation();approveSlide(\\''+f.name+'\\')">Взять новую</button>';
                html += '<button class="btn sm primary" onclick="event.stopPropagation();regenSlide(\\''+f.name+'\\',this)">Перегенерировать</button>';
                html += '</div></div>';
            }} else {{
                html += '<img src="'+imgUrl+'" alt="'+f.name+'" loading="lazy" onclick="openLightbox(\\''+imgUrl+'\\')">';
                html += '<div class="slide-info">';
                html += '<span class="slide-name">'+f.name+'</span>';
                if (isHebrew) {{
                    html += '<button class="btn sm" onclick="event.stopPropagation();regenSlide(\\''+f.name+'\\',this)">Перегенерировать</button>';
                }}
                html += '</div>';
            }}

            html += '</div>';
        }});

        html += '</div>';
        document.getElementById('slidesArea').innerHTML = html;
    }} catch(e) {{
        document.getElementById('slidesArea').innerHTML = '<div class="loading">Ошибка: '+e.message+'</div>';
    }}
}}

async function generateFirst(btn) {{
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner"></span> Запуск генерации...';

    // First run OCR + Translation + Generation via n8n WFs
    showToast('Запускаю полный пайплайн: OCR → Перевод → Генерация...');
    try {{
        await fetch('/api/workflow/carousel_ocr', {{method:'POST'}});
        showToast('OCR запущен, ожидаю перевод...');

        // Wait and trigger next steps
        setTimeout(async () => {{
            await fetch('/api/workflow/carousel_translator', {{method:'POST'}});
            showToast('Перевод запущен...');

            setTimeout(async () => {{
                await fetch('/api/carousel/'+INDEX+'/regenerate', {{method:'POST'}});
                showToast('Генерация запущена! Обновите через пару минут');
                btn.innerHTML = 'Генерация запущена...';
                setTimeout(loadSlides, 30000);
            }}, 15000);
        }}, 15000);
    }} catch(e) {{
        showToast('Ошибка: ' + e.message, true);
        btn.disabled = false;
        btn.innerHTML = 'Перевести и сгенерировать';
    }}
}}

function openLightbox(src) {{
    document.getElementById('lightboxImg').src = src;
    document.getElementById('lightbox').classList.add('show');
}}

async function deleteCarousel() {{
    if (!confirm('Удалить эту карусель? Будет удалено из таблицы и Google Drive.')) return;
    showToast('Удаляю...');
    try {{
        const resp = await fetch('/api/carousel/' + INDEX, {{method:'DELETE'}});
        const data = await resp.json();
        if (data.ok) {{
            showToast('Удалено');
            setTimeout(() => location.href = '/', 1000);
        }} else {{
            showToast('Ошибка: ' + (data.error || 'неизвестно'), true);
        }}
    }} catch(e) {{ showToast('Ошибка: ' + e.message, true); }}
}}

loadData();
</script>
</body>
</html>"""


# ──────────── Video Detail Page ────────────

@app.get("/video/{index}", response_class=HTMLResponse)
async def video_detail_page(index: int):
    return f"""<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Видео — School Bots</title>
    <link rel="icon" type="image/svg+xml" href="/favicon.svg">
    <style>
        {SHARED_STYLES}
        .video-layout {{ display:grid; grid-template-columns:auto 1fr; gap:24px; margin-top:16px; }}
        .video-player {{ background:#000; border-radius:12px; overflow:hidden; width:280px; }}
        .video-player video {{ width:280px; max-height:500px; display:block; }}
        .srt-section {{ margin-top:12px; }}
        .srt-file {{ display:flex; align-items:center; gap:8px; padding:8px 0; border-bottom:1px solid #222; }}
        .srt-file:last-child {{ border:none; }}
        .model-preview {{ margin-top:12px; position:relative; }}
        .model-preview img {{ width:100%; border-radius:8px; }}
        .model-actions {{ display:flex; gap:6px; margin-top:8px; }}
        .delete-zone {{ margin-top:24px; padding-top:16px; border-top:1px solid #333; }}
        @media(max-width:768px) {{
            .video-layout {{ grid-template-columns:1fr; }}
            .video-player {{ width:100%; max-width:320px; margin:0 auto; }}
            .video-player video {{ width:100%; }}
        }}
    </style>
</head>
<body>
    <div class="header">
        <h1><span>School Bots</span> Видео #{index}</h1>
        <div class="header-nav">
            <a href="/">назад к списку</a>
        </div>
    </div>

    <div class="detail-container">
        <div class="detail-info" id="infoArea"><div class="loading">Загрузка...</div></div>
        <div id="contentArea"></div>
    </div>

    <div class="toast" id="toast"></div>
    <div class="modal-overlay" id="modal" onclick="if(event.target===this)closeModal()"></div>

<script>
{SHARED_JS}

const INDEX = {index};
let itemData = null;

function onStatusChanged() {{ loadData(); }}

function extractFileId(url) {{
    if (!url) return null;
    const m = url.match(/\\/d\\/([a-zA-Z0-9_-]+)/);
    return m ? m[1] : null;
}}

function fileUrl(raw) {{
    // If local file URL (from our server), use directly
    if (!raw) return null;
    if (raw.includes('/files/srt/') || raw.includes('/files/models/')) {{
        // Extract path from full URL
        const m = raw.match(/\\/files\\/.+/);
        return m ? m[0] : raw;
    }}
    // Drive file — proxy
    const fid = extractFileId(raw);
    return fid ? '/api/drive/file/' + fid : null;
}}

async function loadData() {{
    try {{
        const resp = await fetch('/api/ugc/' + INDEX);
        const data = await resp.json();
        if (data.error) {{ document.getElementById('infoArea').innerHTML = '<div class="loading">Не найдено</div>'; return; }}
        itemData = data.item;
        renderInfo();
        renderContent();
    }} catch(e) {{
        document.getElementById('infoArea').innerHTML = '<div class="loading">Ошибка: '+e.message+'</div>';
    }}
}}

function renderInfo() {{
    const d = itemData;
    const pairs = [
        ['Автор', d['Author'] || '—'],
        ['Просмотры', d['Views'] || '—'],
        ['Лайки', d['Likes'] || '—'],
        ['Статус', d['Status'] || '—'],
        ['Ключевые слова', d['Keywords'] || '—'],
        ['Дата', d['Timestamp'] ? d['Timestamp'].split('T')[0] : '—'],
    ];
    let html = '';
    pairs.forEach(([label, value]) => {{
        if (label === 'Статус') {{
            html += '<div class="info-card"><div class="label">'+label+'</div><div class="value"><span class="status '+statusClass(value)+'" onclick="showStatusModal(\\'ugc\\','+INDEX+',\\''+value.replace(/'/g,"")+'\\')" style="cursor:pointer">'+statusRu(value)+'</span></div></div>';
        }} else {{
            html += '<div class="info-card"><div class="label">'+label+'</div><div class="value">'+(value.length > 80 ? value.substring(0,80)+'...' : value)+'</div></div>';
        }}
    }});
    const src = d['Video URL'] || '';
    if (src) html += '<div class="info-card"><div class="label">Источник</div><div class="value"><a href="'+src+'" target="_blank">Открыть оригинал</a></div></div>';
    document.getElementById('infoArea').innerHTML = html;
}}

function renderContent() {{
    const d = itemData;
    const videoUrl = fileUrl(d['Video File'] || '');
    const modelUrl = fileUrl(d['Model Reference Link'] || '');
    const origSrtUrl = fileUrl(d['Original SRT'] || '');
    const hebrewSrtUrl = fileUrl(d['Hebrew SRT'] || '');
    const heygenUrl = d['HeyGen Video'] || '';

    let html = '<div class="video-layout">';

    // Left: compact 9:16 video player + download
    html += '<div>';
    if (videoUrl) {{
        html += '<div class="video-player"><video controls preload="metadata"><source src="'+videoUrl+'" type="video/mp4"></video></div>';
        html += '<a href="'+videoUrl+'" download class="btn sm" style="margin-top:8px;width:100%;justify-content:center;">Скачать видео</a>';
    }} else {{
        html += '<div class="panel-card"><p>Видео не найдено</p></div>';
    }}
    html += '</div>';

    // Right: panels
    html += '<div class="video-panel">';

    // === SRT Section ===
    html += '<div class="panel-card"><h4>Субтитры (SRT)</h4>';
    html += '<div id="srtSection">';
    if (origSrtUrl || hebrewSrtUrl) {{
        html += '<div class="srt-section">';
        if (origSrtUrl) {{
            html += '<div class="srt-file"><span style="color:#aaa;">Оригинал SRT</span><a href="'+origSrtUrl+'" download class="btn sm">Скачать</a><a href="'+origSrtUrl+'" target="_blank" class="btn sm">Открыть</a></div>';
        }}
        if (hebrewSrtUrl) {{
            html += '<div class="srt-file"><span style="color:#aaa;">Иврит SRT</span><a href="'+hebrewSrtUrl+'" download class="btn sm">Скачать</a><a href="'+hebrewSrtUrl+'" target="_blank" class="btn sm">Открыть</a></div>';
        }}
        html += '</div>';
    }} else {{
        html += '<p style="color:#666;font-size:13px;margin-bottom:8px;">SRT файлы ещё не созданы</p>';
    }}
    html += '<button class="btn primary" id="srtBtn" data-label="Создать SRT файлы" onclick="createSrt(this)" style="margin-top:8px;">'
        + (origSrtUrl && hebrewSrtUrl ? 'Пересоздать SRT' : 'Создать SRT файлы (оригинал + иврит)')
        + '</button>';
    html += '</div></div>';

    // === Model Reference Section ===
    html += '<div class="panel-card"><h4>Исходник модели</h4>';
    html += '<div id="modelSection">';
    if (modelUrl) {{
        html += '<div class="model-preview"><img src="'+modelUrl+'" /></div>';
        html += '<div class="model-actions">';
        html += '<button class="btn sm success" onclick="showToast(\\'Фото модели одобрено\\')">Оставить</button>';
        html += '<button class="btn sm primary" data-label="Перегенерировать" onclick="genModel(this)">Перегенерировать</button>';
        html += '</div>';
    }} else {{
        html += '<p style="color:#666;font-size:13px;margin-bottom:8px;">Исходник модели ещё не создан</p>';
        html += '<button class="btn primary" data-label="Сгенерировать исходник" onclick="genModel(this)">Сгенерировать исходник модели</button>';
    }}
    html += '</div></div>';

    // === HeyGen ===
    if (heygenUrl) {{
        html += '<div class="panel-card"><h4>HeyGen Видео</h4><a href="'+heygenUrl+'" target="_blank" class="btn sm primary">Открыть в HeyGen</a></div>';
    }}

    // === Description ===
    const desc = d['Description'] || '';
    if (desc) {{
        html += '<div class="panel-card"><h4>Описание</h4><p style="white-space:pre-wrap;font-size:12px;color:#999;">'+desc+'</p></div>';
    }}

    const trend = d['Trend'] || '';
    if (trend) {{
        html += '<div class="panel-card"><h4>Анализ тренда</h4><p style="white-space:pre-wrap;font-size:12px;color:#999;">'+trend+'</p></div>';
    }}

    // === Delete zone ===
    html += '<div class="delete-zone">';
    html += '<button class="btn danger" onclick="deleteVideo()">Удалить видео</button>';
    html += '</div>';

    html += '</div></div>';
    document.getElementById('contentArea').innerHTML = html;
}}

async function createSrt(btn) {{
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner"></span> Транскрипция + перевод...';
    showToast('Скачиваю видео, транскрибирую, перевожу на иврит...');
    try {{
        const resp = await fetch('/api/ugc/' + INDEX + '/create-srt', {{method:'POST'}});
        const data = await resp.json();
        if (data.ok) {{
            showToast('SRT файлы созданы!');
            btn.disabled = false;
            btn.innerHTML = btn.dataset.label;
            loadData();
        }} else {{
            showToast('Ошибка: ' + (data.error || 'неизвестно'), true);
            btn.disabled = false;
            btn.innerHTML = btn.dataset.label;
        }}
    }} catch(e) {{
        showToast('Ошибка: ' + e.message, true);
        btn.disabled = false;
        btn.innerHTML = btn.dataset.label;
    }}
}}

async function genModel(btn) {{
    btn.disabled = true;
    btn.innerHTML = '<span class="spinner"></span> Генерация исходника...';
    showToast('Извлекаю кадр и генерирую исходник модели...');
    try {{
        const resp = await fetch('/api/ugc/' + INDEX + '/generate-model', {{method:'POST'}});
        const data = await resp.json();
        if (data.ok) {{
            showToast('Исходник модели создан!');
            btn.disabled = false;
            btn.innerHTML = btn.dataset.label;
            loadData();
        }} else {{
            showToast('Ошибка: ' + (data.error || 'неизвестно'), true);
            btn.disabled = false;
            btn.innerHTML = btn.dataset.label;
        }}
    }} catch(e) {{
        showToast('Ошибка: ' + e.message, true);
        btn.disabled = false;
        btn.innerHTML = btn.dataset.label;
    }}
}}

async function deleteVideo() {{
    if (!confirm('Удалить это видео? Будет удалено из таблицы и Google Drive.')) return;
    showToast('Удаляю...');
    try {{
        const resp = await fetch('/api/ugc/' + INDEX, {{method:'DELETE'}});
        const data = await resp.json();
        if (data.ok) {{
            showToast('Удалено');
            setTimeout(() => location.href = '/', 1000);
        }} else {{
            showToast('Ошибка: ' + (data.error || 'неизвестно'), true);
        }}
    }} catch(e) {{ showToast('Ошибка: ' + e.message, true); }}
}}

loadData();
</script>
</body>
</html>"""


def run():
    uvicorn.run("dashboard.app:app", host="0.0.0.0", port=3220, log_level="info")


if __name__ == "__main__":
    run()
