# Content-Pipeline Bots + Operator Dashboard

A small automation suite for a content-production team. Two
[aiogram](https://docs.aiogram.dev/) Telegram bots let operators page through
content pulled from Google Sheets and trigger [n8n](https://n8n.io/) workflows
(OCR, translate-to-Hebrew, generate slides, transcribe, model-reference frame
generation). A FastAPI dashboard gives the same team a richer web view with
media preview, per-slide regenerate/approve, status editing and rate limiting.

The heavy lifting (scraping, transcription, image/video generation, Drive
uploads) lives in n8n workflows; these bots and the dashboard are thin,
operator-facing control surfaces over that pipeline plus shared Google
Sheets/Drive clients.

## Architecture

```
┌──────────────┐   ┌──────────────┐        ┌──────────────────────┐
│ carousel_bot │   │  ugc_bot     │        │  dashboard (FastAPI) │
│  (aiogram)   │   │  (aiogram)   │        │  web UI + JSON API   │
└──────┬───────┘   └──────┬───────┘        └──────────┬───────────┘
       │                  │                           │
       └───────────┬──────┴───────────────────────────┘
                   │  shared clients
        ┌──────────┼───────────────┬──────────────┐
        ▼          ▼               ▼              ▼
  sheets_client  drive_client  n8n_client     ai_helper
   (Google       (Google       (cookie-auth   (OpenAI-compatible
    Sheets)       Drive)        + public API)  chat/vision)
        │          │               │
        ▼          ▼               ▼
   Google Sheets  Google Drive   n8n workflows
   (pipeline      (media/SRT/    (OCR, translate,
    state)         slides)        generate, transcribe)
```

### File overview

| File | Purpose |
|------|---------|
| `carousel_bot.py` | aiogram bot: review carousels from Sheets, trigger OCR → Hebrew translation → slide generation, browse Drive folders, regenerate individual slides. |
| `ugc_bot.py` | aiogram bot: review UGC videos from Sheets, trigger transcription (Whisper → SRT → Hebrew) and model-reference photo generation; also a "translate my video" mode that forwards an uploaded video to an n8n webhook. |
| `n8n_client.py` | Async n8n client. Cookie auth against the internal REST API to trigger runs; public API (`/api/v1`) with an API key to read executions. |
| `sheets_client.py` | Async Google Sheets client (service account): read ranges, list tabs, update cells, delete rows. |
| `drive_client.py` | Async Google Drive client (service account): list/download/upload/replace/delete files and folders, URL→id extraction. |
| `ai_helper.py` | Synchronous thin wrappers over an OpenAI-compatible Chat Completions endpoint (`call_ai`, `call_ai_vision`). Standard-library only. |
| `processing.py` | Standalone processing helpers: yt-dlp download, ffmpeg audio/frame extraction, Whisper transcription, Hebrew translation, model-photo and carousel-image generation. |
| `dashboard/app.py` | FastAPI operator dashboard: cached Sheets views, Drive media proxy with disk cache, status editing, per-slide regenerate/approve, direct SRT/model creation, rate limiting. |

### Dashboard highlights

- **Cached Sheets views** — spreadsheet data cached in-process (5 min TTL) with a background refresher, so pages load instantly.
- **Drive media proxy with disk cache** — `/api/drive/file/{id}` streams Drive files through the app and caches them on disk for reuse.
- **Status editing** — inline status changes written straight back to the sheet.
- **Per-slide regenerate / approve** — regenerate a single carousel slide into a `_regen` staging folder, preview old-vs-new side by side, then approve to replace it.
- **Direct actions** — create SRTs (Whisper + GPT translation) and extract a model-reference frame without leaving the dashboard.
- **Rate limiting** — a simple per-endpoint limiter guards the expensive operations.

## Environment configuration

Copy `.env.example` to `.env` and fill in the values.

| Variable | Description |
|----------|-------------|
| `N8N_BASE_URL` | n8n instance base URL (cookie-auth REST calls). |
| `N8N_EMAIL` / `N8N_PASSWORD` | n8n login used to obtain the auth cookie. |
| `N8N_API_URL` | n8n public API base (`/api/v1`), for reading executions. |
| `N8N_API_KEY` | n8n public API key. |
| `N8N_TRANSLATE_WEBHOOK` | Webhook the UGC bot POSTs uploaded videos to. |
| `GOOGLE_SA_KEY` | Path to the Google service-account JSON key (Sheets + Drive). |
| `CAROUSEL_BOT_TOKEN` / `UGC_BOT_TOKEN` | Telegram bot tokens from @BotFather. |
| `OWNER_ID` | Numeric Telegram id always allowed (0 = disabled). |
| `CAROUSEL_ALLOWED_IDS` / `UGC_ALLOWED_IDS` | Comma-separated allowed Telegram ids (empty = allow all). |
| `CAROUSEL_SHEET_ID` / `UGC_SHEET_ID` | Spreadsheet ids backing each pipeline. |
| `WF_CAROUSEL_OCR`, `WF_CAROUSEL_TRANSLATOR`, `WF_CAROUSEL_GENERATOR`, `WF_CAROUSEL_QC`, `WF_QC_EXPORT` | Carousel-pipeline n8n workflow ids. |
| `WF_UGC_FINDER`, `WF_UGC_MODEL_REF`, `WF_UGC_TRANSCRIBER`, `WF_UGC_TRANSLATE` | UGC-pipeline n8n workflow ids. |
| `CAROUSEL_SERVER_URL` | HTTP endpoint of the slide-generator service. |
| `GEMINI_API_KEY` | Gemini key (fallback for translation/vision/image generation). |
| `OPENAI_API_KEY` | OpenAI key (Whisper + dashboard GPT translation). |
| `AI_BASE_URL` / `AI_API_KEY` | OpenAI-compatible endpoint used by `ai_helper.py`. |
| `AI_MODEL` / `AI_VISION_MODEL` | Model ids for `ai_helper` text and vision calls. |
| `BRAND_NAME` | Brand name stamped onto generated carousel slides. |
| `DASHBOARD_BASE_URL` | Public base URL of the dashboard (used to build served file links). |

## Quick start

```bash
# 1. Install Python deps
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Configure
cp .env.example .env
#   edit .env, and place your Google service-account key at $GOOGLE_SA_KEY

# 3. Run a bot
python carousel_bot.py
python ugc_bot.py

# 4. Run the dashboard (FastAPI + uvicorn)
uvicorn dashboard.app:app --host 0.0.0.0 --port 8000
```

## External dependencies

These are **not** installed by `requirements.txt` and must be available in the
environment:

- **An n8n instance** hosting the referenced workflows (OCR, translate,
  generate, transcribe, model-ref).
- **A Google service account** with access to the Sheets and Drive resources,
  its JSON key pointed to by `GOOGLE_SA_KEY`.
- **ffmpeg** and **yt-dlp** — CLI tools used by `processing.py` and the
  dashboard for audio/frame extraction and video download.
- **An OpenAI-compatible API** for `ai_helper.py` (and OpenAI Whisper for
  transcription).

## Notes

This is a sanitized public showcase: all credentials, ids, tokens and
brand-specific values have been removed and replaced with environment variables
and neutral placeholders. Provide your own via `.env`.
