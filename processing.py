"""
Video & carousel processing — invoked directly from the bots.
- Download video via yt-dlp
- Transcribe via Whisper API
- Translate SRT to Hebrew via the AI helper (OpenAI-compatible, Gemini fallback)
- Extract first frame + generate a model reference photo
- Generate Hebrew carousel slides
"""
import os
import asyncio
import tempfile
import logging
import json
import re
import aiohttp
from pathlib import Path

from ai_helper import call_ai, call_ai_vision

logger = logging.getLogger("processing")

GEMINI_KEY = os.environ.get("GEMINI_API_KEY", "")
OPENAI_KEY = os.environ.get("OPENAI_API_KEY", "")
CAROUSEL_SERVER = os.environ.get("CAROUSEL_SERVER_URL", "http://localhost:3200")
BRAND_NAME = os.environ.get("BRAND_NAME", "Your Brand")
TMP_DIR = "/tmp/content-bots"
os.makedirs(TMP_DIR, exist_ok=True)


# === Video Download ===

async def download_video(url: str) -> str | None:
    """Download video via yt-dlp. Returns the file path."""
    out_path = os.path.join(TMP_DIR, f"video_{hash(url) & 0xFFFFFFFF}.mp4")
    if os.path.exists(out_path) and os.path.getsize(out_path) > 1000:
        return out_path
    proc = await asyncio.create_subprocess_exec(
        "yt-dlp", "-f", "mp4/best", "-o", out_path, "--no-playlist",
        "--socket-timeout", "30", "--max-filesize", "50M",
        url,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    if proc.returncode == 0 and os.path.exists(out_path):
        logger.info(f"Downloaded: {out_path} ({os.path.getsize(out_path)} bytes)")
        return out_path
    logger.error(f"yt-dlp failed: {stderr.decode()[:300]}")
    return None


# === Audio Extraction ===

async def extract_audio(video_path: str) -> str | None:
    """Extract audio from video via ffmpeg."""
    audio_path = video_path.replace(".mp4", ".mp3")
    if os.path.exists(audio_path) and os.path.getsize(audio_path) > 100:
        return audio_path
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-y", "-i", video_path, "-vn", "-acodec", "libmp3lame",
        "-ar", "16000", "-ac", "1", "-q:a", "6", audio_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await proc.communicate()
    if proc.returncode == 0 and os.path.exists(audio_path):
        return audio_path
    return None


# === Whisper Transcription ===

async def transcribe_whisper(audio_path: str) -> str | None:
    """Transcribe via the OpenAI Whisper API. Returns SRT."""
    async with aiohttp.ClientSession() as session:
        data = aiohttp.FormData()
        data.add_field("file", open(audio_path, "rb"), filename="audio.mp3", content_type="audio/mpeg")
        data.add_field("model", "whisper-1")
        data.add_field("response_format", "srt")
        async with session.post(
            "https://api.openai.com/v1/audio/transcriptions",
            headers={"Authorization": f"Bearer {OPENAI_KEY}"},
            data=data,
            timeout=aiohttp.ClientTimeout(total=120),
        ) as resp:
            if resp.status == 200:
                srt = await resp.text()
                logger.info(f"Whisper SRT: {len(srt)} chars")
                return srt
            else:
                err = await resp.text()
                logger.error(f"Whisper error {resp.status}: {err[:200]}")
                return None


# === SRT Translation ===

async def translate_srt_to_hebrew(srt_text: str) -> str | None:
    """Translate an SRT file to Hebrew (AI helper primary, Gemini fallback)."""
    prompt = f"""Translate this SRT subtitle file to Hebrew.
Keep the exact same SRT format with timestamps. Only translate the text lines.
The translation should be natural, conversational Hebrew suitable for video subtitles.
Keep technical terms in English if they're commonly used in Hebrew tech context.

SRT content:
{srt_text}

Return ONLY the translated SRT, no explanations."""

    # Primary: AI helper
    try:
        text = await asyncio.to_thread(call_ai, prompt, 0.3, 8192)
        if text:
            text = re.sub(r'^```(?:srt)?\n?', '', text.strip())
            text = re.sub(r'\n?```$', '', text.strip())
            return text
    except Exception as e:
        logger.warning(f"ai_helper translate error: {e}")

    # Gemini fallback (dead-last)
    if not GEMINI_KEY:
        return None
    async with aiohttp.ClientSession() as session:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_KEY}"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.3, "maxOutputTokens": 8192},
        }
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status == 200:
                data = await resp.json()
                text = data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                text = re.sub(r'^```(?:srt)?\n?', '', text.strip())
                text = re.sub(r'\n?```$', '', text.strip())
                return text
            else:
                err = await resp.text()
                logger.error(f"Gemini translate error {resp.status}: {err[:200]}")
                return None


# === Full SRT Pipeline ===

async def get_srt_files(video_url: str) -> tuple[str | None, str | None, str | None, str | None]:
    """
    Full pipeline: video -> original SRT + Hebrew SRT.
    Returns (original_srt_path, hebrew_srt_path, original_srt_text, hebrew_srt_text)
    """
    # Download video
    video_path = await download_video(video_url)
    if not video_path:
        return None, None, None, "Failed to download video"

    # Extract audio
    audio_path = await extract_audio(video_path)
    if not audio_path:
        return None, None, None, "Failed to extract audio"

    # Transcribe
    srt_original = await transcribe_whisper(audio_path)
    if not srt_original:
        return None, None, None, "Whisper transcription error"

    # Save original SRT
    base = os.path.join(TMP_DIR, f"srt_{hash(video_url) & 0xFFFFFFFF}")
    orig_path = f"{base}_original.srt"
    with open(orig_path, "w", encoding="utf-8") as f:
        f.write(srt_original)

    # Translate
    srt_hebrew = await translate_srt_to_hebrew(srt_original)
    if not srt_hebrew:
        return orig_path, None, srt_original, "Hebrew translation error"

    heb_path = f"{base}_hebrew.srt"
    with open(heb_path, "w", encoding="utf-8") as f:
        f.write(srt_hebrew)

    return orig_path, heb_path, srt_original, srt_hebrew


# === First Frame Extraction ===

async def extract_first_frame(video_path: str) -> str | None:
    """Extract the first frame from a video."""
    frame_path = video_path.replace(".mp4", "_frame.jpg")
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-y", "-i", video_path, "-vframes", "1",
        "-q:v", "2", frame_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await proc.communicate()
    if proc.returncode == 0 and os.path.exists(frame_path):
        return frame_path
    return None


# === Model Photo Generation ===

async def generate_model_photo(video_url: str) -> tuple[str | None, str | None]:
    """
    Generate a model reference photo from the first frame of a video.
    Returns (photo_path, error_message)
    """
    video_path = await download_video(video_url)
    if not video_path:
        return None, "Failed to download video"

    frame_path = await extract_first_frame(video_path)
    if not frame_path:
        return None, "Failed to extract frame"

    # Read frame as base64
    import base64
    with open(frame_path, "rb") as f:
        frame_b64 = base64.b64encode(f.read()).decode()

    # Analyze frame with AI Vision (AI helper primary, Gemini fallback)
    vision_prompt = "Describe this person for a photo generation prompt. Include: gender, approximate age, ethnicity, hair style/color, clothing, pose, expression. Be specific and concise. Format as a single paragraph prompt suitable for image generation."
    description = ""
    try:
        description = await asyncio.to_thread(call_ai_vision, vision_prompt, frame_b64)
    except Exception as e:
        logger.warning(f"ai_helper vision error: {e}")

    # Gemini vision fallback (dead-last)
    if not description and GEMINI_KEY:
        async with aiohttp.ClientSession() as session:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_KEY}"
            payload = {
                "contents": [{
                    "parts": [
                        {"text": vision_prompt},
                        {"inlineData": {"mimeType": "image/jpeg", "data": frame_b64}},
                    ]
                }],
                "generationConfig": {"temperature": 0.5, "maxOutputTokens": 500},
            }
            async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    description = data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")

    if not description:
        return None, "Failed to describe frame"

    # Generate model photo with Gemini image generation
    gen_prompt = f"Professional studio photograph of {description}. Clean background, good lighting, looking at camera, suitable for video motion control reference. High quality, realistic."

    url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-exp:generateContent?key={GEMINI_KEY}"
    payload = {
        "contents": [{"parts": [{"text": gen_prompt}]}],
        "generationConfig": {"responseModalities": ["IMAGE", "TEXT"]},
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=60)) as resp:
            if resp.status != 200:
                err = await resp.text()
                # Fallback: return frame itself
                logger.warning(f"Gemini image gen failed {resp.status}: {err[:200]}, returning frame")
                return frame_path, None

            data = await resp.json()
            parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [])
            for part in parts:
                if "inlineData" in part:
                    import base64
                    img_data = base64.b64decode(part["inlineData"]["data"])
                    photo_path = os.path.join(TMP_DIR, f"model_{hash(video_url) & 0xFFFFFFFF}.jpg")
                    with open(photo_path, "wb") as f:
                        f.write(img_data)
                    return photo_path, None

    # Fallback: return the extracted frame
    return frame_path, "Generation failed, returning the original frame"


# === Carousel Processing ===

async def translate_carousel_text(text: str) -> str | None:
    """Translate carousel text to Hebrew (AI helper primary, Gemini fallback)."""
    prompt = f"""Translate this social media carousel text to Hebrew.
Keep it engaging, natural, and suitable for Instagram/TikTok IT education content.
Target audience: Hebrew-speaking tech students.

Original text:
{text}

Return ONLY the Hebrew translation, nothing else."""

    # Primary: AI helper
    try:
        result = await asyncio.to_thread(call_ai, prompt, 0.4, 2000)
        if result:
            return result
    except Exception as e:
        logger.warning(f"ai_helper carousel translate error: {e}")

    # Gemini fallback (dead-last)
    if not GEMINI_KEY:
        return None
    async with aiohttp.ClientSession() as session:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={GEMINI_KEY}"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"temperature": 0.4, "maxOutputTokens": 2000},
        }
        async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            if resp.status == 200:
                data = await resp.json()
                return data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
            return None


async def generate_carousel_image(text_hebrew: str, slide_number: int = 1) -> str | None:
    """Generate a Hebrew carousel slide image via the carousel server."""
    async with aiohttp.ClientSession() as session:
        payload = {
            "text": text_hebrew,
            "slide_number": slide_number,
            "layout": "text-on-solid",
            "brand": BRAND_NAME,
        }
        try:
            async with session.post(
                f"{CAROUSEL_SERVER}/generate",
                json=payload,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get("image_path") or data.get("url")
        except Exception as e:
            logger.error(f"Carousel server error: {e}")
    return None


# === Cleanup ===

def cleanup_video_files(video_url: str):
    """Remove temporary files for a video."""
    h = hash(video_url) & 0xFFFFFFFF
    for pattern in [f"video_{h}*", f"srt_{h}*", f"model_{h}*"]:
        import glob
        for f in glob.glob(os.path.join(TMP_DIR, pattern)):
            try:
                os.unlink(f)
            except Exception:
                pass
