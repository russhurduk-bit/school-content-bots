"""
Google Drive client — list folders, download/proxy files via a service account.
Uses a Google service-account credentials file (see the GOOGLE_SA_KEY
environment variable).
"""
import os
import re
import json
import asyncio
import logging
from functools import lru_cache

import aiohttp
from google.oauth2 import service_account
from google.auth.transport.requests import Request

logger = logging.getLogger(__name__)

SA_KEY_PATH = os.environ.get("GOOGLE_SA_KEY", "service-account.json")
DRIVE_BASE = "https://www.googleapis.com/drive/v3"
SCOPES = [
    "https://www.googleapis.com/auth/drive",
]

_credentials = None


def _get_token() -> str:
    global _credentials
    if _credentials is None:
        _credentials = service_account.Credentials.from_service_account_file(
            SA_KEY_PATH, scopes=SCOPES,
        )
    if not _credentials.valid:
        _credentials.refresh(Request())
    return _credentials.token


def extract_file_id(url: str) -> str | None:
    """Extract Google Drive file/folder ID from various URL formats."""
    if not url:
        return None
    # Direct ID (no slashes)
    if re.match(r'^[a-zA-Z0-9_-]{10,}$', url):
        return url
    # /folders/ID or /d/ID patterns
    m = re.search(r'(?:/folders/|/d/|id=)([a-zA-Z0-9_-]+)', url)
    return m.group(1) if m else None


async def list_folder(folder_id: str, dedupe: bool = True) -> list[dict]:
    """List files in a Google Drive folder. Returns sorted by name, deduplicated."""
    token = await asyncio.to_thread(_get_token)
    headers = {"Authorization": f"Bearer {token}"}
    params = {
        "q": f"'{folder_id}' in parents and trashed=false",
        "fields": "files(id,name,mimeType,size,thumbnailLink)",
        "pageSize": "100",
        "orderBy": "name",
    }
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{DRIVE_BASE}/files", headers=headers, params=params) as resp:
            if resp.status == 200:
                data = await resp.json()
                files = data.get("files", [])
                # Deduplicate by name — keep first occurrence only
                if dedupe:
                    seen = set()
                    unique = []
                    for f in files:
                        if f["name"] not in seen:
                            seen.add(f["name"])
                            unique.append(f)
                    files = unique
                # Sort numerically if filenames are like 1.png, 2.png, etc.
                def sort_key(f):
                    name = f.get("name", "")
                    m = re.match(r'(\d+)', name)
                    return int(m.group(1)) if m else 999
                files.sort(key=sort_key)
                return files
            else:
                text = await resp.text()
                logger.error(f"Drive list error {resp.status}: {text[:200]}")
                return []


async def get_file_metadata(file_id: str) -> dict:
    """Get file metadata."""
    token = await asyncio.to_thread(_get_token)
    headers = {"Authorization": f"Bearer {token}"}
    params = {"fields": "id,name,mimeType,size,thumbnailLink,videoMediaMetadata"}
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{DRIVE_BASE}/files/{file_id}", headers=headers, params=params) as resp:
            if resp.status == 200:
                return await resp.json()
            return {}


async def download_file(file_id: str) -> tuple[bytes, str, str]:
    """Download file content. Returns (bytes, mime_type, filename)."""
    token = await asyncio.to_thread(_get_token)
    headers = {"Authorization": f"Bearer {token}"}

    # First get metadata
    meta = await get_file_metadata(file_id)
    mime = meta.get("mimeType", "application/octet-stream")
    name = meta.get("name", "file")

    # Download
    async with aiohttp.ClientSession() as session:
        async with session.get(
            f"{DRIVE_BASE}/files/{file_id}",
            headers=headers,
            params={"alt": "media"},
        ) as resp:
            if resp.status == 200:
                data = await resp.read()
                return data, mime, name
            else:
                text = await resp.text()
                logger.error(f"Drive download error {resp.status}: {text[:200]}")
                return b"", mime, name


async def create_folder(name: str, parent_id: str) -> str | None:
    """Create a folder in Drive. Returns folder ID."""
    token = await asyncio.to_thread(_get_token)
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    body = {
        "name": name,
        "mimeType": "application/vnd.google-apps.folder",
        "parents": [parent_id],
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(f"{DRIVE_BASE}/files", headers=headers, json=body) as resp:
            if resp.status == 200:
                data = await resp.json()
                return data.get("id")
            else:
                text = await resp.text()
                logger.error(f"Drive create folder error {resp.status}: {text[:200]}")
                return None


async def upload_file(name: str, parent_id: str, content: bytes, mime_type: str = "image/png") -> str | None:
    """Upload a file to Drive. Returns file ID."""
    token = await asyncio.to_thread(_get_token)
    import aiohttp
    from aiohttp import MultipartWriter

    metadata = json.dumps({"name": name, "parents": [parent_id]})

    # Use multipart upload
    headers = {"Authorization": f"Bearer {token}"}
    url = "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart"

    with aiohttp.MultipartWriter("related") as mpwriter:
        part1 = mpwriter.append(metadata)
        part1.set_content_disposition("form-data", name="metadata")
        part1.headers[aiohttp.hdrs.CONTENT_TYPE] = "application/json"

        part2 = mpwriter.append(content)
        part2.set_content_disposition("form-data", name="file")
        part2.headers[aiohttp.hdrs.CONTENT_TYPE] = mime_type

        async with aiohttp.ClientSession() as session:
            async with session.post(url, data=mpwriter, headers=headers) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return data.get("id")
                else:
                    text = await resp.text()
                    logger.error(f"Drive upload error {resp.status}: {text[:200]}")
                    return None


async def replace_file(file_id: str, content: bytes, mime_type: str = "image/png") -> bool:
    """Replace content of existing file in Drive."""
    token = await asyncio.to_thread(_get_token)
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": mime_type,
    }
    url = f"https://www.googleapis.com/upload/drive/v3/files/{file_id}?uploadType=media"
    async with aiohttp.ClientSession() as session:
        async with session.patch(url, data=content, headers=headers) as resp:
            return resp.status == 200


async def find_subfolder(parent_id: str, name: str) -> str | None:
    """Find a subfolder by name in parent folder."""
    token = await asyncio.to_thread(_get_token)
    headers = {"Authorization": f"Bearer {token}"}
    params = {
        "q": f"'{parent_id}' in parents and name='{name}' and mimeType='application/vnd.google-apps.folder' and trashed=false",
        "fields": "files(id,name)",
    }
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{DRIVE_BASE}/files", headers=headers, params=params) as resp:
            if resp.status == 200:
                data = await resp.json()
                files = data.get("files", [])
                return files[0]["id"] if files else None
            return None


async def delete_file(file_id: str) -> bool:
    """Delete a file from Drive."""
    token = await asyncio.to_thread(_get_token)
    headers = {"Authorization": f"Bearer {token}"}
    async with aiohttp.ClientSession() as session:
        async with session.delete(f"{DRIVE_BASE}/files/{file_id}", headers=headers) as resp:
            return resp.status == 204


async def delete_folder_recursive(folder_id: str) -> int:
    """Delete all files in a folder, then the folder itself. Returns count deleted."""
    files = await list_folder(folder_id, dedupe=False)
    count = 0
    for f in files:
        if f.get("mimeType") == "application/vnd.google-apps.folder":
            count += await delete_folder_recursive(f["id"])
        else:
            if await delete_file(f["id"]):
                count += 1
    await delete_file(folder_id)
    return count
