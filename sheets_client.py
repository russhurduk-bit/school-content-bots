"""
Google Sheets reader — via a Google service account (OAuth2).
Uses a Google service-account credentials file (see the GOOGLE_SA_KEY
environment variable) with the Spreadsheets scope.
"""
import os
import asyncio
import logging
from functools import lru_cache

import aiohttp
from google.oauth2 import service_account
from google.auth.transport.requests import Request

logger = logging.getLogger(__name__)

SA_KEY_PATH = os.environ.get("GOOGLE_SA_KEY", "service-account.json")
SHEETS_BASE = "https://sheets.googleapis.com/v4/spreadsheets"
SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

_credentials = None


def _get_token() -> str:
    """Get an OAuth2 token for the service account."""
    global _credentials
    if _credentials is None:
        _credentials = service_account.Credentials.from_service_account_file(
            SA_KEY_PATH, scopes=SCOPES,
        )
    if not _credentials.valid:
        _credentials.refresh(Request())
    return _credentials.token


async def read_sheet(spreadsheet_id: str, range_name: str) -> list[list[str]]:
    """Read a range from Google Sheets."""
    token = await asyncio.to_thread(_get_token)
    url = f"{SHEETS_BASE}/{spreadsheet_id}/values/{range_name}"
    headers = {"Authorization": f"Bearer {token}"}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=headers) as resp:
            if resp.status == 200:
                data = await resp.json()
                return data.get("values", [])
            else:
                text = await resp.text()
                logger.error(f"Sheets error {resp.status}: {text[:200]}")
                return []


async def get_sheet_names(spreadsheet_id: str) -> list[str]:
    """Get the list of tabs (sheets) in a spreadsheet."""
    token = await asyncio.to_thread(_get_token)
    url = f"{SHEETS_BASE}/{spreadsheet_id}"
    headers = {"Authorization": f"Bearer {token}"}
    params = {"fields": "sheets.properties.title"}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=headers, params=params) as resp:
            if resp.status == 200:
                data = await resp.json()
                return [s["properties"]["title"] for s in data.get("sheets", [])]
            else:
                text = await resp.text()
                logger.error(f"Sheet names error {resp.status}: {text[:200]}")
                return []


async def update_cell(spreadsheet_id: str, range_name: str, value: str) -> bool:
    """Update a single cell in Google Sheets."""
    token = await asyncio.to_thread(_get_token)
    url = f"{SHEETS_BASE}/{spreadsheet_id}/values/{range_name}"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    params = {"valueInputOption": "RAW"}
    body = {"range": range_name, "values": [[value]]}
    async with aiohttp.ClientSession() as session:
        async with session.put(url, headers=headers, params=params, json=body) as resp:
            if resp.status == 200:
                return True
            else:
                text = await resp.text()
                logger.error(f"Sheets update error {resp.status}: {text[:200]}")
                return False


async def delete_row(spreadsheet_id: str, sheet_id: int, row_index: int) -> bool:
    """Delete a row from Google Sheets. sheet_id is the numeric sheet/tab ID, row_index is 0-based."""
    token = await asyncio.to_thread(_get_token)
    url = f"{SHEETS_BASE}/{spreadsheet_id}:batchUpdate"
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    body = {
        "requests": [{
            "deleteDimension": {
                "range": {
                    "sheetId": sheet_id,
                    "dimension": "ROWS",
                    "startIndex": row_index,
                    "endIndex": row_index + 1,
                }
            }
        }]
    }
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, json=body) as resp:
            if resp.status == 200:
                return True
            else:
                text = await resp.text()
                logger.error(f"Sheets delete row error {resp.status}: {text[:200]}")
                return False


async def get_sheet_id(spreadsheet_id: str, sheet_name: str) -> int | None:
    """Get numeric sheet ID by name."""
    token = await asyncio.to_thread(_get_token)
    url = f"{SHEETS_BASE}/{spreadsheet_id}"
    headers = {"Authorization": f"Bearer {token}"}
    params = {"fields": "sheets.properties"}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=headers, params=params) as resp:
            if resp.status == 200:
                data = await resp.json()
                for s in data.get("sheets", []):
                    if s["properties"]["title"] == sheet_name:
                        return s["properties"]["sheetId"]
            return None


async def count_rows(spreadsheet_id: str, sheet_name: str = "Sheet1") -> int:
    """Count rows (excluding the header)."""
    rows = await read_sheet(spreadsheet_id, f"'{sheet_name}'!A:A")
    return max(0, len(rows) - 1)
