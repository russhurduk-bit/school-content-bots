"""
n8n API client — trigger workflows, check execution status.

n8n v2.14+ removed /execute from the public API, so this client uses
cookie-based auth against the internal REST API (/rest/login +
/rest/workflows/ID/run) for triggering runs, and the public API
(/api/v1) with an API key for reading executions.

Configure via environment variables (see .env.example):
  N8N_BASE_URL, N8N_EMAIL, N8N_PASSWORD, N8N_API_URL, N8N_API_KEY
"""
import os
import asyncio
import aiohttp
import logging

logger = logging.getLogger(__name__)

N8N_BASE = os.environ.get("N8N_BASE_URL", "http://localhost:5678")
N8N_EMAIL = os.environ.get("N8N_EMAIL", "")
N8N_PASSWORD = os.environ.get("N8N_PASSWORD", "")
N8N_API_URL = os.environ.get("N8N_API_URL", "http://localhost:5678/api/v1")
N8N_API_KEY = os.environ.get("N8N_API_KEY", "")

_auth_cookie = ""


async def _ensure_login():
    """Login to n8n and store auth cookie."""
    global _auth_cookie
    if _auth_cookie:
        return

    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{N8N_BASE}/rest/login",
            json={"emailOrLdapLoginId": N8N_EMAIL, "password": N8N_PASSWORD},
        ) as resp:
            if resp.status == 200:
                cookie = resp.cookies.get("n8n-auth")
                if cookie:
                    _auth_cookie = cookie.value
                    logger.info("n8n login OK")
                else:
                    logger.error("n8n login: no cookie in response")
            else:
                text = await resp.text()
                logger.error(f"n8n login failed: {resp.status} {text[:200]}")


def _reset_auth():
    global _auth_cookie
    _auth_cookie = ""


def _headers():
    return {"Cookie": f"n8n-auth={_auth_cookie}", "Content-Type": "application/json"}


async def execute_workflow(workflow_id: str, data: dict | None = None) -> dict:
    """Execute a workflow via /rest/workflows/ID/run."""
    await _ensure_login()
    if not _auth_cookie:
        return {"error": True, "detail": "Not logged in to n8n"}

    async with aiohttp.ClientSession() as session:
        # Get workflow to find start node
        async with session.get(f"{N8N_BASE}/rest/workflows/{workflow_id}", headers=_headers()) as resp:
            if resp.status != 200:
                return {"error": True, "detail": f"Cannot get workflow: {resp.status}"}
            wf = (await resp.json()).get("data", {})

        # Find trigger node
        trigger_name = None
        for node in wf.get("nodes", []):
            ntype = node.get("type", "").lower()
            if "trigger" in ntype or "webhook" in ntype or "schedule" in ntype:
                trigger_name = node.get("name")
                break

        import uuid
        run_payload = {
            "triggerToStartFrom": {"name": trigger_name} if trigger_name else None,
            "pushRef": str(uuid.uuid4()),
        }

        async with session.post(
            f"{N8N_BASE}/rest/workflows/{workflow_id}/run",
            json=run_payload,
            headers=_headers(),
            timeout=aiohttp.ClientTimeout(total=300),
        ) as resp:
            if resp.status == 200:
                result = await resp.json()
                data_resp = result.get("data", {})
                exec_id = data_resp.get("executionId", data_resp.get("id", "?"))
                logger.info(f"Workflow {workflow_id} executed: {exec_id}")
                return {"id": exec_id}
            else:
                text = await resp.text()
                logger.error(f"n8n run error {resp.status}: {text[:300]}")
                # Reset login on 401
                if resp.status == 401:
                    _reset_auth()
                return {"error": True, "status": resp.status, "detail": text[:300]}


async def activate_workflow(workflow_id: str, active: bool = True) -> dict:
    await _ensure_login()
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{N8N_BASE}/rest/workflows/{workflow_id}", headers=_headers()) as resp:
            wf = (await resp.json()).get("data", {})
            vid = wf.get("versionId", "")
        endpoint = "activate" if active else "deactivate"
        async with session.post(
            f"{N8N_BASE}/rest/workflows/{workflow_id}/{endpoint}",
            json={"versionId": vid},
            headers=_headers(),
        ) as resp:
            return await resp.json()


async def get_workflow(workflow_id: str) -> dict:
    await _ensure_login()
    async with aiohttp.ClientSession() as session:
        async with session.get(f"{N8N_BASE}/rest/workflows/{workflow_id}", headers=_headers()) as resp:
            return await resp.json()


async def get_executions(workflow_id: str, limit: int = 5) -> list:
    headers = {"X-N8N-API-KEY": N8N_API_KEY} if N8N_API_KEY else {}
    async with aiohttp.ClientSession() as session:
        async with session.get(
            f"{N8N_API_URL}/executions",
            headers=headers,
            params={"workflowId": workflow_id, "limit": limit},
        ) as resp:
            data = await resp.json()
            return data.get("data", [])


async def get_execution(execution_id: str) -> dict:
    headers = {"X-N8N-API-KEY": N8N_API_KEY} if N8N_API_KEY else {}
    async with aiohttp.ClientSession() as session:
        async with session.get(
            f"{N8N_API_URL}/executions/{execution_id}",
            headers=headers,
        ) as resp:
            return await resp.json()
