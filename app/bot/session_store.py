"""Local JSON file persistence for Telegram user sessions (no database required)."""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
from typing import Any, Dict, Optional

import app.config as app_config

_lock: Optional[asyncio.Lock] = None
_lock_loop: Optional[asyncio.AbstractEventLoop] = None


def _get_lock() -> asyncio.Lock:
    """Return an asyncio.Lock scoped to the currently running event loop."""
    global _lock, _lock_loop
    loop = asyncio.get_running_loop()
    if _lock is None or _lock_loop is not loop:
        _lock = asyncio.Lock()
        _lock_loop = loop
    return _lock


def _sessions_file() -> str:
    return str(getattr(app_config, "USER_SESSIONS_FILE", "") or "").strip() or os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
        "sessions",
        "user_sessions.json",
    )


def _read_all_sync(path: str) -> Dict[str, Dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        if isinstance(data, dict):
            return data
    except (OSError, ValueError, TypeError):
        return {}
    return {}


def _write_all_sync(path: str, data: Dict[str, Dict[str, Any]]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".sessions_", suffix=".tmp", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        if os.name == "posix":
            try:
                os.chmod(tmp_path, 0o600)
            except OSError:
                pass
        os.replace(tmp_path, path)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        raise


async def save_user_session(user_id: int, session_string: str, api_id: int, api_hash: str) -> None:
    """Persist a user's Telegram session locally."""
    path = _sessions_file()
    async with _get_lock():
        data = _read_all_sync(path)
        data[str(int(user_id))] = {
            "user_id": int(user_id),
            "session_string": session_string,
            "api_id": int(api_id),
            "api_hash": api_hash,
        }
        _write_all_sync(path, data)


async def get_user_session(user_id: int) -> Optional[Dict[str, Any]]:
    """Return a user's persisted session dict, or None if not logged in."""
    path = _sessions_file()
    async with _get_lock():
        data = _read_all_sync(path)
        entry = data.get(str(int(user_id)))
        return dict(entry) if isinstance(entry, dict) else None


async def delete_user_session(user_id: int) -> None:
    """Remove a user's persisted session (e.g., when revoked/dead)."""
    path = _sessions_file()
    async with _get_lock():
        data = _read_all_sync(path)
        if str(int(user_id)) in data:
            del data[str(int(user_id))]
            _write_all_sync(path, data)
