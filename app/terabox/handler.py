"""
terabox/handler.py — Telegram bot handler for TeraBox share links.

Flow
----
1.  Parse surl from the share link.
2.  Enumerate all files in the share (recursive for folders).
3.  Transfer files into a temporary folder on the bot owner's TeraBox account.
4.  Obtain dlink URLs for the transferred files.
5.  Stream each file from TeraBox and upload to Telegram (backup group) via
    the existing upload_stream pipeline.
6.  Send photos as an album, videos as an album, then other files individually
    to the requesting user.
7.  Delete the temporary folder from TeraBox.
"""
from __future__ import annotations

import asyncio
import os
import random
import re
import uuid
from typing import Any, Dict, List, Optional, Tuple

import aiohttp

from pyrogram import Client
from pyrogram.errors import FloodWait

from app.utils.message import safe_edit, clear_reply_markup
from pyrogram.types import Message, InlineKeyboardMarkup, InlineKeyboardButton, CallbackQuery

from app.bot.session_store import get_user_session
from app.utils.streamer import upload_stream
from app.utils.telegram_media import (
    StagedMedia,
    build_uploaded_media,
    send_media_direct,
    send_staged_album,
    stage_uploaded_media,
    upload_thumb_bytes,
)
from app.terabox.streamer import TeraBoxMediaStreamer
from app.terabox.progress import ProgressTracker

# ---------------------------------------------------------------------------
# Multi-domain regex for TeraBox share links
# ---------------------------------------------------------------------------

_TERABOX_DOMAINS = (
    r"terabox\.com|1024terabox\.com|1024tera\.com|freeterabox\.com"
    r"|terabox\.app|teraboxapp\.com"
)

# Broad pattern used as a Pyrogram message filter — matches both
# /s/CODE and /sharing/link?surl=CODE formats, with or without scheme.
TERABOX_LINK_PATTERN = re.compile(
    r"(?:https?://)?"                       # scheme is optional
    r"(?:[\w-]+\.)*"                        # any subdomains (www., dm., etc.)
    r"(?:" + _TERABOX_DOMAINS + r")"
    r"(?:/s/[a-zA-Z0-9_-]+"                 # /s/CODE format
    r"|/sharing/link\?[^\s]*surl=[a-zA-Z0-9_-]+)"  # /sharing/link?surl=CODE
)


def _extract_terabox_info(text: str) -> Optional[Tuple[str, str]]:
    """
    Extract (share_host, surl) from a TeraBox link in *text*.

    Supports:
      - https://1024terabox.com/s/CODE
      - https://dm.1024tera.com/sharing/link?surl=CODE&...
      - Links without http/https prefix

    Returns ``None`` when no valid link is found.
    """
    # Normalise: ensure a scheme is present so the regexes work uniformly
    normalized = text.strip()
    if not re.match(r"https?://", normalized, re.IGNORECASE):
        normalized = "https://" + normalized

    # Try /s/CODE format
    m = re.search(
        r"https?://(?:[\w-]+\.)*"
        r"(" + _TERABOX_DOMAINS + r")/s/([a-zA-Z0-9_-]+)",
        normalized,
    )
    if m:
        return m.group(1), m.group(2)

    # Try /sharing/link?surl=CODE format
    m = re.search(
        r"https?://(?:[\w-]+\.)*"
        r"(" + _TERABOX_DOMAINS + r")/sharing/link\?[^\s]*?surl=([a-zA-Z0-9_-]+)",
        normalized,
    )
    if m:
        surl = m.group(2)
        # The /s/ URL format is /s/1{surl} — the leading "1" is a share-type
        # prefix that TeraBox strips in sharing/link.  The API shorturl param
        # requires this prefix, so add it back when it's missing.
        if not surl.startswith("1"):
            surl = "1" + surl
        return m.group(1), surl

    return None

# ---------------------------------------------------------------------------
# File classification helpers (delegated to shared module)
# ---------------------------------------------------------------------------

from app.utils.media import (
    PHOTO_EXTS, VIDEO_EXTS, AUDIO_EXTS, MAX_FILE_SIZE,
    ext as _ext, classify as _classify, mime as _mime,
    SKIP_PATTERN,
)


# ---------------------------------------------------------------------------
# Helper: recursively collect files from YOUR OWN TeraBox directory
# ---------------------------------------------------------------------------

async def _collect_own_files(
    tb_client,
    remote_dir: str,
    depth: int = 0,
    max_depth: int = 5,
) -> List[Dict[str, Any]]:
    """
    Recursively list files inside your own TeraBox directory (api/list).
    Delegates full pagination to ``tb_client.get_remote_dir_all`` so ALL
    files are collected even when ``has_more`` is omitted by TeraBox.
    """
    if depth > max_depth:
        return []

    result = await tb_client.get_remote_dir_all(remote_dir)
    if not result or result.get("errno", -1) != 0:
        return []

    entries = result.get("list", [])
    if not entries:
        return []

    files: List[Dict[str, Any]] = []
    for entry in entries:
        if str(entry.get("isdir", "0")) != "0":
            sub = await _collect_own_files(
                tb_client,
                remote_dir=entry.get("path", ""),
                depth=depth + 1,
                max_depth=max_depth,
            )
            files.extend(sub)
        else:
            files.append(entry)

    return files


# ---------------------------------------------------------------------------
# Helper: send one TeraBox file to backup group via raw API
# ---------------------------------------------------------------------------

async def _download_thumb_bytes(thumb_url: str, cookie_str: str) -> Optional[bytes]:
    """Download a thumbnail image from TeraBox. Returns raw bytes or None."""
    if not thumb_url:
        return None
    try:
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Cookie": cookie_str,
            "Referer": "https://www.terabox.com/",
        }
        async with aiohttp.ClientSession() as session:
            async with session.get(
                thumb_url, headers=headers,
                allow_redirects=True,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as resp:
                if resp.status == 200:
                    data = await resp.read()
                    if len(data) > 100:  # sanity check
                        return data
    except Exception as e:
        print(f"[TeraBox] _download_thumb_bytes error: {e}")
    return None


async def _upload_terabox_file(
    bot: Client,
    tb_client,
    user_id: int,
    dlink: str,
    file_size: int,
    file_name: str,
    thumb_url: str = "",
    tracker: Optional[ProgressTracker] = None,
) -> Optional[StagedMedia]:
    """Download from TeraBox and stage on Telegram via ``UploadMedia`` (no backup group)."""
    try:
        on_dl = tracker.add_downloaded if tracker else None
        on_ul = tracker.add_uploaded if tracker else None

        streamer = TeraBoxMediaStreamer(
            tb_client, dlink, file_size, file_name,
            on_download_chunk=on_dl,
        )

        input_file = await upload_stream(bot, streamer, file_name, on_upload_chunk=on_ul)

        kind = _classify(file_name)
        mime_type = _mime(file_name)

        thumb_input_file = None
        if kind == "video" and thumb_url:
            thumb_raw = await _download_thumb_bytes(thumb_url, tb_client._cookie_str)
            if thumb_raw:
                thumb_input_file = await upload_thumb_bytes(bot, thumb_raw, log_prefix="[TeraBox]")
                if thumb_input_file:
                    print(f"[TeraBox] Thumbnail uploaded for {file_name} ({len(thumb_raw)} bytes)")

        media = build_uploaded_media(
            input_file,
            file_name,
            kind,
            mime_type,
            thumb_input_file=thumb_input_file,
        )

        staged_raw = await stage_uploaded_media(
            bot, user_id, media, retries=5, log_prefix="[TeraBox]"
        )
        if staged_raw is None:
            return None
        return StagedMedia(raw_media=staged_raw, kind=kind, name=file_name, size=file_size)

    except Exception as e:
        print(f"[TeraBox] _upload_terabox_file error ({file_name}): {e}")
        import traceback; traceback.print_exc()
        return None


# ---------------------------------------------------------------------------
# Folder Selection
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Dynamic Folder Navigation for TeraBox temp_folder
# ---------------------------------------------------------------------------

_pending_tb_folders = {}

async def navigate_temp_folder(
    bot: Client,
    user_id: int,
    message: Message,
    tb_client,
    current_path: str,
    depth: int = 0,
) -> Tuple[str, str]:
    """
    Recursively navigate through temp_folder using inline keyboard.
    Queries tb_client.get_remote_dir() at each level and allows user to:
    - Drill down into subfolders
    - Select "Fail Semasa Sahaja" (files only from current folder)
    - Select "Muat Turun Semua" (all files including subfolders)
    - Cancel with "Batal"
    
    Returns: tuple (final_target_path, collect_mode)
        - final_target_path: path to collect files from
        - collect_mode: "all" (recursive), "files_only" (current folder only), or "cancel"
    """
    if depth > 10:
        return ("", "cancel")  # Safety limit
    
    # Query the directory (all pages)
    try:
        result = await tb_client.get_remote_dir_all(current_path)
    except Exception as e:
        print(f"[TeraBox] navigate_temp_folder error querying {current_path}: {e}")
        return ("", "cancel")
    
    if not result or result.get("errno", -1) != 0:
        print(f"[TeraBox] get_remote_dir_all failed for {current_path}: errno={result.get('errno') if result else 'None'}")
        return ("", "cancel")
    
    entries = result.get("list", [])
    if not entries:
        # Empty folder — return current path with files_only mode
        await message.reply_text("📂 Folder kosong. Memilih mode download…")
        return (current_path, "files_only")
    
    # Separate folders and files
    subfolders = [e for e in entries if str(e.get("isdir", "0")) != "0"]
    files_here = [e for e in entries if str(e.get("isdir", "0")) == "0"]
    
    # Build inline keyboard (Telegram caps inline keyboards at 100 buttons)
    MAX_SUBFOLDER_BUTTONS = 90
    keyboard = []
    
    # Row 1: "Fail Semasa Sahaja" (if there are files in this folder)
    if files_here:
        btn_text = f"📄 Fail Semasa Sahaja ({len(files_here)})"
        keyboard.append([
            InlineKeyboardButton(
                btn_text,
                callback_data=f"tb_nav_files_{user_id}_{depth}"
            )
        ])
    
    # Rows 2+: Subfolder buttons
    for idx, folder in enumerate(subfolders[:MAX_SUBFOLDER_BUTTONS]):
        folder_name = folder.get("server_filename", f"Folder {idx+1}")
        if len(folder_name) > 25:
            folder_name = folder_name[:22] + "…"
        btn_text = f"📁 {folder_name}"
        keyboard.append([
            InlineKeyboardButton(
                btn_text,
                callback_data=f"tb_nav_folder_{user_id}_{depth}_{idx}"
            )
        ])
    
    # Row N-1: "Muat Turun Semua" (all files recursive from this point)
    keyboard.append([
        InlineKeyboardButton(
            "📦 Muat Turun Semua",
            callback_data=f"tb_nav_all_{user_id}_{depth}"
        )
    ])
    
    # Row N: "Batal" (cancel)
    keyboard.append([
        InlineKeyboardButton(
            "❌ Batal",
            callback_data=f"tb_nav_cancel_{user_id}_{depth}"
        )
    ])
    
    # Create future for this navigation level and store context
    future = asyncio.Future()
    nav_key = f"{user_id}_{depth}"
    _pending_tb_folders[nav_key] = {
        "future": future,
        "current_path": current_path,
        "subfolders": subfolders,
        "files_here": files_here,
        "tb_client": tb_client,
        "bot": bot,
        "message": message,
        "depth": depth,
    }
    
    folder_display = current_path if current_path != "/" else "📂 Root"
    extra_note = ""
    if len(subfolders) > MAX_SUBFOLDER_BUTTONS:
        extra_note = (
            f"\n_(Menunjukkan {MAX_SUBFOLDER_BUTTONS} daripada {len(subfolders)} subfolder; "
            f"**Muat Turun Semua** tetap memuat turun semua subfolder)_"
        )
    prompt = await message.reply_text(
        f"📂 **Pilih folder atau mod muat turun:**\n\n"
        f"Lokasi: `{folder_display}`\n"
        f"Kandungan: {len(subfolders)} subfolder, {len(files_here)} fail{extra_note}",
        reply_markup=InlineKeyboardMarkup(keyboard)
    )
    
    try:
        choice = await asyncio.wait_for(future, timeout=300.0)
        await prompt.delete()
        
        if choice == "cancel":
            return ("", "cancel")
        elif choice == "files":
            return (current_path, "files_only")
        elif choice == "all":
            return (current_path, "all")
        elif choice.startswith("folder_"):
            idx = int(choice.split("_")[-1])
            subfolder_path = subfolders[idx].get("path", "")
            if subfolder_path:
                return await navigate_temp_folder(bot, user_id, message, tb_client, subfolder_path, depth + 1)
        
        return (current_path, "files_only")
        
    except asyncio.TimeoutError:
        _pending_tb_folders.pop(nav_key, None)
        await prompt.edit_text("❌ Pemilihan folder tamat tempoh.")
        return ("", "cancel")
    finally:
        _pending_tb_folders.pop(nav_key, None)


async def handle_tb_folder_callback(bot: Client, callback_query: CallbackQuery) -> None:
    """Callback handler for tb_nav_ buttons."""
    user_id = callback_query.from_user.id
    cb_data = callback_query.data
    
    parts = cb_data.split("_")
    if len(parts) < 4:
        await callback_query.answer()
        return
        
    action = parts[2]
    stored_user_id = int(parts[3])
    stored_depth = int(parts[4])
    
    if stored_user_id != user_id:
        await callback_query.answer("❌ Ini bukan untuk anda", show_alert=True)
        return
        
    nav_key = f"{user_id}_{stored_depth}"
    nav_context = _pending_tb_folders.get(nav_key)
    
    if not nav_context:
        await callback_query.answer("⚠️ Sesi tamat", show_alert=True)
        return
        
    future = nav_context["future"]
    if future.done():
        return
        
    if action == "cancel":
        future.set_result("cancel")
        await callback_query.answer("Dibatalkan")
    elif action == "files":
        future.set_result("files")
        await callback_query.answer("Fail sahaja")
    elif action == "all":
        future.set_result("all")
        await callback_query.answer("Semua dipilih")
    elif action == "folder":
        subfolder_idx = int(parts[5])
        future.set_result(f"folder_{subfolder_idx}")
        await callback_query.answer("Folder dipilih")
    else:
        await callback_query.answer()

# ---------------------------------------------------------------------------
# Main handler
# ---------------------------------------------------------------------------

async def terabox_link_handler(bot: Client, message: Message) -> None:
    """Handler called when a user sends a TeraBox share link."""
    # -- Import here to avoid circular import (app.bot.main imports this file)
    from app.bot.main import (
        begin_process, has_free_slot, is_cancelled,
        process_cancel_keyboard, process_limit_message, release_process,
    )
    from app.terabox import get_terabox_client

    user_id = message.from_user.id

    # ---------------------------------------------------------------- Guards
    if not has_free_slot(user_id):
        await message.reply_text(process_limit_message())
        return

    user_session = await get_user_session(user_id)
    if not user_session:
        await message.reply_text("❌ Belum login. Sila /start untuk login.")
        return

    # ---------------------------------------------------------------- Parse link
    skip_non_videos = bool(SKIP_PATTERN.search(message.text or ""))
    parsed = _extract_terabox_info(message.text)
    if not parsed:
        return
    share_host, surl = parsed     # e.g. ("1024tera.com", "ZwBiS4hI1209mq7eGN6OXA")
    print(f"[TB:handler] user={user_id} raw_link={message.text.strip()!r} share_host={share_host!r} surl={surl!r} skip={skip_non_videos}")

    # ---------------------------------------------------------------- Start
    # This handler task *is* the job: reserve a slot and bind it to this task.
    slot = begin_process(user_id, None, "terabox")
    if slot is None:
        await message.reply_text(process_limit_message())
        return

    status_msg = await message.reply_text(
        "🔍 Parsing share link…",
        reply_markup=process_cancel_keyboard(slot.sid),
    )
    slot.status_msg = status_msg

    temp_folder: Optional[str] = None

    try:
        # 1. Initialise TeraBox client
        try:
            tb = await get_terabox_client()
        except RuntimeError as e:
            release_process(slot)
            await safe_edit(status_msg, f"❌ TeraBox tidak dikonfigurasi: {e}")
            return

        # 2. Get share metadata
        info = await tb.short_url_info(surl, share_host=share_host)
        print(f"[TB:handler] short_url_info full response: {info}")
        if not info or info.get("errno", -1) != 0:
            errno = info.get("errno") if info else "?"
            await safe_edit(status_msg, 
                f"❌ Link tidak sah atau telah tamat tempoh. (errno={errno})"
            )
            return

        share_id = str(info.get("shareid", ""))
        from_uk = str(info.get("uk", ""))
        print(f"[TB:handler] share_id={share_id!r} from_uk={from_uk!r}")

        # A real share always has positive numeric ids — "0"/"0" is the
        # placeholder an unreadable SPA page reports (see _is_valid_id).
        if not (share_id.isdigit() and int(share_id) > 0
                and from_uk.isdigit() and int(from_uk) > 0):
            print(f"[TB:handler] incomplete share metadata: {info}")
            await safe_edit(status_msg,
                "❌ Tidak dapat membaca maklumat link ini. "
                "Sila cuba semula atau guna link lain."
            )
            return

        # 3. Transfer ALL share items into a temp folder on YOUR TeraBox account first.
        #    We do this because share/list throws errno=105, so we navigate locally.
        root_items = info.get("file_list") or info.get("list", [])
        if not root_items:
            # Last chance: metadata is valid but the listing was not part of the
            # shorturlinfo payload — ask /share/list for the root directory.
            print("[TB:handler] no root items in metadata — retrying via short_url_list_all")
            await safe_edit(status_msg, "🔍 Membaca senarai fail…")
            listing = await tb.short_url_list_all(surl, "", share_host=share_host)
            if listing and listing.get("errno") == 0:
                root_items = listing.get("list") or listing.get("file_list") or []
        if not root_items:
            await safe_edit(status_msg,
                f"❌ Link ini tidak dapat dibaca atau tiada fail. (errno={info.get('errno', '?')})"
            )
            return

        temp_folder = f"/terabox_temp_{uuid.uuid4().hex[:12]}"
        await safe_edit(status_msg, "📁 Mencipta folder sementara dan memindahkan fail…")
        cd_result = await tb.create_dir(temp_folder)
        if not cd_result or cd_result.get("errno", -1) != 0:
            await safe_edit(status_msg, 
                "❌ Gagal mencipta folder sementara di TeraBox."
            )
            return

        root_fs_ids = [int(f["fs_id"]) for f in root_items]
        root_count = len(root_items)
        print(f"[TB:handler] transferring {root_count} root items: {root_fs_ids}")

        await safe_edit(status_msg, 
            f"➡️ Memindahkan {root_count} item ke akaun TeraBox anda…"
        )

        # Status callback for share_transfer_robust progress updates
        async def _transfer_status(text: str) -> None:
            try:
                await safe_edit(status_msg, text)
            except Exception:
                pass

        # Transfer in batches of 100 so very large root shares (>100 items)
        # do not exceed TeraBox per-request limits, while <=100 items run in
        # a single transfer call just as before.
        TRANSFER_BATCH_SIZE = 100
        total_batches = (len(root_fs_ids) + TRANSFER_BATCH_SIZE - 1) // TRANSFER_BATCH_SIZE

        for batch_idx in range(total_batches):
            if is_cancelled(user_id):
                await safe_edit(status_msg, "\ud83d\udeab **Proses dibatalkan!**\n\n\ud83d\udcbe Folder sementara sedang dibersihkan...")
                return

            batch_start = batch_idx * TRANSFER_BATCH_SIZE
            batch_ids = root_fs_ids[batch_start : batch_start + TRANSFER_BATCH_SIZE]
            if total_batches > 1:
                await safe_edit(
                    status_msg,
                    f"➡️ Memindahkan kumpulan {batch_idx + 1}/{total_batches} "
                    f"({len(batch_ids)} daripada {root_count} item)…",
                )

            # Use the robust multi-layer transfer method (6-layer bypass)
            transfer_result = await tb.share_transfer_robust(
                share_id, from_uk, batch_ids, temp_folder,
                on_status=_transfer_status,
            )
            print(f"[TB:handler] share_transfer_robust result (batch {batch_idx + 1}/{total_batches}): {transfer_result}")

            # Handle errno=400141 with batch-split retry: transfer files one at a time
            # Now with random jitter delays and robust method per-file
            if (transfer_result and transfer_result.get("errno") == 400141
                    and transfer_result.get("_retry_split") and len(batch_ids) > 1):
                print(f"[TB:handler] errno=400141 with split hint, retrying {len(batch_ids)} files individually with jitter")
                await safe_edit(status_msg, 
                    f"⚠️ Pemindahan pukal gagal, mencuba satu per satu ({len(batch_ids)} fail)…"
                )
                split_ok = True
                for idx_single, single_fid in enumerate(batch_ids, 1):
                    if is_cancelled(user_id):
                        await safe_edit(status_msg, "\ud83d\udeab **Proses dibatalkan!**\n\n\ud83d\udcbe Folder sementara sedang dibersihkan...")
                        return
                    await safe_edit(status_msg, 
                        f"➡️ Memindahkan fail {batch_start + idx_single}/{root_count}…"
                    )
                    # Use robust method for each individual file too
                    single_result = await tb.share_transfer_robust(
                        share_id, from_uk, [single_fid], temp_folder,
                        on_status=_transfer_status,
                    )
                    single_errno = single_result.get("errno", -1) if single_result else -1
                    print(f"[TB:handler] single transfer fs_id={single_fid}: errno={single_errno}")
                    if single_errno not in (0, 12):
                        print(f"[TB:handler] single transfer failed: {single_result}")
                        split_ok = False
                        break
                    # Random jitter 3-8s between individual transfers to avoid rate limiting
                    jitter = 3 + random.uniform(0, 5)
                    print(f"[TB:handler] split jitter: {jitter:.1f}s before next file")
                    await asyncio.sleep(jitter)
                if split_ok:
                    transfer_result = {"errno": 0, "_split": True}
                # If split failed, fall through to the error check below

            if not transfer_result or transfer_result.get("errno", -1) != 0:
                errno = transfer_result.get("errno") if transfer_result else "?"
                extra = transfer_result.get("task_id", "") if transfer_result else ""
                # errno=12 means "already exists" — that's OK, continue
                if transfer_result and transfer_result.get("errno") == 12:
                    print(f"[TB:handler] share_transfer errno=12 (already exists), continuing")
                else:
                    await safe_edit(status_msg, 
                        f"❌ Gagal memindahkan fail. (errno={errno}) {extra}"
                    )
                    return

            # 4. Wait for async transfer task to complete, then list files
            task_id = transfer_result.get("task_id") if transfer_result else None
            if task_id:
                await safe_edit(status_msg, "⏳ Menunggu pemindahan selesai…")
                print(f"[TB:handler] async task_id={task_id}, polling…")
                for poll_i in range(60):                       # max ~120 s
                    # Check for cancellation during polling
                    if is_cancelled(user_id):
                        await safe_edit(status_msg, "\ud83d\udeab **Proses dibatalkan!**\n\n\ud83d\udcbe Folder sementara sedang dibersihkan...")
                        return

                    await asyncio.sleep(2)
                    task_resp = await tb.query_share_task(str(task_id))
                    if task_resp:
                        t_status = task_resp.get("status", -1)
                        t_errno  = task_resp.get("errno", -1)
                        print(f"[TB:handler] task poll #{poll_i+1}: status={t_status} errno={t_errno}")
                        # API returns status as string "success"/"failed" or int 2/3
                        done = (
                            t_status in (2, "success")
                            or (t_status == -1 and t_errno == 0)
                        )
                        if done:
                            print(f"[TB:handler] task completed on poll #{poll_i+1}")
                            break
                        if t_status in (3, "failed"):
                            print(f"[TB:handler] task FAILED: {task_resp}")
                            await safe_edit(status_msg, "❌ Pemindahan gagal di sisi TeraBox.")
                            return
                else:
                    print("[TB:handler] task polling timed out after 120s")

        # Give TeraBox a moment to finalise the listing
        await asyncio.sleep(1)

        # 5. Nested navigation UI
        await status_msg.delete()
        target_dir, collect_mode = await navigate_temp_folder(bot, user_id, message, tb, temp_folder)
        
        if collect_mode == "cancel":
            release_process(slot)
            return
            
        status_msg = await message.reply_text(
            "📂 Menyusun senarai fail…",
            reply_markup=process_cancel_keyboard(slot.sid),
        )
        slot.status_msg = status_msg

        all_files: List[Dict[str, Any]] = []
        # If files_only, we don't recurse. If all, we do deeply.
        max_depth = 100 if collect_mode == "all" else 0
        
        for list_attempt in range(5):
            all_files = await _collect_own_files(tb, target_dir, depth=0, max_depth=max_depth)
            print(f"[TB:handler] collected {len(all_files)} file(s) from own dir (attempt {list_attempt+1})")
            if all_files:
                break
            print(f"[TB:handler] no files yet, retrying in 3s…")
            await asyncio.sleep(3)

        if all_files:
            for f in all_files[:5]:
                print(f"  └ {f.get('server_filename')} size={f.get('size')} fs_id={f.get('fs_id')}")
        if not all_files:
            await safe_edit(status_msg, "❌ Tiada fail dijumpai selepas pemindahan.")
            return

        total = len(all_files)

        if skip_non_videos:
            all_files = [f for f in all_files if _classify(f.get("server_filename", "file")) == "video"]
            print(f"[TB:handler] /skip filtered {total} -> {len(all_files)} video(s)")
            if not all_files:
                await safe_edit(status_msg, "❌ Tiada video dijumpai untuk dimuat naik.")
                return

        # 5. Validate sizes
        oversized = [f for f in all_files if int(f.get("size", 0)) > MAX_FILE_SIZE]
        if oversized:
            names = "\n".join(
                f"• `{f['server_filename']}` ({int(f['size']) / 1e9:.2f} GB)"
                for f in oversized
            )
            await safe_edit(status_msg, 
                f"❌ **{len(oversized)} fail melebihi had 2 GB:**\n\n{names}"
            )
            return

        # 6. Get dlink for each transferred file (batched to avoid API limits)
        await safe_edit(status_msg, "🔗 Mendapatkan link muat turun…")
        my_fs_ids = [int(f["fs_id"]) for f in all_files]

        DLINK_BATCH = 5  # TeraBox may limit how many dlinks per request
        dlink_map: Dict[int, str] = {}

        for batch_start in range(0, len(my_fs_ids), DLINK_BATCH):
            batch_ids = my_fs_ids[batch_start : batch_start + DLINK_BATCH]
            dl_result = await tb.download(batch_ids)
            if not dl_result or dl_result.get("errno", -1) != 0:
                print(f"[TB:handler] download batch failed: errno={dl_result.get('errno') if dl_result else 'None'}")
                continue
            # TeraBox returns dlinks under "dlink" or "info" depending on version
            dlink_list = dl_result.get("dlink", []) or dl_result.get("info", [])
            if isinstance(dlink_list, list):
                for item in dlink_list:
                    fid = int(item.get("fs_id", 0))
                    dl = item.get("dlink", "")
                    if fid and dl:
                        dlink_map[fid] = dl

        print(f"[TB:handler] dlink_map has {len(dlink_map)} entries for {len(my_fs_ids)} files")

        # Build enriched file list: {name, size, dlink, kind, thumb_url, fs_id}
        enriched: List[Dict[str, Any]] = []
        for tf in all_files:
            fid = int(tf["fs_id"])
            dlink = dlink_map.get(fid, "")
            # Extract best thumbnail URL from TeraBox api/list thumbs
            thumbs = tf.get("thumbs", {})
            thumb_url = (
                thumbs.get("url3", "")
                or thumbs.get("url2", "")
                or thumbs.get("url1", "")
                or thumbs.get("icon", "")
            ) if isinstance(thumbs, dict) else ""
            enriched.append({
                "name": tf.get("server_filename", "file"),
                "size": int(tf.get("size", 0)),
                "dlink": dlink,
                "kind": _classify(tf.get("server_filename", "file")),
                "thumb_url": thumb_url,
                "fs_id": fid,
            })

        if skip_non_videos:
            enriched = [e for e in enriched if e["kind"] == "video"]
            print(f"[TB:handler] /skip filtered {total} -> {len(enriched)} video(s)")

        if not enriched:
            msg = "❌ Tiada video dijumpai untuk dimuat naik." if skip_non_videos else "❌ Tiada fail untuk dimuat naik."
            await safe_edit(status_msg, msg)
            return

        # Helper: fetch a fresh dlink for a single fs_id
        async def _refresh_dlink(fs_id: int) -> str:
            """Re-fetch a single dlink (handles expiry)."""
            try:
                r = await tb.download([fs_id])
                if r and r.get("errno", -1) == 0:
                    items = r.get("dlink", []) or r.get("info", [])
                    if items and isinstance(items, list):
                        return items[0].get("dlink", "")
            except Exception as e:
                print(f"[TeraBox] _refresh_dlink error for fs_id={fs_id}: {e}")
            return ""

        # 10. Stage files via UploadMedia (photos concurrent, others sequential)
        uploaded: List[StagedMedia] = []
        total_up = len(enriched)
        MAX_RETRIES = 5

        _photo_entries = [e for e in enriched if e["kind"] == "photo"]
        _non_photo_entries = [e for e in enriched if e["kind"] != "photo"]

        # --- Phase A: Upload photos concurrently (small files, fast) ---
        if _photo_entries:
            _PHOTO_WORKERS = 3
            _photo_sem = asyncio.Semaphore(_PHOTO_WORKERS)
            _photo_total_size = sum(e["size"] for e in _photo_entries)
            _photo_state = {
                "done": 0, "total": len(_photo_entries),
                "downloaded": 0, "uploaded": 0,
                "_dl_samples": [], "_ul_samples": [],
            }
            _photo_lock = asyncio.Lock()
            _photo_stopped = {"v": False}
            import time as _time
            _photo_start = _time.monotonic()

            def _photo_add_dl(n: int):
                now = _time.monotonic()
                _photo_state["downloaded"] += n
                _photo_state["_dl_samples"].append((now, _photo_state["downloaded"]))
                if len(_photo_state["_dl_samples"]) > 60:
                    _photo_state["_dl_samples"] = _photo_state["_dl_samples"][-60:]

            def _photo_add_ul(n: int):
                now = _time.monotonic()
                _photo_state["uploaded"] += n
                _photo_state["_ul_samples"].append((now, _photo_state["uploaded"]))
                if len(_photo_state["_ul_samples"]) > 60:
                    _photo_state["_ul_samples"] = _photo_state["_ul_samples"][-60:]

            def _rolling_speed(samples, window=8.0):
                if len(samples) < 2:
                    return 0.0
                now = samples[-1][0]
                cutoff = now - window
                for i, (t, _) in enumerate(samples):
                    if t >= cutoff:
                        t0, b0 = samples[i]
                        t1, b1 = samples[-1]
                        dt = t1 - t0
                        return (b1 - b0) / dt if dt > 0 else 0.0
                return 0.0

            from app.terabox.progress import _human_bytes, _human_speed, _bar, _eta

            async def _photo_updater_loop():
                while not _photo_stopped["v"]:
                    await asyncio.sleep(2.5)
                    if _photo_stopped["v"]:
                        break
                    try:
                        dl_frac = _photo_state["downloaded"] / _photo_total_size if _photo_total_size else 0
                        ul_frac = _photo_state["uploaded"] / _photo_total_size if _photo_total_size else 0
                        dl_speed = _rolling_speed(_photo_state["_dl_samples"])
                        ul_speed = _rolling_speed(_photo_state["_ul_samples"])
                        dl_rem = max(0, _photo_total_size - _photo_state["downloaded"])
                        ul_rem = max(0, _photo_total_size - _photo_state["uploaded"])
                        elapsed = _time.monotonic() - _photo_start
                        mins, secs = divmod(int(elapsed), 60)
                        text = (
                            f"\U0001f5bc\ufe0f **Foto {_photo_state['done']}/{_photo_state['total']}** "
                            f"(\U0001f4ca {total_up} jumlah fail)\n"
                            f"\U0001f4e6 {_human_bytes(_photo_total_size)}\n\n"
                            f"\u2b07\ufe0f Muat Turun  {_bar(dl_frac)}  {dl_frac*100:.0f}%\n"
                            f"    {_human_bytes(_photo_state['downloaded'])} \u2022 {_human_speed(dl_speed)} \u2022 ETA {_eta(dl_rem, dl_speed)}\n\n"
                            f"\u2b06\ufe0f Muat Naik   {_bar(ul_frac)}  {ul_frac*100:.0f}%\n"
                            f"    {_human_bytes(_photo_state['uploaded'])} \u2022 {_human_speed(ul_speed)} \u2022 ETA {_eta(ul_rem, ul_speed)}\n\n"
                            f"\u23f1 Masa: {mins}m {secs}s"
                        )
                        await safe_edit(status_msg, text)
                    except Exception:
                        pass

            _photo_updater_task = asyncio.create_task(_photo_updater_loop())

            async def _upload_one_photo(_pe):
                async with _photo_sem:
                    if is_cancelled(user_id):
                        return None
                    _staged = None
                    _dlink = _pe["dlink"]
                    for _att in range(1, MAX_RETRIES + 1):
                        if not _dlink:
                            print(f"[TeraBox] No dlink for {_pe['name']}, fetching fresh (attempt {_att})")
                            _dlink = await _refresh_dlink(_pe["fs_id"])
                            if not _dlink:
                                print(f"[TeraBox] Still no dlink for {_pe['name']}")
                                break
                        _staged = await _upload_terabox_file(
                            bot, tb, user_id,
                            _dlink, _pe["size"], _pe["name"],
                            thumb_url=_pe.get("thumb_url", ""),
                            tracker=type("_Proxy", (), {
                                "add_downloaded": staticmethod(_photo_add_dl),
                                "add_uploaded": staticmethod(_photo_add_ul),
                            })(),
                        )
                        if _staged:
                            break
                        print(f"[TeraBox] Photo upload failed for {_pe['name']} (attempt {_att}/{MAX_RETRIES}), refreshing dlink")
                        _dlink = await _refresh_dlink(_pe["fs_id"])
                    _photo_state["done"] += 1
                    await asyncio.sleep(0.3)
                    return _staged

            _photo_results = await asyncio.gather(
                *[_upload_one_photo(pe) for pe in _photo_entries],
                return_exceptions=True,
            )

            _photo_stopped["v"] = True
            _photo_updater_task.cancel()
            try:
                await _photo_updater_task
            except (asyncio.CancelledError, Exception):
                pass

            for _pr in _photo_results:
                if isinstance(_pr, Exception):
                    print(f"[TeraBox] Photo upload exception: {_pr}")
                    import traceback; traceback.print_exc()
                    continue
                if _pr:
                    uploaded.append(_pr)

        # --- Phase B: Upload non-photos sequentially with full progress ---
        for _seq_idx, entry in enumerate(_non_photo_entries, 1):
            if is_cancelled(user_id):
                await safe_edit(status_msg, "\U0001f6ab **Proses dibatalkan!**\n\n\U0001f4be Folder sementara sedang dibersihkan...")
                return

            tracker = ProgressTracker(
                status_msg=status_msg,
                file_name=entry["name"],
                file_size=entry["size"],
                file_index=len(_photo_entries) + _seq_idx,
                file_total=total_up,
                reply_markup=process_cancel_keyboard(slot.sid),
            )
            tracker.start()

            staged_item = None
            dlink = entry["dlink"]

            for attempt in range(1, MAX_RETRIES + 1):
                if not dlink:
                    print(f"[TeraBox] No dlink for {entry['name']}, fetching fresh one (attempt {attempt})")
                    dlink = await _refresh_dlink(entry["fs_id"])
                    if not dlink:
                        print(f"[TeraBox] Still no dlink for {entry['name']}")
                        break

                staged_item = await _upload_terabox_file(
                    bot, tb, user_id,
                    dlink, entry["size"], entry["name"],
                    thumb_url=entry.get("thumb_url", ""),
                    tracker=tracker,
                )
                if staged_item:
                    break

                print(f"[TeraBox] Upload failed for {entry['name']} (attempt {attempt}/{MAX_RETRIES}), refreshing dlink")
                dlink = await _refresh_dlink(entry["fs_id"])
                tracker.downloaded = 0
                tracker.uploaded = 0
                tracker._dl_samples.clear()
                tracker._ul_samples.clear()

            await tracker.stop()
            await asyncio.sleep(1.5)

            if staged_item:
                uploaded.append(staged_item)
            else:
                print(f"[TeraBox] Skipping {entry['name']} \u2014 upload failed.")

        if not uploaded:
            await safe_edit(status_msg, "❌ Semua fail gagal dimuat naik.")
            return

        await safe_edit(status_msg, "⬆️ Menghantar ke anda…")

        delivered_ids: set = set()

        async def _send_single(item: StagedMedia) -> bool:
            r = await send_media_direct(bot, user_id, item.raw_media, log_prefix="[TeraBox]")
            if r:
                delivered_ids.add(item.item_id)
                return True
            return False

        async def _send_album_to_user(items: List[StagedMedia]) -> None:
            if not items:
                return
            CHUNK = 8
            for i in range(0, len(items), CHUNK):
                chunk = items[i : i + CHUNK]
                if len(chunk) == 1:
                    await _send_single(chunk[0])
                else:
                    actual = await send_staged_album(bot, user_id, chunk, log_prefix="[TeraBox]")
                    if actual > 0:
                        if actual >= len(chunk):
                            delivered_ids.update(it.item_id for it in chunk)
                        else:
                            print(f"[TeraBox] Album partial: sent {actual}/{len(chunk)}")
                            for it in chunk[:actual]:
                                delivered_ids.add(it.item_id)
                    else:
                        print("[TeraBox] Album send failed, falling back to individual sends")
                        for it in chunk:
                            await _send_single(it)
                            await asyncio.sleep(0.5)
                await asyncio.sleep(1.5)

        # 11. Separate by type for album grouping
        photos = [it for it in uploaded if it.kind == "photo"]
        videos = [it for it in uploaded if it.kind == "video"]
        audios = [it for it in uploaded if it.kind == "audio"]
        others = [it for it in uploaded if it.kind not in ("photo", "video", "audio")]

        await _send_album_to_user(photos)
        await _send_album_to_user(videos)

        for item in audios:
            await _send_single(item)
            await asyncio.sleep(0.5)

        for item in others:
            await _send_single(item)
            await asyncio.sleep(0.5)

        # ---------- SAFETY NET: resend any files not confirmed delivered ------
        missing_items = [it for it in uploaded if it.item_id not in delivered_ids]
        if missing_items:
            print(f"[TeraBox] Safety net: {len(missing_items)} file(s) not confirmed delivered, resending individually")
            await asyncio.sleep(2)
            for item in missing_items:
                await _send_single(item)
                await asyncio.sleep(1)

        total_to_send = len(uploaded)
        sent_count = len(delivered_ids)

        # Summary
        if sent_count < total_to_send:
            try:
                await safe_edit(status_msg, 
                    f"⚠️ Selesai! {sent_count}/{total_to_send} fail berjaya dihantar."
                )
            except Exception:
                pass
        else:
            try:
                await status_msg.delete()
            except Exception:
                pass

    except asyncio.CancelledError:
        print(f"[TeraBox] Handler cancelled for user {user_id}")
    except Exception as e:
        print(f"[TeraBox] Handler error: {e}")
        import traceback; traceback.print_exc()
        try:
            await safe_edit(status_msg, f"❌ Ralat tidak dijangka: {e}")
        except Exception:
            pass

    finally:
        # Clean up temp folder from TeraBox
        if temp_folder:
            try:
                from app.terabox import get_terabox_client
                tb_cleanup = await get_terabox_client()
                del_result = await tb_cleanup.filemanager("delete", [temp_folder])
                del_errno = del_result.get("errno", "?") if del_result else "?"
                if del_result and del_result.get("errno", -1) == 0:
                    print(f"[TeraBox] Deleted temp folder: {temp_folder}")
                else:
                    print(f"[TeraBox] Failed to delete temp folder {temp_folder}: errno={del_errno} | {del_result}")
            except Exception as e:
                print(f"[TeraBox] Failed to delete temp folder {temp_folder}: {e}")

        # Release only this job's slot, then drop its 🚫 Batal button.
        release_process(slot)
        await clear_reply_markup(slot.status_msg)