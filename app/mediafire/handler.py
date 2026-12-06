"""
mediafire/handler.py — Telegram bot handler for MediaFire file links.

Flow
----
1. Detect a ``mediafire.com/file/…`` link in the user's message.
2. Resolve the direct-download URL (no auth needed).
3. If the file is an archive (.zip/.rar):
   a. Stream-download to a temp file.
   b. Extract only media files (photos + videos).
   c. Stream-upload each extracted media to the Telegram backup group.
4. If the file is a direct photo/video:
   a. Stream from MediaFire CDN → Telegram backup group.
5. Send albums to the user (photos first, then videos).
6. Clean up temp files.
"""
from __future__ import annotations

import asyncio
import gc
import os
import random
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional, Tuple

from pyrogram import Client
from pyrogram.errors import FloodWait

from app.utils.message import safe_edit, clear_reply_markup
from pyrogram.types import Message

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
from app.utils.media import (
    PHOTO_EXTS, VIDEO_EXTS, MAX_FILE_SIZE, MAX_FILE_SIZE_PREMIUM,
    ext as _ext, classify as _classify, mime as _mime,
    is_media, is_archive, SKIP_PATTERN,
)
from app.mediafire.client import MediaFireClient
from app.mediafire.streamer import MediaFireStreamer, FileStreamer
from app.mediafire.archive import extract_media_from_archive, iter_extract_media, count_media_in_archive
from app.terabox.progress import ProgressTracker
from app.warp import WarpProxyError

# ---------------------------------------------------------------------------
# Link pattern — single-file links only
# ---------------------------------------------------------------------------

MEDIAFIRE_LINK_PATTERN = re.compile(
    r"https?://(?:www\.)?mediafire\.com/file/([a-zA-Z0-9]+)(?:/[^\s]*)?"
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _format_size(b: int) -> str:
    """Human-readable byte size."""
    if b < 1024:
        return f"{b} B"
    elif b < 1024 ** 2:
        return f"{b / 1024:.2f} KB"
    elif b < 1024 ** 3:
        return f"{b / 1024 ** 2:.2f} MB"
    else:
        return f"{b / 1024 ** 3:.2f} GB"


# ---------------------------------------------------------------------------
# Video thumbnail & metadata helpers (ffmpeg / ffprobe)
# ---------------------------------------------------------------------------


async def _generate_video_thumb(video_path: str) -> Optional[bytes]:
    """
    Use ffmpeg to extract a JPEG thumbnail from the video at ~1 second.
    Returns raw JPEG bytes or None on failure.
    """
    try:
        thumb_path = video_path + ".thumb.jpg"
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y",
            "-ss", "1",          # seek to 1 second
            "-i", video_path,
            "-frames:v", "1",    # single frame
            "-q:v", "5",         # JPEG quality (lower = better, 2-31)
            "-vf", "scale='min(320,iw)':-2",  # max 320px wide, keep ratio
            thumb_path,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()

        if proc.returncode == 0 and os.path.exists(thumb_path):
            with open(thumb_path, "rb") as f:
                data = f.read()
            os.remove(thumb_path)
            if len(data) > 100:  # sanity check
                return data
        # Clean up on failure
        if os.path.exists(thumb_path):
            os.remove(thumb_path)
    except Exception as e:
        print(f"[MediaFire] _generate_video_thumb error: {e}")
    return None


async def _get_video_metadata(video_path: str) -> Dict[str, int]:
    """
    Use ffprobe to get duration, width, height of a video file.
    Returns {"duration": int, "width": int, "height": int}.
    """
    meta = {"duration": 0, "width": 0, "height": 0}
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe",
            "-v", "error",
            "-select_streams", "v:0",
            "-show_entries", "stream=width,height,duration",
            "-show_entries", "format=duration",
            "-of", "csv=p=0:s=,",
            video_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await proc.communicate()
        if proc.returncode == 0 and stdout:
            # Output lines: stream line (w,h,dur) then format line (dur)
            lines = stdout.decode().strip().splitlines()
            if lines:
                # Parse stream line: "1920,1080,123.456" or "1920,1080,N/A"
                parts = lines[0].split(",")
                if len(parts) >= 2:
                    try:
                        meta["width"] = int(parts[0])
                    except (ValueError, TypeError):
                        pass
                    try:
                        meta["height"] = int(parts[1])
                    except (ValueError, TypeError):
                        pass
                    # Duration from stream
                    if len(parts) >= 3:
                        try:
                            meta["duration"] = int(float(parts[2]))
                        except (ValueError, TypeError):
                            pass
                # If stream duration missing, try format duration (second line)
                if meta["duration"] == 0 and len(lines) > 1:
                    try:
                        meta["duration"] = int(float(lines[1].strip().rstrip(",")))
                    except (ValueError, TypeError):
                        pass
    except Exception as e:
        print(f"[MediaFire] _get_video_metadata error: {e}")
    return meta


# ---------------------------------------------------------------------------
# Upload a single file directly to the user or stage it for an album
# ---------------------------------------------------------------------------

async def _upload_file_to_user(
    bot: Client,
    user_id: int,
    streamer,
    file_name: str,
    file_size: int,
    *,
    stage_only: bool = False,
    tracker: Optional[ProgressTracker] = None,
    thumb_raw: Optional[bytes] = None,
    video_meta: Optional[Dict[str, int]] = None,
) -> Optional[StagedMedia]:
    """Upload *streamer* to Telegram using the bot session.

    When ``stage_only=True``, stages via ``messages.UploadMedia`` (no message sent yet)
    so files can be delivered as albums. Otherwise sends directly to *user_id*.
    """
    try:
        on_ul = tracker.add_uploaded if tracker else None
        input_file = await upload_stream(bot, streamer, file_name, on_upload_chunk=on_ul)

        kind = _classify(file_name)
        mime_type = _mime(file_name)

        thumb_input_file = None
        if kind == "video" and thumb_raw:
            thumb_input_file = await upload_thumb_bytes(bot, thumb_raw, log_prefix="[MediaFire]")
            if thumb_input_file:
                print(f"[MediaFire] Thumbnail uploaded for {file_name} ({len(thumb_raw)} bytes)")

        media = build_uploaded_media(
            input_file,
            file_name,
            kind,
            mime_type,
            thumb_input_file=thumb_input_file,
            video_meta=video_meta,
        )

        if stage_only:
            staged_raw = await stage_uploaded_media(bot, user_id, media, log_prefix="[MediaFire]")
            if staged_raw is None:
                return None
            return StagedMedia(raw_media=staged_raw, kind=kind, name=file_name, size=file_size)

        msg_id = await send_media_direct(bot, user_id, media, log_prefix="[MediaFire]")
        if not msg_id:
            return None
        return StagedMedia(raw_media=None, kind=kind, name=file_name, size=file_size, item_id=msg_id)
    except WarpProxyError:
        raise
    except Exception as e:
        print(f"[MediaFire] _upload_file_to_user error ({file_name}): {e}")
        import traceback
        traceback.print_exc()
        return None


# ---------------------------------------------------------------------------
# Album sending (photos first, then videos)
# ---------------------------------------------------------------------------


async def _send_album_to_user(
    bot: Client,
    user_id: int,
    items: List[StagedMedia],
    delivered_ids: set,
) -> None:
    """Send staged *items* to the user as media-group albums (max 8 per album)."""
    if not items:
        return

    CHUNK = 8

    async def _send_single(item: StagedMedia) -> bool:
        r = await send_media_direct(bot, user_id, item.raw_media, log_prefix="[MediaFire]")
        if r:
            delivered_ids.add(item.item_id)
            return True
        return False

    for i in range(0, len(items), CHUNK):
        chunk = items[i : i + CHUNK]
        if len(chunk) == 1:
            await _send_single(chunk[0])
        else:
            actual = await send_staged_album(bot, user_id, chunk, log_prefix="[MediaFire]")
            if actual > 0:
                if actual >= len(chunk):
                    delivered_ids.update(it.item_id for it in chunk)
                else:
                    print(f"[MediaFire] Album partial: sent {actual}/{len(chunk)}")
                    for it in chunk[:actual]:
                        delivered_ids.add(it.item_id)
            else:
                print("[MediaFire] Album send failed, falling back to individual sends")
                for it in chunk:
                    await _send_single(it)
                    await asyncio.sleep(0.5)

        await asyncio.sleep(1.5)


# ---------------------------------------------------------------------------
# Send staged files to user grouped by type
# ---------------------------------------------------------------------------


async def _deliver_to_user(
    bot: Client,
    user_id: int,
    uploaded: List[StagedMedia],
    status_msg: Message,
) -> None:
    """Deliver all staged files to the user (photos album, then videos album, then others)."""
    await safe_edit(status_msg, "⬆️ Menghantar ke anda…")

    delivered_ids: set = set()

    async def _send_single(item: StagedMedia) -> bool:
        r = await send_media_direct(bot, user_id, item.raw_media, log_prefix="[MediaFire]")
        if r:
            delivered_ids.add(item.item_id)
            return True
        return False

    photos = [it for it in uploaded if it.kind == "photo"]
    videos = [it for it in uploaded if it.kind == "video"]
    others = [it for it in uploaded if it.kind not in ("photo", "video")]

    await _send_album_to_user(bot, user_id, photos, delivered_ids)
    await _send_album_to_user(bot, user_id, videos, delivered_ids)

    for item in others:
        await _send_single(item)
        await asyncio.sleep(0.5)

    missing_items = [it for it in uploaded if it.item_id not in delivered_ids]
    if missing_items:
        print(
            f"[MediaFire] Safety net: {len(missing_items)} file(s) not "
            "confirmed delivered, resending individually"
        )
        await asyncio.sleep(2)
        for item in missing_items:
            await _send_single(item)
            await asyncio.sleep(1)

    total_to_send = len(uploaded)
    sent_count = len(delivered_ids)

    if sent_count < total_to_send:
        try:
            await safe_edit(
                status_msg,
                f"⚠️ Selesai! {sent_count}/{total_to_send} fail berjaya dihantar."
            )
        except Exception:
            pass
    else:
        try:
            await status_msg.delete()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Stream-download an archive to a temp file
# ---------------------------------------------------------------------------


async def _download_archive_to_temp(
    mf_client: MediaFireClient,
    direct_url: str,
    filename: str,
    file_size: int,
    dest_dir: str,
    tracker: Optional[ProgressTracker] = None,
) -> str:
    """
    Stream-download the archive from MediaFire into *dest_dir*.
    Returns the path to the downloaded archive file.
    """
    archive_path = os.path.join(dest_dir, filename)
    downloaded = 0

    async for chunk in mf_client.download_stream(direct_url):
        # Write chunk to file (run in executor to avoid blocking)
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(
            None, _append_bytes, archive_path, chunk
        )
        downloaded += len(chunk)
        if tracker:
            tracker.add_downloaded(len(chunk))

    return archive_path


def _append_bytes(path: str, data: bytes) -> None:
    """Append *data* to *path* (blocking — call via executor)."""
    with open(path, "ab") as f:
        f.write(data)


# ---------------------------------------------------------------------------
# Main handler
# ---------------------------------------------------------------------------


async def mediafire_link_handler(bot: Client, message: Message) -> None:
    """Handler called when a user sends a MediaFire file link."""
    from app.bot.main import (
        begin_process, has_free_slot, is_cancelled,
        process_cancel_keyboard, process_limit_message, release_process,
    )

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
    match = MEDIAFIRE_LINK_PATTERN.search(message.text)
    if not match:
        return

    url = match.group(0)  # full URL
    print(f"[MediaFire] user={user_id} url={url!r} skip={skip_non_videos}")

    # ---------------------------------------------------------------- Start
    # This handler task *is* the job: reserve a slot and bind it to this task.
    slot = begin_process(user_id, None, "mediafire")
    if slot is None:
        await message.reply_text(process_limit_message())
        return

    status_msg = await message.reply_text(
        "🔍 Menyelesaikan link MediaFire…",
        reply_markup=process_cancel_keyboard(slot.sid),
    )
    slot.status_msg = status_msg

    temp_dir: Optional[str] = None
    mf_client = MediaFireClient()

    try:
        # 1. Resolve the direct download URL
        try:
            info = await mf_client.resolve(url)
        except WarpProxyError as e:
            await safe_edit(status_msg, f"❌ {e}")
            return
        except ValueError as e:
            await safe_edit(status_msg, f"❌ {e}")
            return

        direct_url = info["direct_url"]
        filename = info["filename"]
        file_size = info["size"]

        if skip_non_videos and not is_archive(filename) and _classify(filename) != "video":
            await safe_edit(status_msg, "❌ Fail ini bukannya video. Melangkau (skip).")
            return

        print(
            f"[MediaFire] Resolved: filename={filename!r} "
            f"size={file_size} direct_url={direct_url[:80]}…"
        )

        # 2. Validate size
        is_premium = getattr(message.from_user, "is_premium", False) or False
        size_limit = MAX_FILE_SIZE_PREMIUM if is_premium else MAX_FILE_SIZE
        
        # [MODIFIED] Move size limit check for archives to extraction phase
        # Allow archives up to 10 GB during initial download
        is_arch = is_archive(filename)
        hard_limit = 10 * 1024 * 1024 * 1024  # 10 GB
        
        effective_limit = hard_limit if is_arch else size_limit

        if file_size > effective_limit:
            limit_gb = effective_limit / (1024 * 1024 * 1024)
            actual_gb = file_size / (1024 * 1024 * 1024)
            msg = (
                f"❌ **Fail terlalu besar!**\n\n"
                f"Had Maksimum: {limit_gb:.1f} GB\n"
                f"Fail ini: {actual_gb:.2f} GB"
            )
            if is_arch:
                msg += "\n(Saiz arkib melebihi had sistem 10GB)"
            else:
                user_type = "Premium" if is_premium else "Biasa"
                msg += f"\n(User {user_type})"
                
            await safe_edit(status_msg, msg)
            return

        # 3. Check for cancellation after resolve
        if is_cancelled(user_id):
            await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
            return

        # 4. Branch based on file type
        if is_archive(filename):
            await _handle_archive(
                bot, mf_client,
                message, status_msg, user_id,
                direct_url, filename, file_size,
                skip_non_videos=skip_non_videos,
                is_premium=is_premium,
            )
        elif is_media(filename):
            await _handle_direct_media(
                bot, mf_client,
                message, status_msg, user_id,
                direct_url, filename, file_size,
            )
        else:
            await safe_edit(status_msg, 
                "❌ **Fail ini bukan media yang disokong.**\n\n"
                "Bot hanya menyokong fail foto, video, atau arkib (ZIP/RAR) "
                "yang mengandungi foto/video."
            )

    except asyncio.CancelledError:
        print(f"[MediaFire] Handler cancelled for user {user_id}")
    except WarpProxyError as e:
        print(f"[MediaFire] WARP proxy error for user {user_id}: {e}")
        try:
            await safe_edit(status_msg, f"❌ {e}")
        except Exception:
            pass
    except Exception as e:
        print(f"[MediaFire] Handler error: {e}")
        import traceback
        traceback.print_exc()
        try:
            await safe_edit(status_msg, f"❌ Ralat tidak dijangka: {e}")
        except Exception:
            pass

    finally:
        await mf_client.close()
        # Release only this job's slot, then drop its 🚫 Batal button.
        release_process(slot)
        await clear_reply_markup(status_msg)


# ---------------------------------------------------------------------------
# Handle direct media (single photo/video)
# ---------------------------------------------------------------------------


async def _handle_direct_media(
    bot: Client,
    mf_client: MediaFireClient,
    message: Message,
    status_msg: Message,
    user_id: int,
    direct_url: str,
    filename: str,
    file_size: int,
) -> None:
    """Stream a single media file from MediaFire directly to the user."""
    from app.bot.main import is_cancelled

    # Check for cancellation before starting upload
    if is_cancelled(user_id):
        await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
        return

    await safe_edit(status_msg, 
        f"📥 Memuat turun & memuat naik: `{filename}`\n"
        f"📦 Saiz: {_format_size(file_size)}"
    )

    tracker = ProgressTracker(
        status_msg=status_msg,
        file_name=filename,
        file_size=file_size,
        file_index=1,
        file_total=1,
    )
    tracker.start()

    try:
        streamer = MediaFireStreamer(
            mf_client, direct_url, file_size, filename,
            on_download_chunk=tracker.add_downloaded,
        )

        try:
            staged = await _upload_file_to_user(
                bot, user_id, streamer, filename, file_size,
                stage_only=False, tracker=tracker,
            )
        finally:
            await streamer.close()

        await tracker.stop()

        if not staged:
            await safe_edit(status_msg, "❌ Gagal memuat naik fail ke Telegram.")
            return

        try:
            await status_msg.delete()
        except Exception:
            pass

    except Exception:
        await tracker.stop()
        raise


# ---------------------------------------------------------------------------
# Handle archive (ZIP/RAR → extract media → upload each)
# ---------------------------------------------------------------------------


async def _handle_archive(
    bot: Client,
    mf_client: MediaFireClient,
    message: Message,
    status_msg: Message,
    user_id: int,
    direct_url: str,
    filename: str,
    file_size: int,
    skip_non_videos: bool = False,
    is_premium: bool = False,
) -> None:
    """Download archive, extract media ONE AT A TIME, upload each, send albums to user.

    Memory-efficient approach for low-RAM VPS:
    1. Stream-download the archive to disk.
    2. Count media files inside (metadata scan, no extraction).
    3. Extract one file → upload it → delete it → next file.
    4. Delete the archive after all files are processed.
    5. Send albums to user.
    """
    import gc

    temp_dir = tempfile.mkdtemp(prefix="mf_archive_")
    size_limit = MAX_FILE_SIZE_PREMIUM if is_premium else MAX_FILE_SIZE

    try:
        # ----- Phase 1: Download the archive -----
        await safe_edit(status_msg, 
            f"📥 Memuat turun arkib: `{filename}`\n"
            f"📦 Saiz: {_format_size(file_size)}"
        )

        dl_tracker = ProgressTracker(
            status_msg=status_msg,
            file_name=filename,
            file_size=file_size,
            file_index=1,
            file_total=1,
        )
        dl_tracker.start()

        try:
            archive_path = await _download_archive_to_temp(
                mf_client, direct_url, filename, file_size, temp_dir,
                tracker=dl_tracker,
            )
        finally:
            await dl_tracker.stop()

        # Check for cancellation after download
        from app.bot.main import is_cancelled
        if is_cancelled(user_id):
            await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
            return

        # Close the MediaFire HTTP session early to free resources
        await mf_client.close()

        # ----- Phase 2: Count media files (metadata only, no extraction) -----
        await safe_edit(status_msg, "📂 Mengimbas fail media dalam arkib…")

        loop = asyncio.get_running_loop()
        total_files = await loop.run_in_executor(
            None, count_media_in_archive, archive_path, skip_non_videos
        )

        if total_files == 0:
            msg = "❌ Tiada fail video dijumpai dalam arkib." if skip_non_videos else "❌ Tiada fail media (foto/video) dijumpai dalam arkib."
            await safe_edit(status_msg, msg)
            return

        extract_dir = os.path.join(temp_dir, "extracted")
        os.makedirs(extract_dir, exist_ok=True)

        media_label = "video" if skip_non_videos else "media"
        await safe_edit(status_msg, 
            f"📤 Memuat naik {total_files} fail {media_label} ke Telegram…"
        )

        # ----- Phase 3: Extract & stage (photos parallel, videos sequential) -----
        uploaded: List[StagedMedia] = []
        MAX_RETRIES = 3
        idx = 0

        # Batch settings for concurrent photo uploads
        _PHOTO_BATCH = 5
        _PHOTO_WORKERS = 3
        _photo_batch: List[Dict[str, Any]] = []

        import time as _time
        from app.terabox.progress import _human_bytes, _human_speed, _bar, _eta
        _batch_state = {
            "done": 0, "downloaded": 0, "uploaded": 0,
            "_dl_samples": [], "_ul_samples": [],
            "batch_total_size": 0, "batch_count": 0,
        }
        _batch_stopped = {"v": False}
        _batch_start = _time.monotonic()

        def _batch_add_dl(n: int):
            now = _time.monotonic()
            _batch_state["downloaded"] += n
            _batch_state["_dl_samples"].append((now, _batch_state["downloaded"]))
            if len(_batch_state["_dl_samples"]) > 60:
                _batch_state["_dl_samples"] = _batch_state["_dl_samples"][-60:]

        def _batch_add_ul(n: int):
            now = _time.monotonic()
            _batch_state["uploaded"] += n
            _batch_state["_ul_samples"].append((now, _batch_state["uploaded"]))
            if len(_batch_state["_ul_samples"]) > 60:
                _batch_state["_ul_samples"] = _batch_state["_ul_samples"][-60:]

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

        async def _batch_updater_loop():
            while not _batch_stopped["v"]:
                await asyncio.sleep(2.5)
                if _batch_stopped["v"]:
                    break
                try:
                    ts = _batch_state["batch_total_size"]
                    if ts <= 0:
                        continue
                    dl_frac = _batch_state["downloaded"] / ts
                    ul_frac = _batch_state["uploaded"] / ts
                    dl_speed = _rolling_speed(_batch_state["_dl_samples"])
                    ul_speed = _rolling_speed(_batch_state["_ul_samples"])
                    dl_rem = max(0, ts - _batch_state["downloaded"])
                    ul_rem = max(0, ts - _batch_state["uploaded"])
                    elapsed = _time.monotonic() - _batch_start
                    mins, secs = divmod(int(elapsed), 60)
                    text = (
                        f"\U0001f5bc\ufe0f **Foto {_batch_state['done']}/{_batch_state['batch_count']}** "
                        f"(\U0001f4ca {total_files} jumlah fail)\n"
                        f"\U0001f4e6 {_human_bytes(ts)}\n\n"
                        f"\u2b07\ufe0f Muat Turun  {_bar(dl_frac)}  {dl_frac*100:.0f}%\n"
                        f"    {_human_bytes(_batch_state['downloaded'])} \u2022 {_human_speed(dl_speed)} \u2022 ETA {_eta(dl_rem, dl_speed)}\n\n"
                        f"\u2b06\ufe0f Muat Naik   {_bar(ul_frac)}  {ul_frac*100:.0f}%\n"
                        f"    {_human_bytes(_batch_state['uploaded'])} \u2022 {_human_speed(ul_speed)} \u2022 ETA {_eta(ul_rem, ul_speed)}\n\n"
                        f"\u23f1 Masa: {mins}m {secs}s"
                    )
                    await safe_edit(status_msg, text)
                except Exception:
                    pass

        _batch_updater_task = asyncio.create_task(_batch_updater_loop())

        async def _flush_photo_batch():
            """Upload accumulated photos concurrently then clean up."""
            if not _photo_batch:
                return
            batch = list(_photo_batch)
            _photo_batch.clear()

            # Update batch state for progress tracking
            _batch_state["batch_total_size"] += sum(e["size"] for e in batch)
            _batch_state["batch_count"] += len(batch)

            _sem = asyncio.Semaphore(_PHOTO_WORKERS)

            # Proxy for upload tracking only (download tracked via FileStreamer callback)
            _ul_proxy = type("_Proxy", (), {
                "add_downloaded": staticmethod(lambda n: None),
                "add_uploaded": staticmethod(_batch_add_ul),
            })()

            async def _upload_one_photo(mf_entry):
                async with _sem:
                    if is_cancelled(user_id):
                        return None

                    if mf_entry["size"] > size_limit:
                        print(f"[MediaFire] Skipping oversized photo: {mf_entry['name']} ({_format_size(mf_entry['size'])})")
                        return None

                    _staged = None
                    for _att in range(1, MAX_RETRIES + 1):
                        streamer = FileStreamer(
                            mf_entry["path"], mf_entry["name"],
                            on_download_chunk=_batch_add_dl,
                        )
                        _staged = await _upload_file_to_user(
                            bot, user_id, streamer,
                            mf_entry["name"], mf_entry["size"],
                            stage_only=True,
                            tracker=_ul_proxy,
                        )
                        if _staged:
                            break
                        print(f"[MediaFire] Photo upload failed for {mf_entry['name']} (attempt {_att}/{MAX_RETRIES})")
                        if _att < MAX_RETRIES:
                            await asyncio.sleep(1)

                    # Delete extracted file immediately
                    try:
                        os.remove(mf_entry["path"])
                    except OSError:
                        pass

                    _batch_state["done"] += 1
                    await asyncio.sleep(0.3)
                    return _staged

            results = await asyncio.gather(
                *[_upload_one_photo(mf_e) for mf_e in batch],
                return_exceptions=True,
            )
            for r in results:
                if isinstance(r, Exception):
                    print(f"[MediaFire] Photo batch exception: {r}")
                    import traceback; traceback.print_exc()
                    continue
                if r:
                    uploaded.append(r)
            gc.collect()

        async for mf in iter_extract_media(archive_path, extract_dir, skip_non_videos):
            idx += 1

            if is_cancelled(user_id):
                await safe_edit(status_msg, "\U0001f6ab **Proses dibatalkan!**\n\n\U0001f4be Folder sementara sedang dibersihkan...")
                return

            if mf["kind"] == "photo":
                # Collect photos for batch concurrent upload
                _photo_batch.append(mf)
                if len(_photo_batch) >= _PHOTO_BATCH:
                    await _flush_photo_batch()
            else:
                # Flush pending photos before processing a non-photo file
                await _flush_photo_batch()

                # --- Process video/document sequentially with full progress ---
                if mf["size"] > size_limit:
                    print(f"[MediaFire] Skipping oversized file: {mf['name']} ({_format_size(mf['size'])})")
                    try:
                        os.remove(mf["path"])
                    except OSError:
                        pass
                    continue

                thumb_raw = None
                video_meta = None
                if mf["kind"] == "video":
                    thumb_raw = await _generate_video_thumb(mf["path"])
                    video_meta = await _get_video_metadata(mf["path"])

                tracker = ProgressTracker(
                    status_msg=status_msg,
                    file_name=mf["name"],
                    file_size=mf["size"],
                    file_index=idx,
                    file_total=total_files,
                )
                tracker.start()

                staged = None
                for attempt in range(1, MAX_RETRIES + 1):
                    streamer = FileStreamer(
                        mf["path"], mf["name"],
                        on_download_chunk=tracker.add_downloaded,
                    )
                    staged = await _upload_file_to_user(
                        bot, user_id, streamer,
                        mf["name"], mf["size"],
                        stage_only=True,
                        tracker=tracker,
                        thumb_raw=thumb_raw,
                        video_meta=video_meta,
                    )
                    if staged:
                        break
                    print(f"[MediaFire] Upload failed for {mf['name']} (attempt {attempt}/{MAX_RETRIES})")
                    if attempt < MAX_RETRIES:
                        tracker.downloaded = 0
                        tracker.uploaded = 0
                        tracker._dl_samples.clear()
                        tracker._ul_samples.clear()
                        await asyncio.sleep(3)

                await tracker.stop()

                if staged:
                    uploaded.append(staged)
                else:
                    print(f"[MediaFire] Skipping {mf['name']} \u2014 upload failed after {MAX_RETRIES} attempts.")

                try:
                    os.remove(mf["path"])
                except OSError:
                    pass
                thumb_raw = None
                video_meta = None
                gc.collect()

                if idx < total_files:
                    await asyncio.sleep(2)

        # Flush any remaining photos in the last batch
        await _flush_photo_batch()

        # Stop the batch progress updater
        _batch_stopped["v"] = True
        _batch_updater_task.cancel()
        try:
            await _batch_updater_task
        except (asyncio.CancelledError, Exception):
            pass

        # Delete the archive now that all files are processed
        try:
            os.remove(archive_path)
        except OSError:
            pass

        if not uploaded:
            await safe_edit(status_msg, "❌ Semua fail gagal dimuat naik.")
            return

        # ----- Phase 4: Send to user -----
        await _deliver_to_user(bot, user_id, uploaded, status_msg)

    finally:
        # Always clean up temp directory
        try:
            shutil.rmtree(temp_dir, ignore_errors=True)
        except Exception as e:
            print(f"[MediaFire] Failed to clean temp dir {temp_dir}: {e}")
        gc.collect()
