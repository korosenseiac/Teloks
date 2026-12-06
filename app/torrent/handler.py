"""
torrent/handler.py — Telegram bot handler for magnet links, .torrent files,
and HTTP URLs pointing to .torrent files.

Flow
----
1. User sends a magnet URI, a .torrent file, or an HTTP link to a .torrent.
2. aria2c downloads the torrent to a temp directory.
3. Each supported media file is stream-uploaded directly to the user.
4. Temp directory is cleaned up.

Memory-safe:
  - aria2c runs as a separate process (isolated memory).
  - Upload reads from disk in bounded-queue 1 MB chunks (4 MB max buffered).
  - Files are deleted from disk immediately after upload.
  - gc.collect() after each file.
"""
from __future__ import annotations

import asyncio
import gc
import math
import os
import random
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional, Tuple

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.raw.functions.messages import SendMedia
from pyrogram.types import Message

from app.config import (
    TORRENT_MAX_SIZE,
    TORRENT_STALL_TIMEOUT,
    TORRENT_TOTAL_TIMEOUT,
)
from app.bot.session_store import get_user_session
from app.utils.streamer import upload_stream, SessionInvalidError
from app.utils.telegram_media import (
    build_uploaded_media,
    extract_msg_id as _extract_msg_id,
    upload_thumb_bytes,
)
from app.utils.media import (
    PHOTO_EXTS, VIDEO_EXTS, AUDIO_EXTS,
    MAX_FILE_SIZE, MAX_FILE_SIZE_PREMIUM,
    ext as _ext, classify as _classify, mime as _mime,
    SKIP_PATTERN,
)
from app.torrent.client import (
    Aria2Error,
    download_torrent_file_via_warp,
    extract_info_hash_from_magnet,
    is_aria2_proxy_error,
)
from app.torrent.streamer import TorrentFileStreamer
from app.warp import (
    WarpProxyError,
    check_proxy_reachable,
    ensure_proxy_ready,
    format_warp_proxy_error,
)
from app.terabox.progress import ProgressTracker
from app.bot.session_manager import manager
from app.utils.caption import (
    generate_video_caption,
    parse_caption,
    get_caption_choice_keyboard,
    set_caption_state,
)
from app.utils.message import safe_edit, clear_reply_markup
from app.utils.video_compressor import convert_mkv_to_mp4, is_convertible

# ---------------------------------------------------------------------------
# Link patterns
# ---------------------------------------------------------------------------

# Magnet URIs — e.g.  magnet:?xt=urn:btih:abc123…
MAGNET_LINK_PATTERN = re.compile(
    r"magnet:\?xt=urn:[a-z0-9]+:[a-zA-Z0-9]+",
    re.IGNORECASE,
)

# HTTP(S) URLs ending in .torrent (with optional query string)
TORRENT_URL_PATTERN = re.compile(
    r"https?://[^\s]+\.torrent(?:\?[^\s]*)?"
)

# File extensions we'll upload to Telegram from a torrent
_UPLOADABLE_EXTS = PHOTO_EXTS | VIDEO_EXTS | AUDIO_EXTS | {
    ".pdf", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".txt", ".srt", ".ass", ".sub", ".epub",
}

# Upload attempts per file before giving up
MAX_RETRIES = 3


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _format_size(b: int) -> str:
    if b < 1024:
        return f"{b} B"
    elif b < 1024 ** 2:
        return f"{b / 1024:.2f} KB"
    elif b < 1024 ** 3:
        return f"{b / 1024 ** 2:.2f} MB"
    else:
        return f"{b / 1024 ** 3:.2f} GB"


def _is_uploadable(name: str) -> bool:
    """Return True if the file extension is in the allowed upload set."""
    return _ext(name) in _UPLOADABLE_EXTS


# ---------------------------------------------------------------------------
# Video thumbnail & metadata helpers (ffmpeg / ffprobe)
# ---------------------------------------------------------------------------

async def _generate_video_thumb(video_path: str, duration_sec: int = 0) -> Optional[bytes]:
    """Use ffmpeg to extract a JPEG thumbnail.

    Seeks to a random position between 20% and 70% of video duration
    (or 1 second if duration is unknown).
    """
    thumb_path = video_path + ".thumb.jpg"
    try:
        # If duration is known, seek to a random point between 20% and 70%
        if duration_sec > 0:
            seek_time = max(1, random.uniform(duration_sec * 0.20, duration_sec * 0.70))
        else:
            seek_time = 1

        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y",
            "-ss", str(seek_time),
            "-i", video_path,
            "-frames:v", "1",
            "-q:v", "5",
            "-vf", "scale='min(320,iw)':-2",
            thumb_path,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()

        if proc.returncode == 0 and os.path.exists(thumb_path):
            with open(thumb_path, "rb") as f:
                data = f.read()
            os.remove(thumb_path)
            return data
    except Exception as e:
        print(f"[Torrent] _generate_video_thumb error: {e}")
    finally:
        if os.path.exists(thumb_path):
            try:
                os.remove(thumb_path)
            except Exception:
                pass
    return None


async def _get_video_metadata(video_path: str) -> Dict[str, int]:
    """Use ffprobe to get duration, width, height."""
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
            lines = stdout.decode().strip().splitlines()
            if lines:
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
                    if len(parts) >= 3:
                        try:
                            meta["duration"] = int(float(parts[2]))
                        except (ValueError, TypeError):
                            pass
                if meta["duration"] == 0 and len(lines) > 1:
                    try:
                        meta["duration"] = int(float(lines[1].strip().rstrip(",")))
                    except (ValueError, TypeError):
                        pass
    except Exception as e:
        print(f"[Torrent] _get_video_metadata error: {e}")
    return meta


async def _split_video_part(
    video_path: str,
    start_sec: float,
    duration_sec: float,
    out_path: str,
) -> bool:
    """Cut a segment of a video using ffmpeg.

    Tries fast stream copy (`-c copy`) first; if that fails or produces an
    empty output, falls back to a full re-encode. Mirrors the Direct Link
    feature's splitting behaviour.
    """
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y",
            "-ss", str(start_sec),
            "-i", video_path,
            "-t", str(duration_sec),
            "-c", "copy",
            "-map", "0",
            out_path,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()

        if proc.returncode == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
            return True

        # Fallback to re-encoding if copy failed
        if os.path.exists(out_path):
            try:
                os.remove(out_path)
            except Exception:
                pass

        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y",
            "-ss", str(start_sec),
            "-i", video_path,
            "-t", str(duration_sec),
            out_path,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.wait()

        return proc.returncode == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0
    except Exception as e:
        print(f"[Torrent] Video split error: {e}")
        return False


def _resize_thumb_high_quality(raw: bytes, max_side: int = 320) -> bytes:
    """Resize thumbnail to max_side px on longest side, using high JPEG quality."""
    from io import BytesIO
    try:
        from PIL import Image
        img = Image.open(BytesIO(raw))
        # Convert RGBA/palette to RGB for JPEG
        if img.mode in ("RGBA", "P"):
            img = img.convert("RGB")
        # Resize preserving aspect ratio
        img.thumbnail((max_side, max_side), Image.LANCZOS)
        buf = BytesIO()
        img.save(buf, format="JPEG", quality=90)
        return buf.getvalue()
    except ImportError:
        print("[Torrent] Pillow not installed, returning raw thumbnail")
        return raw
    except Exception as e:
        print(f"[Torrent] Thumbnail resize error: {e}")
        return raw


async def extract_user_thumbnail(bot: Client, message: Message) -> Optional[bytes]:
    """Download a user-supplied image and return a Telegram-ready thumbnail.

    A document image is preferred (full quality, Telegram does not compress it),
    otherwise the largest available photo size is used — same behaviour as the
    Direct Link feature. The raw bytes are resized to ≤320 px JPEG because
    Telegram only accepts small JPEG thumbnails.

    Returns None when the message carries no usable image.
    """
    thumb_source = None
    doc = message.document
    if doc and (doc.mime_type or "").lower().startswith("image/"):
        thumb_source = "document"
    elif message.photo:
        thumb_source = "photo"

    if not thumb_source:
        return None

    thumb_path = None
    try:
        if thumb_source == "document":
            thumb_path = await message.download()
        else:
            thumb_path = await bot.download_media(message.photo.file_id)

        if not thumb_path or not os.path.exists(thumb_path):
            return None

        with open(thumb_path, "rb") as f:
            raw = f.read()
        if not raw:
            return None

        thumb_raw = _resize_thumb_high_quality(raw)
        print(f"[Torrent] User thumbnail loaded ({thumb_source}): {len(thumb_raw)} bytes")
        return thumb_raw
    except Exception as e:
        print(f"[Torrent] Failed to load user thumbnail: {e}")
        return None
    finally:
        if thumb_path and os.path.exists(thumb_path):
            try:
                os.remove(thumb_path)
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Upload a single file directly to the user's chat with the bot (Option 2)
# ---------------------------------------------------------------------------

async def _upload_file_to_user(
    bot: Client,
    user_client: Client,
    user_id: int,
    streamer,
    file_name: str,
    file_size: int,
    tracker=None,
    thumb_raw: Optional[bytes] = None,
    video_meta: Optional[Dict[str, int]] = None,
    caption: Optional[str] = None,
) -> Optional[int]:
    """Upload *streamer* via user_client directly into the user's chat with the bot (Option 2).

    Returns the delivered message_id, or None on failure.
    """
    try:
        on_ul = tracker.add_uploaded if tracker else None
        upload_client = user_client

        input_file = await upload_stream(
            upload_client, streamer, file_name, on_upload_chunk=on_ul, is_premium=True
        )

        kind = _classify(file_name)
        mime_type = _mime(file_name)

        thumb_input_file = None
        if kind == "video" and thumb_raw:
            thumb_input_file = await upload_thumb_bytes(upload_client, thumb_raw, log_prefix="[Torrent]")

        media = build_uploaded_media(
            input_file,
            file_name,
            kind,
            mime_type,
            thumb_input_file=thumb_input_file,
            video_meta=video_meta,
        )

        # Register interceptor future so bot_media_interceptor absorbs the message cleanly
        from app.bot.main import pending_bot_uploads, current_process_slot
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        me = await user_client.get_me()
        uid = me.id
        _slot = current_process_slot()
        pending_bot_uploads.setdefault(uid, []).append(
            (file_name, fut, _slot.sid if _slot else None)
        )

        try:
            caption_text = ""
            caption_entities = None
            if caption:
                caption_text, caption_entities = await parse_caption(upload_client, caption)

            updates = None
            for _attempt in range(1, 4):
                try:
                    updates = await upload_client.invoke(
                        SendMedia(
                            peer=await upload_client.resolve_peer(bot.me.username),
                            media=media,
                            message=caption_text,
                            entities=caption_entities,
                            random_id=random.randint(0, 2 ** 63 - 1),
                        )
                    )
                    break
                except FloodWait as fw:
                    wait = fw.value if hasattr(fw, "value") else getattr(fw, "x", 10)
                    print(f"[Torrent] SendMedia FloodWait {wait}s (attempt {_attempt}/3)")
                    await asyncio.sleep(wait + 1)
            else:
                print(f"[Torrent] SendMedia failed after 3 FloodWait retries for {file_name}")
                return None

            sent_id = _extract_msg_id(updates)
            try:
                bot_msg = await asyncio.wait_for(fut, timeout=30)
                return getattr(bot_msg, "id", None) or sent_id or 1
            except asyncio.TimeoutError:
                return sent_id or 1
        finally:
            if uid in pending_bot_uploads:
                pending_bot_uploads[uid] = [
                    p for p in pending_bot_uploads[uid] if p[1] is not fut
                ]
                if not pending_bot_uploads[uid]:
                    pending_bot_uploads.pop(uid, None)
    except SessionInvalidError as e:
        print(f"[Torrent] Session invalid during upload ({file_name}): {e}")
        if user_client is not None:
            for uid, cached in manager.clients.items():
                if cached is user_client:
                    await manager.invalidate(uid)
                    break
        raise
    except Exception as e:
        print(f"[Torrent] _upload_file_to_user error ({file_name}): {e}")
        import traceback
        traceback.print_exc()
        return None


# ---------------------------------------------------------------------------
# Upload a local file (with retries), then delete it from disk
# ---------------------------------------------------------------------------

async def _upload_local_file(
    bot: Client,
    user_client: Client,
    message: Message,
    file_path: str,
    file_name: str,
    file_size: int,
    torrent_name: str,
    uploaded: List[Tuple[int, str, str, int]],
    status_msg: Message,
    file_index: int = 1,
    file_total: int = 1,
    thumb_raw: Optional[bytes] = None,
    video_meta: Optional[Dict[str, int]] = None,
    caption: Optional[str] = None,
) -> bool:
    """Upload one local file directly to the user with retries, then delete it from disk."""
    file_kind = _classify(file_name)
    user_id = message.from_user.id

    tracker = ProgressTracker(
        status_msg=status_msg,
        file_name=file_name,
        file_size=file_size,
        file_index=file_index,
        file_total=file_total,
    )
    tracker.start()

    sent_id = None
    streamer = None
    for attempt in range(1, MAX_RETRIES + 1):
        streamer = TorrentFileStreamer(
            file_path, file_name,
            on_read_chunk=tracker.add_downloaded,
        )
        sent_id = await _upload_file_to_user(
            bot, user_client, user_id, streamer,
            file_name, file_size,
            tracker=tracker,
            thumb_raw=thumb_raw,
            video_meta=video_meta,
            caption=caption,
        )

        if sent_id:
            break
        print(f"[Torrent] Upload failed for {file_name} (attempt {attempt}/{MAX_RETRIES})")
        if attempt < MAX_RETRIES:
            tracker.downloaded = 0
            tracker.uploaded = 0
            tracker._dl_samples.clear()
            tracker._ul_samples.clear()
            await asyncio.sleep(3)

    await tracker.stop()

    if sent_id:
        uploaded.append((sent_id, file_kind, file_name, file_size))
    else:
        print(f"[Torrent] Skipping {file_name} — upload failed after {MAX_RETRIES} attempts.")

    if hasattr(streamer, "close"):
        await streamer.close()

    # Delete the file from disk immediately after upload
    try:
        os.remove(file_path)
    except OSError:
        pass

    return bool(sent_id)


# ---------------------------------------------------------------------------
# Split an oversized video into parts and upload each part (Direct Link style)
# ---------------------------------------------------------------------------

async def _split_and_upload_video(
    bot: Client,
    user_client: Client,
    message: Message,
    video_path: str,
    file_name: str,
    file_size: int,
    torrent_name: str,
    uploaded: List[Tuple[int, str, str, int]],
    status_msg: Message,
    size_limit: int,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
    custom_thumb_raw: Optional[bytes] = None,
) -> None:
    """Split a video larger than *size_limit* and upload every part directly to the user."""
    from app.bot.main import is_cancelled

    user_id = message.from_user.id

    video_meta = await _get_video_metadata(video_path)
    total_duration = video_meta.get("duration", 0)
    base_thumb = custom_thumb_raw or await _generate_video_thumb(video_path, total_duration)

    target_part_size = int(size_limit * 0.95)
    num_parts = max(1, math.ceil(file_size / target_part_size))
    part_duration = total_duration / num_parts if total_duration > 0 else 3600

    split_dir = tempfile.mkdtemp(prefix="torrent_split_")
    base_name, ext_str = os.path.splitext(file_name)
    uploaded_count = 0

    try:
        for i in range(num_parts):
            if is_cancelled(user_id):
                raise asyncio.CancelledError()

            part_num = i + 1
            part_filename = f"{base_name} (Part {part_num}){ext_str}"
            part_path = os.path.join(split_dir, part_filename)

            start_sec = i * part_duration
            dur_sec = part_duration if part_num < num_parts else (total_duration - start_sec)
            if dur_sec <= 0:
                dur_sec = part_duration

            await safe_edit(
                status_msg,
                f"✂️ Memotong Bahagian {part_num}/{num_parts}: `{part_filename}`…"
            )

            ok = await _split_video_part(video_path, start_sec, dur_sec, part_path)
            if not ok:
                raise Exception(f"Gagal memotong bahagian {part_num}")

            part_size = os.path.getsize(part_path)

            if part_num == 1 and base_thumb:
                part_thumb = base_thumb
            else:
                part_thumb = await _generate_video_thumb(part_path, int(dur_sec))
            part_meta = await _get_video_metadata(part_path)

            part_caption = generate_video_caption(part_filename, exclude_words) if enable_caption else None

            ok_up = await _upload_local_file(
                bot, user_client, message,
                part_path, part_filename, part_size,
                torrent_name, uploaded, status_msg,
                file_index=part_num, file_total=num_parts,
                thumb_raw=part_thumb, video_meta=part_meta,
                caption=part_caption,
            )
            if ok_up:
                uploaded_count += 1

            await asyncio.sleep(1)

        if uploaded_count < num_parts:
            await safe_edit(
                status_msg,
                f"⚠️ Video `{file_name}`: {uploaded_count}/{num_parts} bahagian berjaya dimuat naik."
            )
    except asyncio.CancelledError:
        raise
    except Exception as e:
        print(f"[Torrent] Video split error for {file_name}: {e}")
        import traceback
        traceback.print_exc()
        await safe_edit(status_msg, f"❌ Ralat memotong video `{file_name}`: {e}")
    finally:
        try:
            shutil.rmtree(split_dir, ignore_errors=True)
        except Exception as e:
            print(f"[Torrent] Failed to clean split dir {split_dir}: {e}")
        try:
            os.remove(video_path)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Finalize delivery status (files are already delivered directly via Option 2)
# ---------------------------------------------------------------------------

async def _deliver_to_user(
    bot: Client,
    user_id: int,
    uploaded: List[Tuple[int, str, str, int]],
    status_msg: Message,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
) -> None:
    """Finalize status after Option 2 uploads (already visible in user's chat with the bot)."""
    if uploaded:
        try:
            await status_msg.delete()
        except Exception:
            pass
    else:
        await safe_edit(status_msg, "❌ Semua fail gagal dimuat naik.")


# ---------------------------------------------------------------------------
# Collect files from completed torrent download
# ---------------------------------------------------------------------------

def _collect_torrent_files(download_dir: str, skip_non_videos: bool = False) -> List[Dict[str, Any]]:
    """Walk the download directory and return uploadable files.

    Returns list of dicts: {"path": str, "name": str, "size": int, "kind": str}
    Sorted by: photos first, then videos, then others.
    """
    files: List[Dict[str, Any]] = []
    for root, _dirs, filenames in os.walk(download_dir):
        for fname in filenames:
            fpath = os.path.join(root, fname)
            if not os.path.isfile(fpath):
                continue
            fsize = os.path.getsize(fpath)
            if fsize == 0:
                continue
            if not _is_uploadable(fname):
                continue
            kind = _classify(fname)
            if skip_non_videos and kind != "video":
                continue
            files.append({
                "path": fpath,
                "name": fname,
                "size": fsize,
                "kind": kind,
            })

    # Sort: photos → videos → audio → documents
    order = {"photo": 0, "video": 1, "audio": 2, "document": 3}
    files.sort(key=lambda f: (order.get(f["kind"], 99), f["name"]))
    return files


# ---------------------------------------------------------------------------
# Get torrent name from aria2 status
# ---------------------------------------------------------------------------

def _get_torrent_name(status: Dict[str, Any]) -> str:
    """Extract a human-readable name from aria2 status."""
    bt = status.get("bittorrent", {})
    if bt:
        info = bt.get("info", {})
        name = info.get("name", "")
        if name:
            return name
    # Fallback: use first file name
    files = status.get("files", [])
    if files:
        path = files[0].get("path", "")
        if path:
            return os.path.basename(path)
    return "Unknown Torrent"


# ===========================================================================
# MAIN HANDLER — magnet links and .torrent URLs (text messages)
# ===========================================================================

async def torrent_link_handler(bot: Client, message: Message) -> None:
    """Handler for magnet: URIs and HTTP .torrent URLs sent as text."""
    from app.bot.main import (
        handled_torrent_messages, has_free_slot, process_limit_message,
        reserve_process,
    )

    user_id = message.from_user.id

    # Mark this message as routed to the torrent handler so fallback
    # handlers don't process the same message a second time.
    handled_torrent_messages.add((message.chat.id, message.id))

    print(f"[Torrent] Link handler invoked: user={user_id} "
          f"text={message.text[:120]!r}")

    # ---------------------------------------------------------------- Guards
    try:
        if not has_free_slot(user_id):
            await message.reply_text(process_limit_message())
            return

        user_session = await get_user_session(user_id)
        if not user_session:
            await message.reply_text("❌ Belum login. Sila /start untuk login.")
            return

        user_client = await manager.get_client(user_id)
        if not user_client:
            await message.reply_text("❌ Sesi tidak sah. Sila login semula.")
            return
    except Exception as e:
        print(f"[Torrent] Guard error for user {user_id}: {e}")
        import traceback
        traceback.print_exc()
        try:
            await message.reply_text(f"❌ Ralat memproses permintaan: {e}")
        except Exception:
            pass
        return

    # ---------------------------------------------------------------- Detect link type
    text = message.text or ""
    skip_non_videos = bool(SKIP_PATTERN.search(text))
    magnet_match = MAGNET_LINK_PATTERN.search(text)
    torrent_url_match = TORRENT_URL_PATTERN.search(text)

    if magnet_match:
        link = magnet_match.group(0)
        # Grab the full magnet URI (everything up to first whitespace)
        full_match = re.search(r"magnet:\?[^\s]+", text)
        if full_match:
            link = full_match.group(0)
        link_type = "magnet"
    elif torrent_url_match:
        link = torrent_url_match.group(0)
        link_type = "torrent_url"
    else:
        return

    print(f"[Torrent] user={user_id} type={link_type} link={link[:80]}… skip={skip_non_videos}")

    # ---------------------------------------------------------------- Start
    # Prompt the user for the caption choice first. Downloading only begins
    # after the caption flow completes (see process_torrent_download below).
    # The slot is reserved now so the prompt itself occupies a concurrency slot.
    slot = reserve_process(user_id, "torrent", prompt_msg=message)
    if slot is None:
        await message.reply_text(process_limit_message())
        return

    status_msg = await message.reply_text(
        "📝 **Adakah anda ingin meletakkan caption pada fail video?**\n\n"
        "Nama fail video akan dijadikan caption.\n\n"
        "🖼 Hantar gambar sekarang jika mahu ia dijadikan thumbnail "
        "(hanya untuk torrent dengan 1 video).",
        reply_markup=get_caption_choice_keyboard(slot.sid),
    )
    slot.status_msg = status_msg

    set_caption_state(
        user_id,
        "torrent",
        message,
        status_msg,
        link=link,
        link_type=link_type,
        skip_non_videos=skip_non_videos,
        sid=slot.sid,
    )


# ===========================================================================
# HANDLER — .torrent file uploads
# ===========================================================================

async def torrent_file_handler(bot: Client, message: Message) -> None:
    """Handler for .torrent files uploaded to the bot."""
    from app.bot.main import (
        has_free_slot, process_limit_message, reserve_process,
    )

    user_id = message.from_user.id
    print(f"[Torrent] File handler invoked: user={user_id} "
          f"file={getattr(message.document, 'file_name', '?')}")

    # ---------------------------------------------------------------- Guards
    if not has_free_slot(user_id):
        await message.reply_text(process_limit_message())
        return

    user_session = await get_user_session(user_id)
    if not user_session:
        await message.reply_text("❌ Belum login. Sila /start untuk login.")
        return

    user_client = await manager.get_client(user_id)
    if not user_client:
        await message.reply_text("❌ Sesi tidak sah. Sila login semula.")
        return

    # ---------------------------------------------------------------- Download .torrent file
    caption = message.caption or message.text or ""
    skip_non_videos = bool(SKIP_PATTERN.search(caption))

    # Reserve the job slot now — the caption prompt is already part of the job.
    slot = reserve_process(user_id, "torrent_file", prompt_msg=message)
    if slot is None:
        await message.reply_text(process_limit_message())
        return

    # Prompt user for caption choice (Step 1)
    status_msg = await message.reply_text(
        "📝 **Adakah anda ingin meletakkan caption pada fail video?**\n\n"
        "Nama fail video akan dijadikan caption.\n\n"
        "🖼 Hantar gambar sekarang jika mahu ia dijadikan thumbnail "
        "(hanya untuk torrent dengan 1 video).",
        reply_markup=get_caption_choice_keyboard(slot.sid),
    )
    slot.status_msg = status_msg
    set_caption_state(
        user_id,
        "torrent_file",
        message,
        status_msg,
        skip_non_videos=skip_non_videos,
        sid=slot.sid,
    )


# ===========================================================================
# Execution pipeline (triggered after caption flow completes)
# ===========================================================================

async def process_torrent_download(
    bot: Client,
    user_id: int,
    message: Message,
    status_msg: Message,
    source_type: str,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
    link: Optional[str] = None,
    link_type: Optional[str] = None,
    skip_non_videos: bool = False,
    custom_thumb_raw: Optional[bytes] = None,
    slot_sid: Optional[str] = None,
) -> None:
    from app.bot.main import (
        begin_process, get_process_slot, has_free_slot, process_limit_message,
        process_cancel_keyboard, release_process,
    )
    from app.torrent import get_aria2_client

    # Adopt the slot reserved when the link was accepted (or reserve one now for
    # legacy callers). Binding also makes this the "current" slot, so
    # is_cancelled() only ever reports the state of this job.
    slot = begin_process(user_id, slot_sid, "torrent", status_msg)
    if slot is None:
        if slot_sid and get_process_slot(slot_sid) is None:
            # Cancelled (🚫 button, /cancel) while the caption prompt was open.
            print(f"[Torrent] job {slot_sid} was cancelled before it started")
            await safe_edit(status_msg, "🚫 **Proses dibatalkan.**")
        elif not has_free_slot(user_id):
            await safe_edit(status_msg, process_limit_message())
        return

    # aria2 registry for THIS job only. The old per-user cleanup wiped the
    # sibling torrent of the same user whenever one of them finished.
    job_download = {"gids": set(), "info_hash": None}

    temp_dir = tempfile.mkdtemp(prefix="torrent_")

    if status_msg is not None:
        slot.status_msg = status_msg
        await safe_edit(
            status_msg, "🧲 Memulakan muat turun torrent…",
            reply_markup=process_cancel_keyboard(slot.sid),
        )

    try:
        user_client = await manager.get_client(user_id)
        if not user_client:
            await safe_edit(status_msg, "❌ Sesi tidak sah. Sila login semula.")
            return

        if source_type == "torrent":
            # Magnet link / HTTP .torrent URL — hand straight to aria2.
            if not link or not link_type:
                await safe_edit(status_msg, "❌ Link torrent tidak sah.")
                return
            await _process_torrent(
                bot, user_client, message, status_msg, user_id,
                link, link_type, temp_dir,
                skip_non_videos=skip_non_videos,
                enable_caption=enable_caption,
                exclude_words=exclude_words,
                custom_thumb_raw=custom_thumb_raw,
                job_download=job_download,
                status_markup=process_cancel_keyboard(slot.sid),
            )
        elif source_type == "torrent_file":
            # User uploaded a .torrent document — fetch it from Telegram first.
            await safe_edit(status_msg, "🧲 Memuat turun fail .torrent…")
            torrent_file_path = os.path.join(temp_dir, "input.torrent")
            await bot.download_media(message, file_name=torrent_file_path)

            if not os.path.exists(torrent_file_path):
                await safe_edit(status_msg, "❌ Gagal memuat turun fail .torrent.")
                return

            await _process_torrent(
                bot, user_client, message, status_msg, user_id,
                torrent_file_path, "torrent_file", temp_dir,
                skip_non_videos=skip_non_videos,
                enable_caption=enable_caption,
                exclude_words=exclude_words,
                custom_thumb_raw=custom_thumb_raw,
                job_download=job_download,
                status_markup=process_cancel_keyboard(slot.sid),
            )
    except WarpProxyError as e:
        print(f"[Torrent] WARP proxy error: {e}")
        try:
            await safe_edit(status_msg, f"❌ {e}")
        except Exception:
            pass
    except Aria2Error as e:
        print(f"[Torrent] Aria2 error: {e}")
        try:
            await safe_edit(status_msg, f"❌ Ralat torrent: {e}")
        except Exception:
            pass
    except asyncio.CancelledError:
        print(f"[Torrent] Handler cancelled for user {user_id}")
    except SessionInvalidError as e:
        # Session already invalidated inside _upload_file_to_user.
        print(f"[Torrent] Session invalid for user {user_id}: {e}")
        try:
            await safe_edit(status_msg, "❌ Sesi anda telah tamat. Sila /start dan login semula.")
        except Exception:
            pass
    except Exception as e:
        print(f"[Torrent] Handler error: {e}")
        import traceback
        traceback.print_exc()
        try:
            await safe_edit(status_msg, f"❌ Ralat tidak dijangka: {e}")
        except Exception:
            pass
    finally:
        # Stop THIS job's aria2 downloads first (cancelled / errored / finished)
        # so a re-add of the same torrent never hits "already registered" and
        # nothing keeps writing, then reclaim the disk. A second torrent of the
        # same user is untouched. Skip spawning aria2c if this job failed before
        # submitting any download (e.g. WARP proxy unreachable).
        if job_download["gids"] or job_download["info_hash"]:
            try:
                aria2 = await get_aria2_client()
                await aria2.cleanup_download(
                    job_download["gids"], job_download["info_hash"]
                )
            except Exception as e:
                print(f"[Torrent] aria2 cleanup failed for user {user_id}: {e}")
        try:
            shutil.rmtree(temp_dir, ignore_errors=True)
        except Exception as e:
            print(f"[Torrent] Failed to clean temp dir {temp_dir}: {e}")
        # Release only this job's slot, then drop its 🚫 Batal button.
        release_process(slot)
        await clear_reply_markup(slot.status_msg)
        gc.collect()


# ===========================================================================
# Core processing logic (shared by both handlers)
# ===========================================================================

async def _process_torrent(
    bot: Client,
    user_client: Client,
    message: Message,
    status_msg: Message,
    user_id: int,
    link_or_path: str,
    link_type: str,   # "magnet", "torrent_url", "torrent_file"
    temp_dir: str,
    skip_non_videos: bool = False,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
    custom_thumb_raw: Optional[bytes] = None,
    job_download: Optional[Dict[str, Any]] = None,
    status_markup=None,
) -> None:
    """Download torrent via aria2c, then upload all media files to Telegram.

    ``job_download`` is THIS job's aria2 registry (``{"gids": set(),
    "info_hash": None}``). It is filled in as downloads are submitted so the
    caller's ``finally`` can purge exactly this job's downloads and leave a
    sibling torrent of the same user running.

    ``status_markup`` is the job's keyboard (its 🚫 Batal button).
    """
    from app.bot.main import is_cancelled
    from app.torrent import get_aria2_client

    if job_download is None:
        job_download = {"gids": set(), "info_hash": None}

    download_dir = os.path.join(temp_dir, "files")
    os.makedirs(download_dir, exist_ok=True)

    # 0. Resolve WARP proxy state & verify reachability before launching aria2c.
    # aria2c natively supports HTTP proxies only (wireproxy [http] listener via
    # all-proxy + proxy-method=tunnel); remote .torrent URL fetches additionally
    # route through wireproxy's SOCKS5 listener (rdns=True) when WARP is ON.
    proxy_cfg = await ensure_proxy_ready(
        require_http=True,
        require_socks5=(link_type == "torrent_url"),
        auto_start=True,
        feature="Torrent",
    )
    http_proxy_url = proxy_cfg.http_url if proxy_cfg else None

    effective_link = link_or_path
    effective_type = link_type

    if link_type == "torrent_url" and proxy_cfg is not None:
        await safe_edit(status_msg, "🧲 Memuat turun fail .torrent melalui WARP Proxy…")
        remote_torrent_path = os.path.join(temp_dir, "remote.torrent")
        effective_type, effective_link = await download_torrent_file_via_warp(
            link_or_path,
            remote_torrent_path,
            socks5_url=proxy_cfg.socks5_url,
        )

    if is_cancelled(user_id):
        await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
        return

    # 1. Start aria2c client and sync proxy settings (apply when ON, clear when OFF)
    aria2 = await get_aria2_client()
    await aria2.set_proxy(http_proxy_url)

    def _register_job(gid: Optional[str] = None, info_hash: Optional[str] = None) -> None:
        """Track this job's GIDs/infoHash for its own cleanup."""
        if gid:
            job_download["gids"].add(gid)
        if info_hash:
            job_download["info_hash"] = info_hash.strip().lower()

    # Register the job's aria2 downloads so the caller's finally block can fully
    # purge them even if a cancellation/error interrupts us before
    # wait_for_download gets a chance to clean up.
    if effective_type == "magnet":
        # Register the infoHash from the magnet URI right away, so cleanup works
        # even if we are cancelled before aria2 exposes the infoHash itself.
        _register_job(info_hash=extract_info_hash_from_magnet(effective_link))

    # 2. Submit download (explicitly passing proxy_url so stale settings never leak)
    if effective_type == "magnet":
        gid = await aria2.add_magnet(effective_link, download_dir, proxy_url=http_proxy_url)
    elif effective_type == "torrent_url":
        gid = await aria2.add_torrent_url(effective_link, download_dir, proxy_url=http_proxy_url)
    elif effective_type == "torrent_file":
        gid = await aria2.add_torrent(effective_link, download_dir, proxy_url=http_proxy_url)
    else:
        raise ValueError(f"Unknown link type: {effective_type}")
    _register_job(gid=gid)

    proxy_log = f"warp={http_proxy_url}" if http_proxy_url else "warp=off"
    print(f"[Torrent] Download started: gid={gid} type={effective_type} ({proxy_log})")

    # 3. Wait for metadata (for magnet links, aria2 first fetches metadata)
    status_label = (
        "🔍 Mendapatkan maklumat torrent (WARP Proxy)…"
        if http_proxy_url
        else "🔍 Mendapatkan maklumat torrent…"
    )
    await safe_edit(status_msg, status_label)

    # Give aria2 a moment to resolve metadata
    await asyncio.sleep(2)

    # Check initial status to get torrent name
    try:
        init_status = await aria2.get_status(gid)
        torrent_name = _get_torrent_name(init_status)
        # For magnet links, if there's a followedBy, track that GID (but keep
        # the original GID so wait_for_download follows — and cleans up — the
        # whole metadata → data chain).
        followed = init_status.get("followedBy")
        if followed:
            data_gid = followed[0]
            _register_job(gid=data_gid)
            data_status = await aria2.get_status(data_gid)
            ih = data_status.get("infoHash") or (data_status.get("bittorrent") or {}).get("infoHash")
            if ih:
                _register_job(info_hash=ih)
            torrent_name = _get_torrent_name(data_status) or torrent_name
    except Exception:
        torrent_name = "Unknown"

    # 4. Create progress tracker for download phase
    # We'll update it during polling
    download_tracker = ProgressTracker(
        status_msg=status_msg,
        file_name=torrent_name[:30] if len(torrent_name) > 30 else torrent_name,
        file_size=1,  # Will be updated once we know total size
        file_index=1,
        file_total=1,
        reply_markup=status_markup,
    )

    total_known = False

    def _on_progress(completed: int, total: int, speed: int):
        nonlocal total_known
        if completed < download_tracker.downloaded:
            # aria2 switched to a followed-by download (magnet / .torrent URL):
            # completedLength restarts from 0 — reset the progress baseline so
            # the tracker doesn't report negative/stuck progress.
            download_tracker.downloaded = 0
            total_known = False
        if total > 0 and not total_known:
            download_tracker.file_size = total
            total_known = True
        if total > 0:
            # Manually set downloaded bytes (not additive — aria2 gives absolute values)
            delta = completed - download_tracker.downloaded
            if delta > 0:
                download_tracker.add_downloaded(delta)

    download_tracker.start()
    tracker_stopped = False

    async def _stop_tracker() -> None:
        nonlocal tracker_stopped
        if not tracker_stopped:
            tracker_stopped = True
            await download_tracker.stop()

    try:
        # 5. Wait for download to complete
        final_status, final_gid = await aria2.wait_for_download(
            gid,
            poll_interval=2.0,
            on_progress=_on_progress,
            cancel_check=lambda: is_cancelled(user_id),
            stall_timeout=TORRENT_STALL_TIMEOUT,
            total_timeout=TORRENT_TOTAL_TIMEOUT,
        )
    except Aria2Error as e:
        await _stop_tracker()
        if "cancelled" in str(e).lower():
            await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
            return
        if http_proxy_url and getattr(e, "code", None) != 12 and "error 12" not in str(e).lower():
            proxy_failed = is_aria2_proxy_error(e, http_proxy_url)
            if not proxy_failed:
                proxy_failed = not await check_proxy_reachable(
                    require_http=True,
                    require_socks5=False,
                    timeout=1.5,
                )
            if proxy_failed:
                raise WarpProxyError(format_warp_proxy_error(e, feature="Torrent")) from e
        raise
    finally:
        await _stop_tracker()

    # Check total size against limit
    total_size = int(final_status.get("totalLength", 0))
    if TORRENT_MAX_SIZE > 0 and total_size > TORRENT_MAX_SIZE:
        await safe_edit(
            status_msg,
            f"❌ Torrent terlalu besar! ({_format_size(total_size)})\n"
            f"Had maksimum: {_format_size(TORRENT_MAX_SIZE)}"
        )
        return

    torrent_name = _get_torrent_name(final_status) or torrent_name
    print(f"[Torrent] Download complete: {torrent_name} ({_format_size(total_size)})")

    # Clean the download result from aria2's memory (the GID that completed)
    await aria2.remove_result(final_gid)

    # 6. Collect uploadable files
    if is_cancelled(user_id):
        await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
        return

    files = _collect_torrent_files(download_dir, skip_non_videos=skip_non_videos)

    # 6b. Remux MKV → MP4 (stream copy, no quality loss) BEFORE size filtering,
    # metadata, thumbnails and part-splitting, so everything downstream — and
    # the delivered Telegram video — uses the converted MP4. The files live in
    # this run's temp dir, so the handler's rmtree() and the startup
    # cleanup_orphaned_torrent_dirs() sweep take care of anything left over.
    _mkv_files = [f for f in files if is_convertible(f["name"])]
    if _mkv_files:
        await safe_edit(
            status_msg,
            f"🔄 Menukar {len(_mkv_files)} fail MKV → MP4 (tanpa kurang kualiti)…",
        )
        for _i, _f in enumerate(_mkv_files, 1):
            if is_cancelled(user_id):
                await safe_edit(
                    status_msg,
                    "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...",
                )
                return
            _conv = await convert_mkv_to_mp4(_f["path"], _f["name"])
            if _conv.converted:
                _f["path"], _f["name"], _f["size"] = (
                    _conv.path, _conv.name, _conv.size,
                )
                _f["kind"] = _classify(_conv.name)
            print(
                f"[Torrent] MKV->MP4 {_i}/{len(_mkv_files)}: {_f['name']} "
                f"(converted={_conv.converted} reason={_conv.reason!r})"
            )

    if not files:
        msg = (
            "❌ **Tiada fail video dijumpai dalam torrent ini.**"
            if skip_non_videos
            else "❌ **Tiada fail yang boleh dimuat naik dijumpai dalam torrent ini.**\n\n"
                 "Bot menyokong: foto, video, audio, dan dokumen biasa."
        )
        await safe_edit(status_msg, msg)
        return

    # Filter out files exceeding Telegram's limit
    # 4 GB for Premium users, 2 GB for regular users
    is_premium = getattr(message.from_user, "is_premium", False) or False
    size_limit = MAX_FILE_SIZE_PREMIUM if is_premium else MAX_FILE_SIZE
    print(f"[Torrent] User premium={is_premium}, size_limit={_format_size(size_limit)}")

    skipped = []        # non-video files over the limit → skipped
    valid_files = []    # files within the limit → upload as-is
    split_videos = []   # videos over the limit → split into parts (Direct Link style)
    for f in files:
        if f["size"] > size_limit:
            if f["kind"] == "video":
                split_videos.append(f)
            else:
                skipped.append(f)
        else:
            valid_files.append(f)

    if skipped:
        skipped_names = ", ".join(f["name"] for f in skipped[:3])
        if len(skipped) > 3:
            skipped_names += f" +{len(skipped) - 3} lagi"
        print(f"[Torrent] Skipping {len(skipped)} oversized files: {skipped_names}")

    if split_videos:
        split_names = ", ".join(f["name"] for f in split_videos[:3])
        if len(split_videos) > 3:
            split_names += f" +{len(split_videos) - 3} lagi"
        print(f"[Torrent] Splitting {len(split_videos)} oversized videos: {split_names}")

    # ---------------------------------------------------------------- User thumbnail
    # The user may have sent an image while the caption prompt was on screen
    # (captured by the interceptor in app/bot/main.py). It is only applied when
    # the torrent contains exactly ONE video — with zero or multiple videos the
    # previous behaviour is kept unchanged.
    video_files = [f for f in files if f["kind"] == "video"]
    custom_thumb = custom_thumb_raw if (custom_thumb_raw and len(video_files) == 1) else None
    if custom_thumb:
        print(f"[Torrent] Using user thumbnail for the single video ({len(custom_thumb)} bytes)")
    elif custom_thumb_raw:
        print(f"[Torrent] User thumbnail ignored: {len(video_files)} video(s) in torrent")
        try:
            await bot.send_message(
                user_id,
                f"ℹ️ Gambar thumbnail diabaikan — torrent ini mempunyai "
                f"{len(video_files)} video (thumbnail sendiri hanya untuk torrent 1 video).",
            )
        except Exception as e:
            print(f"[Torrent] Failed to notify ignored thumbnail: {e}")

    if not valid_files and not split_videos:
        await safe_edit(
            status_msg,
            f"❌ Semua {len(files)} fail melebihi had saiz Telegram ({_format_size(size_limit)}).\n\n"
            f"Fail terbesar: {files[0]['name']} ({_format_size(files[0]['size'])})"
        )
        return

    # 7. Upload each file directly to the user
    uploaded: List[Tuple[int, str, str, int]] = []

    total_files = len(valid_files)
    media_label = "video" if skip_non_videos else "fail"
    if total_files:
        await safe_edit(
            status_msg,
            f"📤 Memuat naik {total_files} {media_label} ke Telegram…\n"
            f"🧲 {torrent_name}"
        )

    for idx, finfo in enumerate(valid_files, 1):
        if is_cancelled(user_id):
            await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
            return

        file_path = finfo["path"]
        file_name = finfo["name"]
        file_size = finfo["size"]

        # Generate video metadata if applicable
        thumb_raw = None
        video_meta = None
        caption = None
        if finfo["kind"] == "video":
            video_meta = await _get_video_metadata(file_path)
            # A user-supplied thumbnail (single-video torrents only) wins over
            # the generated ffmpeg snapshot.
            thumb_raw = custom_thumb or await _generate_video_thumb(file_path, video_meta.get("duration", 0))
            if enable_caption:
                caption = generate_video_caption(file_name, exclude_words)

        await _upload_local_file(
            bot, user_client, message,
            file_path, file_name, file_size,
            torrent_name, uploaded, status_msg,
            file_index=idx, file_total=total_files,
            thumb_raw=thumb_raw, video_meta=video_meta,
            caption=caption,
        )

        thumb_raw = None
        video_meta = None
        gc.collect()

        # Brief pause between files to avoid flood
        if idx < total_files:
            await asyncio.sleep(2)

    # Split & upload videos that exceed the Telegram limit (2 GB / 4 GB Premium)
    if split_videos:
        await safe_edit(
            status_msg,
            f"✂️ Memotong {len(split_videos)} video besar kepada bahagian…\n"
            f"🧲 {torrent_name}"
        )

    for finfo in split_videos:
        if is_cancelled(user_id):
            await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
            return

        await _split_and_upload_video(
            bot, user_client, message,
            finfo["path"], finfo["name"], finfo["size"],
            torrent_name, uploaded, status_msg, size_limit,
            enable_caption=enable_caption,
            exclude_words=exclude_words,
            custom_thumb_raw=custom_thumb,
        )
        gc.collect()

    if not uploaded:
        await safe_edit(status_msg, "❌ Semua fail gagal dimuat naik.")
        return

    # 9. Send to user
    if skipped:
        skip_msg = f"\n\n⚠️ {len(skipped)} fail dilangkau (melebihi {_format_size(size_limit)})"
    else:
        skip_msg = ""

    await _deliver_to_user(
        bot, user_id, uploaded, status_msg,
        enable_caption=enable_caption,
        exclude_words=exclude_words,
    )

    # If there were skipped files, notify user
    if skipped:
        try:
            skip_text = (
                f"⚠️ **{len(skipped)} fail dilangkau** kerana melebihi had saiz "
                f"Telegram ({_format_size(size_limit)}):\n\n"
            )
            for sf in skipped[:5]:
                skip_text += f"• `{sf['name']}` ({_format_size(sf['size'])})\n"
            if len(skipped) > 5:
                skip_text += f"• … dan {len(skipped) - 5} lagi"
            await bot.send_message(user_id, skip_text)
        except Exception:
            pass
