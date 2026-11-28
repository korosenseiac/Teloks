"""
direct/handler.py — Handler for direct HTTP/HTTPS link downloads.

Processes direct-link downloads to Telegram using the same streaming
and upload pipeline as other handlers (mediafire, terabox, torrent).
"""
from __future__ import annotations

import asyncio
import os
import random
import re
import shutil
import tempfile
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from pyrogram import Client
from pyrogram.enums import ParseMode
from app.utils.message import safe_edit, clear_reply_markup
from pyrogram.types import (
    Message,
    InputMediaPhoto,
    InputMediaVideo,
    InputMediaDocument,
)
from pyrogram.raw.functions.messages import SendMedia
from pyrogram.raw.functions.upload import SaveFilePart
from pyrogram.raw.types import (
    InputMediaUploadedDocument,
    InputMediaUploadedPhoto,
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    InputFile,
    UpdateShortSentMessage,
    UpdateShort,
    UpdateNewMessage,
    UpdateNewChannelMessage,
)
from pyrogram.errors import FloodWait

from app.config import BACKUP_GROUP_ID
from app.database.db import (
    save_backup_group_cache,
    get_backup_group_cache,
    get_user_session,
    get_user_profile,
    log_forward,
)
from app.bot.session_manager import manager
from app.utils.streamer import upload_stream, SessionInvalidError
from app.utils.media import (
    classify as _classify,
    mime as _mime,
    ext as _ext,
    MAX_FILE_SIZE,
    MAX_FILE_SIZE_PREMIUM,
    VIDEO_EXTS,
    is_archive,
    is_media,
    MEDIA_EXTS,
    SKIP_PATTERN,
    SINGLE_PATTERN,
)
from app.direct.client import DirectLinkClient
from app.direct.streamer import DirectLinkStreamer
from app.terabox.progress import ProgressTracker
from app.mediafire.streamer import FileStreamer
from app.mediafire.archive import (
    count_media_in_archive,
    iter_extract_media,
)
from app.utils.caption import (
    generate_video_caption,
    parse_caption,
    get_caption_choice_keyboard,
    set_caption_state,
)
from app.direct.converter import (
    convert_direct_video_to_mp4,
    is_direct_video,
    needs_mp4_conversion,
)
from app.warp import WarpProxyError

# Bot (non-premium) is limited to 4000 parts × 512 KB = 2,097,152,000 bytes (~1.95 GiB).
# Larger files route through user_client (premium) directly to the bot chat.
BOT_MAX_UPLOAD = 4000 * 512 * 1024

# ---------------------------------------------------------------------------
# Pattern matching for direct links
# ---------------------------------------------------------------------------

# Match HTTP(S) URLs that are not known services
# Excluded: mediafire.com, terabox.com, t.me, magnet, .torrent URLs
EXCLUSIVE_DOMAINS = {
    "mediafire.com",
    "1drv.ms",
    "mega.nz",
    "cloud.mail.ru",
    "terabox.com",
    "freeterabox.com",
    "1024terabox.com",
    "t.me",
    "telegram.me",
}

DIRECT_LINK_PATTERN = re.compile(
    r"https?://(?!(?:" + "|".join(re.escape(d) for d in EXCLUSIVE_DOMAINS) + r"))"
    r"[^\s<>\"']+",
    re.IGNORECASE
)

MAX_DIRECT_LINKS_PER_MESSAGE = 1000


def _clean_direct_url(raw: str) -> str:
    """Strip whitespace, trailing prose punctuation, and unbalanced closing brackets."""
    url = (raw or "").strip()
    while url:
        if url[-1] in ".,;:'\"!?\\":
            url = url[:-1]
            continue
        if url[-1] == ")" and url.count(")") > url.count("("):
            url = url[:-1]
            continue
        if url[-1] == "]" and url.count("]") > url.count("["):
            url = url[:-1]
            continue
        if url[-1] == "}" and url.count("}") > url.count("{"):
            url = url[:-1]
            continue
        break
    return url


def _is_excluded_direct_url(url: str) -> bool:
    """Return True if *url* belongs to a domain handled by another pipeline."""
    try:
        host = (urlparse(url).hostname or "").lower().rstrip(".")
    except ValueError:
        return True
    if not host:
        return True
    if host.startswith("www."):
        host = host[4:]
    return any(host == dom or host.endswith("." + dom) for dom in EXCLUSIVE_DOMAINS)


def extract_direct_urls(text: str) -> List[str]:
    """Extract all unique, valid direct HTTP/HTTPS URLs from *text* preserving order."""
    if not text:
        return []
    seen: set = set()
    urls: List[str] = []
    for raw in DIRECT_LINK_PATTERN.findall(text):
        cleaned = _clean_direct_url(raw)
        if not cleaned or cleaned in seen or _is_excluded_direct_url(cleaned):
            continue
        seen.add(cleaned)
        urls.append(cleaned)
    return urls

# ---------------------------------------------------------------------------
# Tracking
# ---------------------------------------------------------------------------
# NOTE: DirectLinkClient is created per job inside process_direct_download().
# A module-level singleton used to be closed by whichever job finished first,
# which broke the HTTP session of a second concurrent job of the same user.


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------


async def _get_backup_group_peer():
    """Get the backup group peer, caching if needed."""
    # Try cache first
    cache = await get_backup_group_cache()
    if cache and cache.get("group_id"):
        from pyrogram.raw.types import InputPeerChannel
        return InputPeerChannel(
            channel_id=int(str(cache["group_id"]).replace("-100", "")),
            access_hash=cache.get("access_hash", 0),
        )

    # Fallback to direct ID
    from pyrogram.raw.types import InputPeerChannel
    channel_id = int(str(BACKUP_GROUP_ID).replace("-100", ""))
    return InputPeerChannel(channel_id=channel_id, access_hash=0)


async def _generate_video_thumb(video_path: str, duration_sec: int = 0) -> Optional[bytes]:
    """Generate a thumbnail for a video file using ffmpeg.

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
            "-q:v", "2",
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
        print(f"[DirectLink] Error generating thumbnail: {e}")
    finally:
        if os.path.exists(thumb_path):
            try:
                os.remove(thumb_path)
            except Exception:
                pass
    return None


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
        print("[DirectLink] Pillow not installed, returning raw thumbnail")
        return raw
    except Exception as e:
        print(f"[DirectLink] Thumbnail resize error: {e}")
        return raw


async def _get_video_metadata(video_path: str) -> Dict[str, int]:
    """Get video duration, width, height using ffprobe."""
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
        print(f"[DirectLink] Error getting video metadata: {e}")
    return meta


async def _split_video_part(
    video_path: str,
    start_sec: float,
    duration_sec: float,
    out_path: str,
) -> bool:
    """Cut a segment of video using ffmpeg.
    
    Tries fast stream copy (-c copy) first. If that fails or output size is 0,
    falls back to default re-encoding.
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
        print(f"[DirectLink] Video split error: {e}")
        return False


async def _upload_thumb_to_telegram(bot: Client, thumb_raw: bytes) -> Optional[InputFile]:
    """Upload thumbnail bytes and return InputFile."""
    try:
        thumb_file_id = random.randint(0, 2 ** 63 - 1)
        await bot.invoke(
            SaveFilePart(
                file_id=thumb_file_id,
                file_part=0,
                bytes=thumb_raw,
            )
        )
        return InputFile(
            id=thumb_file_id,
            parts=1,
            name="thumb.jpg",
            md5_checksum="",
        )
    except Exception as e:
        print(f"[DirectLink] Error uploading thumbnail: {e}")
    return None


async def _download_video_to_temp(
    client: DirectLinkClient,
    url: str,
    file_name: str,
    file_size: int,
    on_download_chunk: Optional[callable] = None,
) -> str:
    """
    Download video file to temp directory for metadata/thumbnail extraction.
    Fires on_download_chunk(n) after each chunk so the progress tracker updates
    during the actual network download.
    Returns path to the temp file.

    Uses producer-consumer pattern to avoid TCP buffer drain:
    - Producer: Downloads chunks into a queue (non-blocking)
    - Consumer: Writes chunks from queue to disk (parallel)
    """
    temp_file = os.path.join(
        tempfile.gettempdir(),
        f"direct_link_{random.randint(100000, 999999)}_{file_name}"
    )
    loop = asyncio.get_running_loop()

    # Buffer queue: allows download to continue while disk I/O happens
    # 32 chunks * 1MB = 32MB max buffer - prevents TCP buffer drain
    write_queue: asyncio.Queue = asyncio.Queue(maxsize=32)
    write_error: dict = {"error": None}
    write_done = asyncio.Event()

    async def _disk_writer():
        """Consumer: writes chunks to disk from the queue."""
        try:
            while True:
                item = await write_queue.get()
                if item is None:  # Sentinel for EOF
                    break
                chunk, chunk_offset = item
                await loop.run_in_executor(None, _append_bytes, temp_file, chunk)
                write_queue.task_done()
        except Exception as e:
            write_error["error"] = e
        finally:
            write_done.set()

    retries = 3
    offset = 0
    writer_task: Optional[asyncio.Task] = None
    completed = False

    try:
        while retries > 0:
            # Start the disk writer task
            writer_task = asyncio.create_task(_disk_writer())

            try:
                async for chunk in client.download_stream(url, start_offset=offset):
                    # Check if writer encountered an error
                    if write_error["error"]:
                        raise write_error["error"]

                    # Put chunk in queue (will block if queue is full, providing back-pressure)
                    await write_queue.put((chunk, offset))
                    offset += len(chunk)
                    if on_download_chunk:
                        on_download_chunk(len(chunk))

                # Signal EOF to writer and wait for it to finish
                await write_queue.put(None)
                await writer_task

                # Check for write errors
                if write_error["error"]:
                    raise write_error["error"]

                # Successfully downloaded
                completed = True
                break

            except Exception as e:
                # Cancel writer task on error
                if not writer_task.done():
                    await write_queue.put(None)
                    try:
                        await asyncio.wait_for(writer_task, timeout=5)
                    except (asyncio.TimeoutError, asyncio.CancelledError):
                        writer_task.cancel()

                if isinstance(e, WarpProxyError):
                    print(f"[DirectLink] WARP proxy error during temp video download: {e}")
                    raise e

                import aiohttp
                if isinstance(e, (aiohttp.ClientError, ValueError)):
                    print(f"[DirectLink] Temp video download dropped (offset {offset}): {e}. Retries left: {retries - 1}")
                    retries -= 1
                    write_error["error"] = None  # Reset error for retry
                    if retries > 0:
                        await asyncio.sleep(2)
                        continue
                print(f"[DirectLink] Unrecoverable temp video download error: {e}")
                raise e

        return temp_file
    finally:
        if not completed:
            # Cancelled (🚫 Batal / /cancel), out of retries, or hard failure:
            # stop the disk writer and delete the partial file, so a cancel never
            # leaves a multi-GB scrap behind until the next restart.
            await _discard_partial_download(temp_file, writer_task)


async def _discard_partial_download(
    temp_file: str, writer_task: Optional[asyncio.Task]
) -> None:
    """Stop the disk writer of a partial download, then delete the file.

    Best effort: the writer is awaited so it cannot re-create the file after we
    remove it. ``cleanup_orphaned_convert_dirs()`` sweeps anything a hard kill
    (SIGKILL) leaves behind at the next startup.
    """
    if writer_task is not None and not writer_task.done():
        writer_task.cancel()
        try:
            await writer_task
        except (asyncio.CancelledError, Exception):
            pass
    try:
        if os.path.exists(temp_file):
            os.remove(temp_file)
            print(f"[DirectLink] Removed partial download {os.path.basename(temp_file)}")
    except OSError as e:
        print(f"[DirectLink] Could not remove partial download {temp_file}: {e}")



def _append_bytes(path: str, data: bytes) -> None:
    """Append bytes to file (blocking — call via executor)."""
    with open(path, "ab") as f:
        f.write(data)


async def _upload_file_to_backup(
    bot: Client,
    user_client: Client,
    backup_peer,
    streamer,
    file_name: str,
    file_size: int,
    tracker: Optional[ProgressTracker] = None,
    thumb_raw: Optional[bytes] = None,
    video_meta: Optional[Dict[str, int]] = None,
    caption: Optional[str] = None,
) -> Tuple[Optional[int], bool]:
    """Upload file to backup group (or bot chat if large) and return (message_id, is_sent_to_bot)."""
    try:
        on_ul = tracker.add_uploaded if tracker else None
        
        # Bot (non-premium) is limited to BOT_MAX_UPLOAD (~1.95 GiB).
        # User (premium) can handle up to 8000 parts × 512 KB = 4,194,304,000 bytes.
        # Route to user_client for anything the bot can't handle.
        if file_size <= BOT_MAX_UPLOAD:
            upload_client = bot
        else:
            upload_client = user_client
        
        # If using user_client, send to the bot instead of the backup group (Option 2)
        is_sent_to_bot = (upload_client == user_client)
        upload_peer = bot.me.username if is_sent_to_bot else backup_peer
        
        input_file = await upload_stream(upload_client, streamer, file_name, on_upload_chunk=on_ul, is_premium=is_sent_to_bot)
        kind = _classify(file_name)
        mime_type = _mime(file_name)

        if kind == "photo":
            media = InputMediaUploadedPhoto(file=input_file)
        elif kind == "video":
            vm = video_meta or {}
            duration = vm.get("duration", 0)
            width = vm.get("width", 0)
            height = vm.get("height", 0)

            # Upload thumbnail if available
            thumb_input_file = None
            if thumb_raw:
                thumb_input_file = await _upload_thumb_to_telegram(upload_client, thumb_raw)
                if thumb_input_file:
                    print(f"[DirectLink] Thumbnail uploaded for {file_name} ({len(thumb_raw)} bytes)")

            media = InputMediaUploadedDocument(
                file=input_file,
                mime_type=mime_type,
                attributes=[
                    DocumentAttributeVideo(
                        duration=duration, w=width, h=height,
                        supports_streaming=True,
                    ),
                    DocumentAttributeFilename(file_name=file_name),
                ],
                thumb=thumb_input_file,
            )
        else:
            media = InputMediaUploadedDocument(
                file=input_file,
                mime_type=mime_type,
                attributes=[DocumentAttributeFilename(file_name=file_name)],
            )

        # Register interceptor future if sending to bot
        fut = None
        uid = None
        if is_sent_to_bot:
            from app.bot.main import pending_bot_uploads, current_process_slot
            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            me = await user_client.get_me()
            uid = me.id
            # (file_name, future, job sid) — the sid lets the interceptor prefer
            # the job that actually asked for this file when two are waiting.
            _slot = current_process_slot()
            if uid not in pending_bot_uploads:
                pending_bot_uploads[uid] = []
            pending_bot_uploads[uid].append((file_name, fut, _slot.sid if _slot else None))

        # Parse caption if provided
        caption_text = ""
        caption_entities = None
        if caption:
            caption_text, caption_entities = await parse_caption(upload_client, caption)

        # Send to target peer with FloodWait handling
        for attempt in range(1, 4):
            try:
                # Use resolve_peer ONLY if upload_peer is a string or int (username, chat_id).
                # If it's already an InputPeer (from backup group), use it directly.
                target_peer = (
                    await upload_client.resolve_peer(upload_peer)
                    if isinstance(upload_peer, (str, int))
                    else upload_peer
                )
                
                updates = await upload_client.invoke(
                    SendMedia(
                        peer=target_peer,
                        media=media,
                        message=caption_text,
                        entities=caption_entities,
                        random_id=random.randint(0, 2 ** 63 - 1),
                    )
                )
                break

            except FloodWait as fw:
                wait = fw.value if hasattr(fw, "value") else getattr(fw, "x", 10)
                print(f"[DirectLink] FloodWait {wait}s (attempt {attempt}/3)")
                await asyncio.sleep(wait + 1)
        else:
            print(f"[DirectLink] SendMedia failed after retries: {file_name}")
            return None, is_sent_to_bot

        # Extract message_id
        msg_id = _extract_msg_id(updates)
        
        if is_sent_to_bot:
            try:
                bot_msg = await asyncio.wait_for(fut, timeout=120)
                backup_msg_id = None
                try:
                    fw_msg = await bot.forward_messages(
                        chat_id=BACKUP_GROUP_ID,
                        from_chat_id=bot_msg.chat.id,
                        message_ids=bot_msg.id
                    )
                    if fw_msg:
                        backup_msg_id = fw_msg.id
                except Exception as e:
                    print(f"[DirectLink] Failed to forward bot message {bot_msg.id}: {e}")
                
                if backup_msg_id:
                    return backup_msg_id, True
                else:
                    print("[DirectLink] Failed to forward message to backup group")
                    return None, True
            except asyncio.TimeoutError:
                print("[DirectLink] Timeout waiting for bot to receive the message")
                if uid in pending_bot_uploads:
                    pending_bot_uploads[uid] = [p for p in pending_bot_uploads[uid] if p[1] != fut]
                return None, True

        if msg_id:
            return msg_id, False

        # Fallback for BACKUP_GROUP_ID directly
        print(f"[DirectLink] WARNING: Could not extract msg_id, searching recent messages")
        try:
            recent = await bot.get_messages(BACKUP_GROUP_ID, list(range(-1, -4, -1)))
            if not isinstance(recent, list):
                recent = [recent]
            for msg in recent:
                if msg and not getattr(msg, "empty", False):
                    fname = getattr(msg.document or msg.video, "file_name", None)
                    if fname == file_name:
                        return msg.id, False
        except Exception as e:
            print(f"[DirectLink] Fallback search failed: {e}")

        return None, False
    except SessionInvalidError as e:
        # The user_client's session is dead (revoked/deactivated/etc).
        # Invalidate the cached client + DB session and re-raise so the
        # outer handler can tell the user to re-login. Do NOT retry here —
        # retrying with the same dead key is pointless.
        print(f"[DirectLink] Session invalid during upload: {e}")
        # user_client may be None when this function was called for the
        # bot-client path (archive photo batches pass user_client=None).
        # In that case there is nothing to invalidate here.
        if user_client is not None:
            # Find the user_id owning this client by scanning the cache.
            for uid, cached in manager.clients.items():
                if cached is user_client:
                    await manager.invalidate(uid)
                    break
        raise
    except WarpProxyError:
        raise
    except Exception as e:
        print(f"[DirectLink] Upload error: {e}")
        import traceback
        traceback.print_exc()
        return None, False


def _extract_msg_id(updates) -> Optional[int]:
    """Extract message_id from Telegram response."""
    if isinstance(updates, UpdateShortSentMessage):
        return updates.id
    if isinstance(updates, UpdateShort):
        upd = updates.update
        if isinstance(upd, (UpdateNewMessage, UpdateNewChannelMessage)):
            return upd.message.id
    if hasattr(updates, "updates"):
        for upd in updates.updates:
            if isinstance(upd, (UpdateNewMessage, UpdateNewChannelMessage)):
                return upd.message.id
    return None


async def _safe_send(coro_factory, retries: int = 3):
    """Call coro_factory() with FloodWait handling."""
    for attempt in range(1, retries + 1):
        try:
            return await coro_factory()
        except FloodWait as fw:
            wait = fw.value if hasattr(fw, "value") else getattr(fw, "x", 10)
            print(f"[DirectLink] FloodWait {wait}s (attempt {attempt}/{retries})")
            await asyncio.sleep(wait + 1)
        except Exception as e:
            print(f"[DirectLink] Error (attempt {attempt}/{retries}): {e}")
            if attempt < retries:
                await asyncio.sleep(2)
    return None


async def _send_album_to_user(
    bot: Client,
    user_id: int,
    items: List[Tuple[int, str, str, int]],
    delivered_mids: set,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
) -> None:
    """
    Send *items* ``(backup_msg_id, kind, name, size)`` to the user as
    media-group albums (max 8 per album). Tracks delivered message IDs
    in *delivered_mids*.
    """
    if not items:
        return

    CHUNK = 8

    async def _send_single(mid: int, name: str = "", kind: str = "") -> bool:
        cap = generate_video_caption(name, exclude_words) if (enable_caption and kind == "video") else None
        r = await _safe_send(
            lambda _mid=mid, _cap=cap: bot.copy_message(
                chat_id=user_id,
                from_chat_id=BACKUP_GROUP_ID,
                message_id=_mid,
                caption=_cap,
                parse_mode=ParseMode.HTML if _cap else None,
            )
        )
        if r:
            delivered_mids.add(mid)
            return True
        return False

    for i in range(0, len(items), CHUNK):
        chunk = items[i : i + CHUNK]
        chunk_mids = [mid for mid, *_ in chunk]

        backup_msgs = await _safe_send(
            lambda _ids=chunk_mids: bot.get_messages(BACKUP_GROUP_ID, _ids)
        )
        if backup_msgs is None:
            for mid, kind, name, size in chunk:
                await _send_single(mid, name, kind)
                await asyncio.sleep(0.5)
            continue

        if not isinstance(backup_msgs, list):
            backup_msgs = [backup_msgs]

        msg_map = {m.id: m for m in backup_msgs if m and not getattr(m, "empty", False)}
        # Partition into consecutive runs by (is_document) so Telegram never
        # receives an invalid mixed InputMediaDocument + InputMediaPhoto/Video
        # group while strictly preserving item order.
        runs: List[Tuple[bool, List[Tuple[int, str, str, int, Any]]]] = []
        for mid, kind, name, size in chunk:
            msg = msg_map.get(mid)
            if not msg:
                continue
            if msg.photo:
                media_obj = InputMediaPhoto(msg.photo.file_id)
                is_doc = False
            elif msg.video:
                cap = generate_video_caption(name, exclude_words) if enable_caption else None
                media_obj = InputMediaVideo(msg.video.file_id, caption=cap, parse_mode=ParseMode.HTML if cap else None)
                is_doc = False
            elif msg.document:
                media_obj = InputMediaDocument(msg.document.file_id)
                is_doc = True
            else:
                continue
            if runs and runs[-1][0] == is_doc:
                runs[-1][1].append((mid, kind, name, size, media_obj))
            else:
                runs.append((is_doc, [(mid, kind, name, size, media_obj)]))

        if not runs:
            for mid, kind, name, size in chunk:
                await _send_single(mid, name, kind)
                await asyncio.sleep(0.5)
            continue

        for _, run_entries in runs:
            media_list = [entry[4] for entry in run_entries]
            valid_mids = [entry[0] for entry in run_entries]
            if len(media_list) == 1:
                mid0, kind0, name0, _, _ = run_entries[0]
                await _send_single(mid0, name0, kind0)
            else:
                r = await _safe_send(
                    lambda _ml=media_list: bot.send_media_group(user_id, _ml)
                )
                if r:
                    actual = len(r) if isinstance(r, list) else 0
                    if actual == len(media_list):
                        delivered_mids.update(valid_mids)
                    else:
                        print(f"[DirectLink] Album partial: sent {actual}/{len(media_list)}")
                        for vm in valid_mids[:actual]:
                            delivered_mids.add(vm)
                else:
                    print("[DirectLink] Album send failed, falling back to individual sends")
                    for mid, kind, name, size, _ in run_entries:
                        await _send_single(mid, name, kind)
                        await asyncio.sleep(0.5)

        await asyncio.sleep(1.5)


async def _deliver_to_user_multi(
    bot: Client,
    user_id: int,
    uploaded: List[Tuple[int, str, str, int]],
    status_msg: Message,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
    send_single: bool = False,
    finalize_status: bool = True,
    preserve_order: bool = False,
) -> Tuple[int, int]:
    """
    Deliver all uploaded backup-group files to the user.

    When ``send_single`` is False and ``preserve_order`` is False (default,
    used by archives), photos are sent as album(s) first, then videos as
    album(s), then other files individually.
    When ``send_single`` is False and ``preserve_order`` is True (used by
    multi-link batches), items are delivered in exact input order: consecutive
    photo/video items are grouped into mixed media-group albums, and non-album
    items flush the current run and are sent individually at their exact slot.
    When ``send_single`` is True, every file is sent as an individual message
    in original order (never grouped into an album).
    Includes an ordered safety-net pass for any missed deliveries.
    Returns ``(sent_count, total_to_send)``.
    """
    if not uploaded:
        return 0, 0

    await safe_edit(status_msg, "⬆️ Menghantar ke anda…")

    delivered_mids: set = set()

    async def _send_single_item(mid: int, name: str = "", kind: str = "") -> bool:
        cap = generate_video_caption(name, exclude_words) if (enable_caption and kind == "video") else None
        r = await _safe_send(
            lambda _mid=mid, _cap=cap: bot.copy_message(
                chat_id=user_id,
                from_chat_id=BACKUP_GROUP_ID,
                message_id=_mid,
                caption=_cap,
                parse_mode=ParseMode.HTML if _cap else None,
            )
        )
        if r:
            delivered_mids.add(mid)
            return True
        return False

    if send_single:
        for idx_item, (mid, k, n, s) in enumerate(uploaded):
            await _send_single_item(mid, n, k)
            if idx_item + 1 < len(uploaded):
                await asyncio.sleep(0.5)
    elif preserve_order:
        album_run: List[Tuple[int, str, str, int]] = []
        for item in uploaded:
            mid, k, n, s = item
            if k in ("photo", "video"):
                album_run.append(item)
            else:
                if album_run:
                    await _send_album_to_user(
                        bot, user_id, album_run, delivered_mids,
                        enable_caption=enable_caption,
                        exclude_words=exclude_words,
                    )
                    album_run.clear()
                await _send_single_item(mid, n, k)
                await asyncio.sleep(0.5)
        if album_run:
            await _send_album_to_user(
                bot, user_id, album_run, delivered_mids,
                enable_caption=enable_caption,
                exclude_words=exclude_words,
            )
    else:
        photos = [(mid, k, n, s) for mid, k, n, s in uploaded if k == "photo"]
        videos = [(mid, k, n, s) for mid, k, n, s in uploaded if k == "video"]
        others = [(mid, k, n, s) for mid, k, n, s in uploaded
                  if k not in ("photo", "video")]

        # Send: photos album first
        await _send_album_to_user(bot, user_id, photos, delivered_mids, enable_caption=False)

        # Send: videos album next
        await _send_album_to_user(bot, user_id, videos, delivered_mids, enable_caption=enable_caption, exclude_words=exclude_words)

        # Send: anything else individually
        for mid, k, n, s in others:
            await _send_single_item(mid, n, k)
            await asyncio.sleep(0.5)

    # Safety net — resend anything not confirmed delivered, preserving exact order
    missing_items = [item for item in uploaded if item[0] not in delivered_mids]

    if missing_items:
        print(
            f"[DirectLink] Safety net: {len(missing_items)} file(s) not "
            "confirmed delivered, resending individually"
        )
        await asyncio.sleep(2)
        for mid, kind, name, size in missing_items:
            await _send_single_item(mid, name, kind)
            await asyncio.sleep(1)

    total_to_send = len(uploaded)
    sent_count = len(delivered_mids)

    if finalize_status:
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

    return sent_count, total_to_send


async def _send_to_user(
    bot: Client,
    user_id: int,
    msg_id: int,
    is_sent_to_bot: bool,
    caption: Optional[str] = None,
) -> bool:
    """Deliver file to user and ensure it's in the backup group."""
    try:
        if is_sent_to_bot:
            # The file was uploaded by the user_client directly to the bot chat.
            # It's already fully visible to the user as if they sent it themselves.
            # `_upload_file_to_backup` has ALSO already forwarded it to the backup group.
            # We don't need to do any further forwarding here.
            return True
        else:
            # File is in backup group. Copy to user.
            r = await _safe_send(
                lambda: bot.copy_message(
                    chat_id=user_id,
                    from_chat_id=BACKUP_GROUP_ID,
                    message_id=msg_id,
                    caption=caption,
                    parse_mode=ParseMode.HTML if caption else None,
                ),
                retries=3,
            )
            return r is not None
    except Exception as e:
        print(f"[DirectLink] Failed to send to user: {e}")
        return False





# ---------------------------------------------------------------------------
# Main handler
# ---------------------------------------------------------------------------


async def _download_archive_to_temp(
    direct_client: DirectLinkClient,
    url: str,
    filename: str,
    file_size: int,
    dest_dir: str,
    tracker: Optional[ProgressTracker] = None,
) -> str:
    """
    Stream-download the archive from Direct Link into *dest_dir*.
    Returns the path to the downloaded archive file.

    Uses producer-consumer pattern to avoid TCP buffer drain:
    - Producer: Downloads chunks into a queue (non-blocking)
    - Consumer: Writes chunks from queue to disk (parallel)
    """
    archive_path = os.path.join(dest_dir, filename)
    loop = asyncio.get_running_loop()

    # Buffer queue: allows download to continue while disk I/O happens
    # 32 chunks * 1MB = 32MB max buffer - prevents TCP buffer drain
    write_queue: asyncio.Queue = asyncio.Queue(maxsize=32)
    write_error: dict = {"error": None}

    async def _disk_writer():
        """Consumer: writes chunks to disk from the queue."""
        try:
            while True:
                item = await write_queue.get()
                if item is None:  # Sentinel for EOF
                    break
                chunk = item
                await loop.run_in_executor(None, _append_bytes, archive_path, chunk)
                write_queue.task_done()
        except Exception as e:
            write_error["error"] = e

    # Start the disk writer task
    writer_task = asyncio.create_task(_disk_writer())

    try:
        async for chunk in direct_client.download_stream(url):
            # Check if writer encountered an error
            if write_error["error"]:
                raise write_error["error"]

            # Put chunk in queue (will block if queue is full, providing back-pressure)
            await write_queue.put(chunk)
            if tracker:
                tracker.add_downloaded(len(chunk))

        # Signal EOF to writer and wait for it to finish
        await write_queue.put(None)
        await writer_task

        # Check for write errors
        if write_error["error"]:
            raise write_error["error"]

    except Exception as e:
        # Cancel writer task on error
        if not writer_task.done():
            await write_queue.put(None)
            try:
                await asyncio.wait_for(writer_task, timeout=5)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                writer_task.cancel()
        raise e

    return archive_path


async def _handle_archive(
    bot: Client,
    direct_client: DirectLinkClient,
    backup_peer,
    message: Message,
    status_msg: Message,
    user_id: int,
    url: str,
    filename: str,
    file_size: int,
    skip_non_videos: bool = False,
    is_premium: bool = False,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
    status_markup=None,
    send_single: bool = False,
    collect_into: Optional[List[Tuple[int, str, str, int]]] = None,
    finalize_status: bool = True,
) -> int:
    """Download archive, extract media ONE AT A TIME, upload each, and deliver to user.

    ``status_markup`` is the job's keyboard (its 🚫 Batal button); it is kept on
    every progress edit so the running archive job stays cancellable.
    When ``collect_into`` is provided, uploaded tuples are appended to it instead
    of delivering immediately (used by multi-link album mode).
    Returns the number of items collected or delivered.
    """
    import gc
    import time as _time
    from app.terabox.progress import _human_bytes, _human_speed, _bar, _eta
    from app.bot.main import is_cancelled

    temp_dir = tempfile.mkdtemp(prefix="direct_archive_")
    size_limit = MAX_FILE_SIZE_PREMIUM if is_premium else MAX_FILE_SIZE

    try:
        # ----- Phase 1: Download the archive -----
        await safe_edit(status_msg, 
            f"📥 Memuat turun arkib: `{filename}`\n"
            f"📦 Saiz: {_human_bytes(file_size)}"
        )

        dl_tracker = ProgressTracker(
            status_msg=status_msg,
            file_name=filename,
            file_size=file_size,
            reply_markup=status_markup,
        )
        dl_tracker.start()

        try:
            archive_path = await _download_archive_to_temp(
                direct_client, url, filename, file_size, temp_dir,
                tracker=dl_tracker,
            )
        finally:
            await dl_tracker.stop()

        # Check for cancellation after download
        if is_cancelled(user_id):
            if finalize_status:
                await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
            return 0

        # ----- Phase 2: Count media files (metadata only, no extraction) -----
        await safe_edit(status_msg, "📂 Mengimbas fail media dalam arkib…")

        loop = asyncio.get_running_loop()
        total_files = await loop.run_in_executor(
            None, count_media_in_archive, archive_path, skip_non_videos
        )

        if total_files == 0:
            if finalize_status:
                msg = "❌ Tiada fail video dijumpai dalam arkib." if skip_non_videos else "❌ Tiada fail media (foto/video) dijumpai dalam arkib."
                await safe_edit(status_msg, msg)
            return 0

        extract_dir = os.path.join(temp_dir, "extracted")
        os.makedirs(extract_dir, exist_ok=True)

        media_label = "video" if skip_non_videos else "media"
        await safe_edit(status_msg, 
            f"📤 Memuat naik {total_files} fail {media_label} ke Telegram…"
        )

        # ----- Phase 3: Extract & upload (photos parallel, videos sequential) -----
        uploaded: List[Tuple[int, str, str, int]] = []
        MAX_RETRIES = 3
        idx = 0

        # Batch settings for concurrent photo uploads
        _PHOTO_BATCH = 5
        _PHOTO_WORKERS = 3
        _photo_batch: List[Dict[str, Any]] = []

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
                        f"🖼️ **Foto {_batch_state['done']}/{_batch_state['batch_count']}** "
                        f"(📊 {total_files} jumlah fail)\n"
                        f"📦 {_human_bytes(ts)}\n\n"
                        f"⬇️ Muat Turun  {_bar(dl_frac)}  {dl_frac*100:.0f}%\n"
                        f"    {_human_bytes(_batch_state['downloaded'])} • {_human_speed(dl_speed)} • ETA {_eta(dl_rem, dl_speed)}\n\n"
                        f"⬆️ Muat Naik   {_bar(ul_frac)}  {ul_frac*100:.0f}%\n"
                        f"    {_human_bytes(_batch_state['uploaded'])} • {_human_speed(ul_speed)} • ETA {_eta(ul_rem, ul_speed)}\n\n"
                        f"⏱ Masa: {mins}m {secs}s"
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

            _batch_state["batch_total_size"] += sum(e["size"] for e in batch)
            _batch_state["batch_count"] += len(batch)

            _sem = asyncio.Semaphore(_PHOTO_WORKERS)

            _ul_proxy = type("_Proxy", (), {
                "add_downloaded": staticmethod(lambda n: None),
                "add_uploaded": staticmethod(_batch_add_ul),
            })()

            async def _upload_one_photo(entry):
                async with _sem:
                    if is_cancelled(user_id):
                        return None

                    # Use size limit check for extracted photos
                    if entry["size"] > size_limit:
                        print(f"[DirectArchive] Skipping oversized photo: {entry['name']} ({_human_bytes(entry['size'])})")
                        return None

                    _bmid = None
                    for _att in range(1, MAX_RETRIES + 1):
                        streamer = FileStreamer(
                            entry["path"], entry["name"],
                            on_download_chunk=_batch_add_dl,
                        )
                        _bmid, _is_sent_to_bot = await _upload_file_to_backup(
                            bot, None, backup_peer, streamer,
                            entry["name"], entry["size"],
                            tracker=_ul_proxy,
                        )
                        if _bmid:
                            break
                        if _att < MAX_RETRIES:
                            await asyncio.sleep(1)

                    try:
                        os.remove(entry["path"])
                    except OSError:
                        pass

                    _batch_state["done"] += 1
                    await asyncio.sleep(0.3)
                    if _bmid:
                        return (_bmid, entry["kind"], entry["name"], entry["size"])
                    return None

            results = await asyncio.gather(
                *[_upload_one_photo(e) for e in batch],
                return_exceptions=True,
            )
            for r in results:
                if isinstance(r, Exception):
                    print(f"[DirectArchive] Photo batch exception: {r}")
                    continue
                if r:
                    uploaded.append(r)
            gc.collect()

        async for mf in iter_extract_media(archive_path, extract_dir, skip_non_videos):
            idx += 1

            if is_cancelled(user_id):
                if finalize_status:
                    await safe_edit(status_msg, "🚫 **Proses dibatalkan!**\n\n💾 Folder sementara sedang dibersihkan...")
                return 0

            if mf["kind"] == "photo":
                _photo_batch.append(mf)
                if len(_photo_batch) >= _PHOTO_BATCH:
                    await _flush_photo_batch()
            else:
                await _flush_photo_batch()

                if mf["size"] > size_limit:
                    print(f"[DirectArchive] Skipping oversized file: {mf['name']} ({_human_bytes(mf['size'])})")
                    try:
                        os.remove(mf["path"])
                    except OSError:
                        pass
                    continue

                thumb_raw = None
                video_meta = None
                vid_caption = None
                if mf["kind"] == "video":
                    # Convert any non-MP4 Direct video → MP4 (stream copy first,
                    # zero compression) so metadata, thumbnail, progress tracker
                    # and upload all operate on the converted MP4 and real size.
                    if needs_mp4_conversion(mf["name"]):
                        _conv = await convert_direct_video_to_mp4(
                            mf["path"],
                            mf["name"],
                            status_cb=lambda t: safe_edit(status_msg, t, reply_markup=status_markup),
                        )
                        if _conv.converted:
                            mf["path"], mf["name"], mf["size"] = (
                                _conv.path, _conv.name, _conv.size,
                            )
                            # Conversion can change the byte count slightly, so the
                            # Telegram size limit must be re-checked with the new
                            # size and the converted file cleaned up if oversized.
                            if mf["size"] > size_limit:
                                print(
                                    f"[DirectArchive] Skipping oversized converted "
                                    f"file: {mf['name']} ({mf['size']} bytes)"
                                )
                                try:
                                    os.remove(mf["path"])
                                except OSError:
                                    pass
                                continue

                    video_meta = await _get_video_metadata(mf["path"])
                    thumb_raw = await _generate_video_thumb(mf["path"], video_meta.get("duration", 0))
                    if enable_caption:
                        vid_caption = generate_video_caption(mf["name"], exclude_words)

                tracker = ProgressTracker(
                    status_msg=status_msg,
                    file_name=mf["name"],
                    file_size=mf["size"],
                    file_index=idx,
                    file_total=total_files,
                    reply_markup=status_markup,
                )
                tracker.start()

                bmid = None
                for attempt in range(1, MAX_RETRIES + 1):
                    streamer = FileStreamer(
                        mf["path"], mf["name"],
                        on_download_chunk=tracker.add_downloaded,
                    )
                    bmid, _is_sent_to_bot = await _upload_file_to_backup(
                        bot, None, backup_peer, streamer,
                        mf["name"], mf["size"],
                        tracker=tracker,
                        thumb_raw=thumb_raw,
                        video_meta=video_meta,
                        caption=vid_caption,
                    )
                    if bmid:
                        break
                    if attempt < MAX_RETRIES:
                        tracker.downloaded = 0
                        tracker.uploaded = 0
                        tracker._dl_samples.clear()
                        tracker._ul_samples.clear()
                        await asyncio.sleep(3)

                await tracker.stop()

                if bmid:
                    uploaded.append((bmid, mf["kind"], mf["name"], mf["size"]))
                
                try:
                    os.remove(mf["path"])
                except OSError:
                    pass
                gc.collect()

                if idx < total_files:
                    await asyncio.sleep(2)

        await _flush_photo_batch()

        _batch_stopped["v"] = True
        _batch_updater_task.cancel()
        try:
            await _batch_updater_task
        except (asyncio.CancelledError, Exception):
            pass

        try:
            os.remove(archive_path)
        except OSError:
            pass

        if not uploaded:
            if finalize_status:
                await safe_edit(status_msg, "❌ Semua fail gagal dimuat naik.")
            return 0

        if collect_into is not None:
            collect_into.extend(uploaded)
            return len(uploaded)

        sent_count, _ = await _deliver_to_user_multi(
            bot,
            user_id,
            uploaded,
            status_msg,
            enable_caption=enable_caption,
            exclude_words=exclude_words,
            send_single=send_single,
            finalize_status=finalize_status,
        )
        return sent_count

    finally:
        try:
            shutil.rmtree(temp_dir, ignore_errors=True)
        except Exception:
            pass
        gc.collect()


async def direct_link_handler(bot: Client, message: Message) -> None:
    """
    Handler for direct HTTP/HTTPS link downloads.
    
    Flow:
    1. Parse URL from message
    2. Resolve metadata (file size, filename)
    3. Validate size limits (based on premium status)
    4. Stream download from URL
    5. Upload to backup group
    6. Copy/send to user
    Validates guards, extracts URL, and prompts user whether to caption videos.
    """
    # Avoid circular import by importing here
    from app.bot.main import (
        has_free_slot, is_cancelled, process_limit_message,
        process_cancel_keyboard, reserve_process,
    )
    
    user_id = message.from_user.id
    tracker: Optional[ProgressTracker] = None

    # Guard: does the user still have a free job slot? (up to
    # MAX_CONCURRENT_PROCESSES jobs may run at once)
    if not has_free_slot(user_id):
        await message.reply_text(process_limit_message())
        return

    # Check if user is logged in
    user_session = await get_user_session(user_id)
    if not user_session:
        await message.reply_text("❌ Belum login. Sila /start untuk login.")
        return

    user_client = await manager.get_client(user_id)
    if not user_client:
        await message.reply_text("❌ Sesi tidak sah. Sila login semula.")
        return

    # Check if user has completed profile setup
    user_profile = await get_user_profile(user_id)
    if not user_profile:
        await message.reply_text(
            "⚠️ **Profile belum lengkap!**\n\n"
            "Sila set profile anda terlebih dahulu.\n\n"
            "👇 **Pilih jantina anda:**"
        )
        return

    # Extract URL(s) and inline modifiers from message
    message_text = message.text or message.caption or ""
    skip_non_videos = bool(SKIP_PATTERN.search(message_text))
    send_single = bool(SINGLE_PATTERN.search(message_text))
    urls = extract_direct_urls(message_text)
    if not urls:
        await message.reply_text("❌ Tidak dapat mengesan URL yang sah.")
        return

    if len(urls) > MAX_DIRECT_LINKS_PER_MESSAGE:
        await message.reply_text(
            f"❌ **Terlalu banyak pautan!**\n\n"
            f"Pautan dihantar: {len(urls)}\n"
            f"Maksimum: {MAX_DIRECT_LINKS_PER_MESSAGE} pautan per mesej.\n\n"
            f"Sila kurangkan jumlah pautan dan cuba lagi."
        )
        return

    # Reserve a job slot *before* asking about captions: the prompt itself is a
    # pending job, so spamming links can never start more jobs than allowed.
    slot = reserve_process(user_id, "direct", prompt_msg=message)
    if slot is None:
        await message.reply_text(process_limit_message())
        return

    # Prompt user ONCE for caption setting (applied to all videos in this job)
    mode_label = "Mesej Berasingan (/single)" if send_single else "Album"
    if len(urls) > 1:
        prompt_text = (
            f"🎬 **Tetapan Caption Video** (🔗 {len(urls)} pautan)\n"
            f"📦 Mod penghantaran: **{mode_label}**\n\n"
            "Adakah anda mahu meletakkan nama fail sebagai caption pada semua video?\n\n"
            "💡 *Pilihan ini hanya dipilih sekali dan akan digunakan untuk semua video daripada pautan yang dihantar "
            "(format fail seperti .mkv/.mp4 akan dibuang secara automatik).*"
        )
    else:
        single_note = f"\n📦 Mod penghantaran: **{mode_label}**\n" if send_single else "\n"
        prompt_text = (
            f"🎬 **Tetapan Caption Video**{single_note}\n"
            "Adakah anda mahu meletakkan nama fail sebagai caption pada video?\n\n"
            "💡 *Jika Ya, nama fail akan dijadikan caption (format fail seperti .mkv/.mp4 akan dibuang secara automatik).* "
        )

    status_msg = await message.reply_text(
        prompt_text,
        reply_markup=get_caption_choice_keyboard(slot.sid),
    )
    slot.status_msg = status_msg

    set_caption_state(
        user_id=user_id,
        flow_type="direct",
        message=message,
        status_msg=status_msg,
        url=urls[0],
        urls=urls,
        skip_non_videos=skip_non_videos,
        send_single=send_single,
        sid=slot.sid,
    )


async def _load_custom_thumb_from_message(
    bot: Client,
    message: Message,
    status_msg: Message,
) -> Optional[bytes]:
    """Load and resize a user-provided custom thumbnail attached to *message*."""
    custom_thumb_source = None
    doc = getattr(message, "document", None)
    if doc and getattr(doc, "mime_type", None) and doc.mime_type.startswith("image/"):
        custom_thumb_source = "document"
    elif getattr(message, "photo", None):
        custom_thumb_source = "photo"

    if not custom_thumb_source:
        return None

    try:
        await safe_edit(status_msg, "🖼 Menyediakan gambar kecil (thumbnail)...")
        if custom_thumb_source == "document":
            custom_thumb_path = await message.download()
        else:
            custom_thumb_path = await bot.download_media(message.photo.file_id)
        if custom_thumb_path:
            with open(custom_thumb_path, "rb") as f:
                raw = f.read()
            os.remove(custom_thumb_path)
            resized = _resize_thumb_high_quality(raw)
            print(f"[DirectLink] Custom thumbnail loaded ({custom_thumb_source}): {len(resized)} bytes")
            return resized
    except Exception as e:
        print(f"[DirectLink] Failed to download custom thumbnail: {e}")
    return None


async def process_direct_download(
    bot: Client,
    user_id: int,
    message: Message,
    status_msg: Message,
    url: Optional[str] = None,
    urls: Optional[List[str]] = None,
    skip_non_videos: bool = False,
    enable_caption: bool = False,
    exclude_words: Optional[str] = None,
    send_single: bool = False,
    slot_sid: Optional[str] = None,
    **kwargs: Any,
) -> None:
    """
    Execute direct HTTP/HTTPS link download(s) and upload to Telegram.

    Supports both single URL and multi-URL batches:
    - Multi-URL default: uploads all links and delivers media as album(s).
    - Multi-URL with ``send_single=True`` (/single): delivers each file as an
      individual message in order without grouping into an album.
    - ``enable_caption`` / ``exclude_words`` (chosen once at the prompt) apply
      to every video across all links.
    """
    from app.bot.main import (
        begin_process, get_process_slot, has_free_slot, is_cancelled,
        process_limit_message, process_cancel_keyboard, release_process,
    )
    
    user_id = user_id or message.from_user.id

    resolved_urls: List[str] = []
    if urls:
        resolved_urls = [u.strip() for u in urls if isinstance(u, str) and u.strip()]
    elif url:
        resolved_urls = [url.strip()] if isinstance(url, str) and url.strip() else []
    else:
        extra = kwargs.get("links") or kwargs.get("url")
        if isinstance(extra, (list, tuple)):
            resolved_urls = [u.strip() for u in extra if isinstance(u, str) and u.strip()]
        elif isinstance(extra, str) and extra.strip():
            resolved_urls = [extra.strip()]

    if not resolved_urls:
        if slot_sid:
            reserved_slot = get_process_slot(slot_sid)
            if reserved_slot is not None and not reserved_slot.started:
                release_process(reserved_slot)
        await safe_edit(status_msg, "❌ URL tidak sah.")
        return

    tracker: Optional[ProgressTracker] = None
    # Initialised here so the handler-level ``finally`` can always clean up the
    # downloaded — and possibly converted — temp video, whatever path we exit on.
    temp_video_path: Optional[str] = None

    user_client = await manager.get_client(user_id)
    if not user_client:
        if slot_sid:
            reserved_slot = get_process_slot(slot_sid)
            if reserved_slot is not None and not reserved_slot.started:
                release_process(reserved_slot)
        await safe_edit(status_msg, "❌ Sesi tidak sah. Sila login semula.")
        return

    # Adopt the slot reserved when the link was accepted (or reserve one now for
    # legacy callers). This also makes the slot the "current" one, so
    # is_cancelled() below reports the state of *this* job only.
    slot = begin_process(user_id, slot_sid, "direct", status_msg)
    if slot is None:
        if slot_sid and get_process_slot(slot_sid) is None:
            # Cancelled (🚫 button, /cancel) while the caption prompt was open.
            print(f"[DirectLink] job {slot_sid} was cancelled before it started")
            await safe_edit(status_msg, "🚫 **Proses dibatalkan.**")
        elif not has_free_slot(user_id):
            await safe_edit(status_msg, process_limit_message())
        return

    # One HTTP client per job: closing it when this job ends must never knock
    # out the session of a second job running for the same user.
    direct_client = DirectLinkClient()
    cancel_kb = process_cancel_keyboard(slot.sid)

    # Reuse the caption-prompt message as the progress message (it already
    # carries this job's 🚫 Batal button).
    if status_msg is None:
        status_msg = await message.reply_text("🔄 Sedang Diproses..")
    await safe_edit(
        status_msg, "🔄 Sedang Diproses..",
        reply_markup=cancel_kb,
    )
    slot.status_msg = status_msg

    try:
        is_premium = getattr(message.from_user, "is_premium", False) or False
        size_limit = MAX_FILE_SIZE_PREMIUM if is_premium else MAX_FILE_SIZE
        hard_limit = 10 * 1024 * 1024 * 1024  # 10 GB limit for archives

        # Get backup group peer once for the whole job
        try:
            backup_peer = await _get_backup_group_peer()
        except Exception as e:
            await safe_edit(status_msg, f"❌ Gagal mendapat backup group: {e}")
            return

        # Load user-provided custom thumbnail once if present
        custom_thumb_raw = await _load_custom_thumb_from_message(bot, message, status_msg)

        # ------------------------------------------------------------------
        # Single-link flow (preserves exact existing UX & messages)
        # ------------------------------------------------------------------
        if len(resolved_urls) == 1:
            single_url = resolved_urls[0]

            await safe_edit(status_msg, "🔍 Mengekstrak metadata URL...")
            try:
                metadata = await direct_client.resolve(single_url)
            except WarpProxyError as e:
                await safe_edit(status_msg, f"❌ {e}")
                return
            except Exception as e:
                await safe_edit(status_msg, f"❌ Tidak dapat mengakses URL: {e}")
                return

            file_size = metadata.get("size", 0)
            file_name = metadata.get("filename", "unknown_file")
            final_url = metadata.get("url", single_url)

            is_arch = is_archive(file_name)
            is_video = is_direct_video(file_name)

            if skip_non_videos and not is_arch and not is_video:
                await safe_edit(status_msg, "❌ Fail ini bukannya video. Melangkau (skip).")
                return

            if file_size > size_limit and not is_arch and not is_video:
                limit_gb = size_limit / (1024 * 1024 * 1024)
                actual_gb = file_size / (1024 * 1024 * 1024)
                user_type = "Premium" if is_premium else "Biasa"
                msg = (
                    f"❌ **Fail terlalu besar!**\n\n"
                    f"Had Maksimum: {limit_gb:.1f} GB\n"
                    f"Fail ini: {actual_gb:.2f} GB\n"
                    f"(User {user_type})"
                )
                await safe_edit(status_msg, msg)
                return

            if file_size > hard_limit and is_arch:
                limit_gb = hard_limit / (1024 * 1024 * 1024)
                actual_gb = file_size / (1024 * 1024 * 1024)
                msg = (
                    f"❌ **Fail terlalu besar!**\n\n"
                    f"Had Maksimum: {limit_gb:.1f} GB\n"
                    f"Fail ini: {actual_gb:.2f} GB\n"
                    f"(Saiz arkib melebihi had sistem 10GB)"
                )
                await safe_edit(status_msg, msg)
                return

            if is_arch:
                await _handle_archive(
                    bot, direct_client, backup_peer, message, status_msg,
                    user_id, final_url, file_name, file_size,
                    skip_non_videos=skip_non_videos,
                    is_premium=is_premium,
                    enable_caption=enable_caption,
                    exclude_words=exclude_words,
                    status_markup=cancel_kb,
                    send_single=send_single,
                )
                return

            tracker = ProgressTracker(
                status_msg, file_name, file_size,
                reply_markup=cancel_kb,
            )
            tracker.start()

            thumb_raw = custom_thumb_raw
            video_meta: Optional[Dict[str, int]] = None
            temp_video_path = None

            if is_video:
                try:
                    temp_video_path = await _download_video_to_temp(
                        direct_client, final_url, file_name, file_size,
                        on_download_chunk=tracker.add_downloaded,
                    )

                    if needs_mp4_conversion(file_name):
                        _conv = await convert_direct_video_to_mp4(
                            temp_video_path, file_name,
                            status_cb=lambda t: safe_edit(status_msg, t, reply_markup=cancel_kb),
                        )
                        if _conv.converted:
                            temp_video_path = _conv.path
                            file_name = _conv.name
                            file_size = _conv.size

                    video_meta = await _get_video_metadata(temp_video_path)
                    print(f"[DirectLink] Video metadata: {video_meta}")

                    actual_video_size = os.path.getsize(temp_video_path)
                    file_size = actual_video_size
                    tracker.file_name = file_name
                    tracker.file_size = file_size
                    tracker.downloaded = file_size

                    if actual_video_size > size_limit:
                        import math
                        target_part_size = int(size_limit * 0.95)
                        num_parts = math.ceil(actual_video_size / target_part_size)
                        total_duration = video_meta.get("duration", 0)
                        part_duration = total_duration / num_parts if total_duration > 0 else 3600

                        await tracker.stop()
                        await safe_edit(
                            status_msg,
                            f"✂️ Fail video melebihi had ({actual_video_size / (1024**3):.2f} GB > {size_limit / (1024**3):.1f} GB).\n"
                            f"Memotong video kepada {num_parts} bahagian…"
                        )

                        split_dir = tempfile.mkdtemp(prefix="direct_split_")
                        base_name, ext_str = os.path.splitext(file_name)
                        delivered_count = 0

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

                                ok = await _split_video_part(temp_video_path, start_sec, dur_sec, part_path)
                                if not ok:
                                    raise Exception(f"Gagal memotong bahagian {part_num}")

                                part_size = os.path.getsize(part_path)

                                if part_num == 1 and custom_thumb_raw:
                                    part_thumb = custom_thumb_raw
                                else:
                                    part_thumb = await _generate_video_thumb(part_path, int(dur_sec))

                                part_meta = await _get_video_metadata(part_path)

                                part_tracker = ProgressTracker(
                                    status_msg, part_filename, part_size,
                                    reply_markup=cancel_kb,
                                )
                                part_tracker.start()

                                part_streamer = FileStreamer(part_path, part_filename)

                                part_caption = generate_video_caption(part_filename, exclude_words) if enable_caption else None

                                msg_id, is_sent_to_bot = await _upload_file_to_backup(
                                    bot, user_client, backup_peer, part_streamer, part_filename, part_size,
                                    tracker=part_tracker,
                                    thumb_raw=part_thumb,
                                    video_meta=part_meta,
                                    caption=part_caption,
                                )

                                if hasattr(part_streamer, "close"):
                                    await part_streamer.close()

                                if not msg_id:
                                    await part_tracker.stop(f"❌ Gagal memuat naik bahagian {part_num}.")
                                    return

                                await part_tracker.stop(f"⬆️ Menghantar bahagian {part_num}/{num_parts}…")
                                delivered = await _send_to_user(bot, user_id, msg_id, is_sent_to_bot, caption=part_caption)

                                if delivered:
                                    delivered_count += 1
                                    try:
                                        channel_id_str = str(BACKUP_GROUP_ID).replace("-100", "")
                                        link = f"https://t.me/c/{channel_id_str}/{msg_id}" if not is_sent_to_bot else None
                                        await log_forward(
                                            message.from_user.username or "Unknown",
                                            msg_id,
                                            part_size,
                                            f"DirectLink/{part_filename}",
                                            link
                                        )
                                    except Exception as e:
                                        print(f"[DirectLink] Part logging error: {e}")

                                if os.path.exists(part_path):
                                    try:
                                        os.remove(part_path)
                                    except Exception:
                                        pass

                            if delivered_count == num_parts:
                                try:
                                    await status_msg.delete()
                                except Exception:
                                    pass
                            else:
                                await safe_edit(status_msg, f"⚠️ Selesai! {delivered_count}/{num_parts} bahagian berjaya dihantar.")
                            return
                        finally:
                            if os.path.exists(split_dir):
                                shutil.rmtree(split_dir, ignore_errors=True)
                    else:
                        duration = video_meta.get("duration", 0)
                        if not thumb_raw:
                            thumb_raw = await _generate_video_thumb(temp_video_path, duration)
                            if thumb_raw:
                                print(f"[DirectLink] Thumbnail generated: {len(thumb_raw)} bytes")
                        else:
                            print("[DirectLink] Skipping thumbnail generation, using custom thumbnail.")

                        streamer = FileStreamer(temp_video_path, file_name)
                except WarpProxyError:
                    raise
                except Exception as e:
                    print(f"[DirectLink] Video processing error: {e}")
                    await tracker.stop(f"❌ Ralat pemprosesan video: {e}")
                    if temp_video_path and os.path.exists(temp_video_path):
                        os.remove(temp_video_path)
                    return
            else:
                streamer = DirectLinkStreamer(
                    direct_client,
                    final_url,
                    file_size,
                    file_name,
                    on_download_chunk=tracker.add_downloaded,
                )

            video_caption = generate_video_caption(file_name, exclude_words) if (enable_caption and is_video) else None

            try:
                msg_id, is_sent_to_bot = await _upload_file_to_backup(
                    bot, user_client, backup_peer, streamer, file_name, file_size,
                    tracker=tracker,
                    thumb_raw=thumb_raw,
                    video_meta=video_meta,
                    caption=video_caption,
                )
            finally:
                if hasattr(streamer, "close"):
                    await streamer.close()

            if temp_video_path and os.path.exists(temp_video_path):
                try:
                    os.remove(temp_video_path)
                except Exception as e:
                    print(f"[DirectLink] Cleanup error: {e}")
                temp_video_path = None

            if not msg_id:
                await tracker.stop("❌ Gagal memuat naik ke grup sandaran.")
                return

            await tracker.stop("⬆️ Menghantar ke anda…")
            delivered = await _send_to_user(bot, user_id, msg_id, is_sent_to_bot, caption=video_caption)

            if delivered:
                try:
                    channel_id_str = str(BACKUP_GROUP_ID).replace("-100", "")
                    link = f"https://t.me/c/{channel_id_str}/{msg_id}" if not is_sent_to_bot else None
                    await log_forward(
                        message.from_user.username or "Unknown",
                        msg_id,
                        file_size,
                        f"DirectLink/{file_name}",
                        link
                    )
                except Exception as e:
                    print(f"[DirectLink] Logging error: {e}")

                try:
                    await status_msg.delete()
                except Exception:
                    pass
            else:
                await safe_edit(status_msg, "⚠️ Selesai! Fail telah dimuat naik ke grup sandaran tetapi gagal dihantar.")
            return

        # ------------------------------------------------------------------
        # Multi-link flow (album by default, individual messages with /single)
        # ------------------------------------------------------------------
        total_links = len(resolved_urls)
        ordered_bucket: List[Tuple[int, int, Tuple[int, str, str, int]]] = []
        delivered_count = 0
        skipped_count = 0
        errors: List[str] = []

        async def _flush_ordered_bucket() -> None:
            nonlocal delivered_count
            if not ordered_bucket:
                return
            ordered_bucket.sort(key=lambda entry: (entry[0], entry[1]))
            items = [entry[2] for entry in ordered_bucket]
            ordered_bucket.clear()
            sent_album_count, expected_album_count = await _deliver_to_user_multi(
                bot,
                user_id,
                items,
                status_msg,
                enable_caption=enable_caption,
                exclude_words=exclude_words,
                send_single=False,
                finalize_status=False,
                preserve_order=True,
            )
            delivered_count += sent_album_count
            if sent_album_count < expected_album_count:
                errors.append(
                    f"{expected_album_count - sent_album_count} fail gagal dihantar ke anda"
                )

        for link_idx, current_url in enumerate(resolved_urls, 1):
            if is_cancelled(user_id):
                raise asyncio.CancelledError()

            await safe_edit(
                status_msg,
                f"🔍 [{link_idx}/{total_links}] Mengekstrak metadata URL...",
                reply_markup=cancel_kb,
            )

            try:
                metadata = await direct_client.resolve(current_url)
            except (asyncio.CancelledError, WarpProxyError):
                raise
            except Exception as e:
                errors.append(f"Pautan {link_idx}: {e}")
                continue

            file_size = metadata.get("size", 0)
            file_name = metadata.get("filename", "unknown_file")
            final_url = metadata.get("url", current_url)

            is_arch = is_archive(file_name)
            is_video = is_direct_video(file_name)

            if skip_non_videos and not is_arch and not is_video:
                skipped_count += 1
                continue

            if file_size > size_limit and not is_arch and not is_video:
                limit_gb = size_limit / (1024 * 1024 * 1024)
                actual_gb = file_size / (1024 * 1024 * 1024)
                errors.append(f"Pautan {link_idx} (`{file_name}`): terlalu besar ({actual_gb:.2f} GB > {limit_gb:.1f} GB)")
                continue

            if file_size > hard_limit and is_arch:
                actual_gb = file_size / (1024 * 1024 * 1024)
                errors.append(f"Pautan {link_idx} (`{file_name}`): arkib melebihi 10 GB ({actual_gb:.2f} GB)")
                continue

            try:
                if is_arch:
                    if send_single:
                        arch_count = await _handle_archive(
                            bot, direct_client, backup_peer, message, status_msg,
                            user_id, final_url, file_name, file_size,
                            skip_non_videos=skip_non_videos,
                            is_premium=is_premium,
                            enable_caption=enable_caption,
                            exclude_words=exclude_words,
                            status_markup=cancel_kb,
                            send_single=True,
                            collect_into=None,
                            finalize_status=False,
                        )
                        if arch_count > 0:
                            delivered_count += arch_count
                        else:
                            errors.append(f"Pautan {link_idx} (`{file_name}`): tiada media berjaya dimuat naik daripada arkib")
                    else:
                        arch_items: List[Tuple[int, str, str, int]] = []
                        arch_count = await _handle_archive(
                            bot, direct_client, backup_peer, message, status_msg,
                            user_id, final_url, file_name, file_size,
                            skip_non_videos=skip_non_videos,
                            is_premium=is_premium,
                            enable_caption=enable_caption,
                            exclude_words=exclude_words,
                            status_markup=cancel_kb,
                            send_single=False,
                            collect_into=arch_items,
                            finalize_status=False,
                        )
                        for sub_idx, item in enumerate(arch_items):
                            ordered_bucket.append((link_idx, sub_idx, item))
                        if arch_count == 0:
                            errors.append(f"Pautan {link_idx} (`{file_name}`): tiada media berjaya dimuat naik daripada arkib")
                    continue

                tracker = ProgressTracker(
                    status_msg, file_name, file_size,
                    file_index=link_idx,
                    file_total=total_links,
                    reply_markup=cancel_kb,
                )
                tracker.start()

                thumb_raw = custom_thumb_raw
                video_meta = None

                if is_video:
                    temp_video_path = await _download_video_to_temp(
                        direct_client, final_url, file_name, file_size,
                        on_download_chunk=tracker.add_downloaded,
                    )

                    if needs_mp4_conversion(file_name):
                        _conv = await convert_direct_video_to_mp4(
                            temp_video_path, file_name,
                            status_cb=lambda t, _i=link_idx, _n=total_links: safe_edit(
                                status_msg, f"[{_i}/{_n}] {t}", reply_markup=cancel_kb
                            ),
                        )
                        if _conv.converted:
                            temp_video_path = _conv.path
                            file_name = _conv.name
                            file_size = _conv.size

                    video_meta = await _get_video_metadata(temp_video_path)
                    actual_video_size = os.path.getsize(temp_video_path)
                    file_size = actual_video_size
                    tracker.file_name = file_name
                    tracker.file_size = file_size
                    tracker.downloaded = file_size

                    if actual_video_size > size_limit:
                        import math
                        target_part_size = int(size_limit * 0.95)
                        num_parts = math.ceil(actual_video_size / target_part_size)
                        total_duration = video_meta.get("duration", 0)
                        part_duration = total_duration / num_parts if total_duration > 0 else 3600

                        await tracker.stop()
                        tracker = None
                        await safe_edit(
                            status_msg,
                            f"✂️ [{link_idx}/{total_links}] Fail video melebihi had. Memotong kepada {num_parts} bahagian…",
                            reply_markup=cancel_kb,
                        )

                        split_dir = tempfile.mkdtemp(prefix="direct_split_")
                        base_name, ext_str = os.path.splitext(file_name)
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

                                ok = await _split_video_part(temp_video_path, start_sec, dur_sec, part_path)
                                if not ok:
                                    errors.append(f"Pautan {link_idx}: gagal memotong bahagian {part_num}")
                                    continue

                                part_size = os.path.getsize(part_path)
                                if part_num == 1 and custom_thumb_raw:
                                    part_thumb = custom_thumb_raw
                                else:
                                    part_thumb = await _generate_video_thumb(part_path, int(dur_sec))
                                part_meta = await _get_video_metadata(part_path)

                                # Flush earlier bucket items before a >2 GB user_client
                                # upload (which delivers immediately to the user's chat).
                                if not send_single and part_size > BOT_MAX_UPLOAD and ordered_bucket:
                                    await _flush_ordered_bucket()

                                part_tracker = ProgressTracker(
                                    status_msg, part_filename, part_size,
                                    file_index=link_idx,
                                    file_total=total_links,
                                    reply_markup=cancel_kb,
                                )
                                part_tracker.start()
                                part_streamer = FileStreamer(part_path, part_filename)
                                part_caption = generate_video_caption(part_filename, exclude_words) if enable_caption else None

                                try:
                                    msg_id, is_sent_to_bot = await _upload_file_to_backup(
                                        bot, user_client, backup_peer, part_streamer, part_filename, part_size,
                                        tracker=part_tracker,
                                        thumb_raw=part_thumb,
                                        video_meta=part_meta,
                                        caption=part_caption,
                                    )
                                finally:
                                    if hasattr(part_streamer, "close"):
                                        await part_streamer.close()
                                    await part_tracker.stop()

                                if os.path.exists(part_path):
                                    try:
                                        os.remove(part_path)
                                    except OSError:
                                        pass

                                if not msg_id:
                                    errors.append(f"Pautan {link_idx}: gagal muat naik bahagian {part_num}")
                                    continue

                                try:
                                    channel_id_str = str(BACKUP_GROUP_ID).replace("-100", "")
                                    link_str = f"https://t.me/c/{channel_id_str}/{msg_id}" if not is_sent_to_bot else None
                                    await log_forward(
                                        message.from_user.username or "Unknown",
                                        msg_id,
                                        part_size,
                                        f"DirectLink/{part_filename}",
                                        link_str,
                                    )
                                except Exception as e:
                                    print(f"[DirectLink] Part logging error: {e}")

                                if send_single:
                                    delivered = await _send_to_user(bot, user_id, msg_id, is_sent_to_bot, caption=part_caption)
                                    if delivered:
                                        delivered_count += 1
                                    else:
                                        errors.append(f"Pautan {link_idx}: gagal hantar bahagian {part_num}")
                                else:
                                    if is_sent_to_bot:
                                        delivered_count += 1
                                    else:
                                        ordered_bucket.append((link_idx, part_num, (msg_id, "video", part_filename, part_size)))
                        finally:
                            if os.path.exists(split_dir):
                                shutil.rmtree(split_dir, ignore_errors=True)
                            if temp_video_path and os.path.exists(temp_video_path):
                                try:
                                    os.remove(temp_video_path)
                                except OSError:
                                    pass
                                temp_video_path = None
                        continue

                    duration = video_meta.get("duration", 0)
                    if not thumb_raw:
                        thumb_raw = await _generate_video_thumb(temp_video_path, duration)
                    streamer = FileStreamer(temp_video_path, file_name)
                else:
                    streamer = DirectLinkStreamer(
                        direct_client,
                        final_url,
                        file_size,
                        file_name,
                        on_download_chunk=tracker.add_downloaded,
                    )

                # Flush earlier bucket items before a >2 GB user_client upload
                # (which delivers immediately to the user's chat) so the user
                # receives every link in exact message arrangement.
                if not send_single and file_size > BOT_MAX_UPLOAD and ordered_bucket:
                    await _flush_ordered_bucket()

                video_caption = generate_video_caption(file_name, exclude_words) if (enable_caption and is_video) else None
                try:
                    msg_id, is_sent_to_bot = await _upload_file_to_backup(
                        bot, user_client, backup_peer, streamer, file_name, file_size,
                        tracker=tracker,
                        thumb_raw=thumb_raw,
                        video_meta=video_meta,
                        caption=video_caption,
                    )
                finally:
                    if hasattr(streamer, "close"):
                        await streamer.close()
                    if tracker:
                        await tracker.stop()
                        tracker = None

                if temp_video_path and os.path.exists(temp_video_path):
                    try:
                        os.remove(temp_video_path)
                    except OSError as e:
                        print(f"[DirectLink] Cleanup error: {e}")
                    temp_video_path = None

                if not msg_id:
                    errors.append(f"Pautan {link_idx} (`{file_name}`): gagal memuat naik ke grup sandaran")
                    continue

                try:
                    channel_id_str = str(BACKUP_GROUP_ID).replace("-100", "")
                    link_str = f"https://t.me/c/{channel_id_str}/{msg_id}" if not is_sent_to_bot else None
                    await log_forward(
                        message.from_user.username or "Unknown",
                        msg_id,
                        file_size,
                        f"DirectLink/{file_name}",
                        link_str,
                    )
                except Exception as e:
                    print(f"[DirectLink] Logging error: {e}")

                if send_single:
                    delivered = await _send_to_user(bot, user_id, msg_id, is_sent_to_bot, caption=video_caption)
                    if delivered:
                        delivered_count += 1
                    else:
                        errors.append(f"Pautan {link_idx} (`{file_name}`): gagal dihantar ke anda")
                    if link_idx < total_links:
                        await asyncio.sleep(0.5)
                else:
                    if is_sent_to_bot:
                        delivered_count += 1
                    else:
                        ordered_bucket.append((link_idx, 0, (msg_id, _classify(file_name), file_name, file_size)))

            except (asyncio.CancelledError, SessionInvalidError, WarpProxyError):
                raise
            except Exception as e:
                print(f"[DirectLink] Error processing link {link_idx}/{total_links}: {e}")
                if tracker:
                    await tracker.stop()
                    tracker = None
                if temp_video_path and os.path.exists(temp_video_path):
                    try:
                        os.remove(temp_video_path)
                    except OSError:
                        pass
                    temp_video_path = None
                errors.append(f"Pautan {link_idx}: {e}")
                continue

        # Deliver collected files as ordered album(s) when not in /single mode
        if not send_single and ordered_bucket:
            await _flush_ordered_bucket()

        # Finalize multi-link status message
        if delivered_count > 0 and not errors and skipped_count == 0:
            try:
                await status_msg.delete()
            except Exception:
                pass
        elif delivered_count == 0:
            if skipped_count > 0 and not errors:
                await safe_edit(
                    status_msg,
                    "❌ Tiada fail video dijumpai daripada pautan yang dihantar (`/skip` aktif).",
                )
            else:
                lines = ["❌ **Semua pautan gagal diproses.**"]
                if skipped_count > 0:
                    lines.append(f"⏭ Dilangkau (`/skip`): {skipped_count}")
                if errors:
                    lines.append("")
                    lines.extend(f"• {err}" for err in errors[:5])
                    if len(errors) > 5:
                        lines.append(f"• …dan {len(errors) - 5} lagi ralat")
                await safe_edit(status_msg, "\n".join(lines))
        else:
            lines = [f"⚠️ **Selesai!** {delivered_count} fail berjaya dihantar."]
            if skipped_count > 0:
                lines.append(f"⏭ Dilangkau (`/skip`): {skipped_count}")
            if errors:
                lines.append(f"❌ Gagal: {len(errors)}")
                lines.append("")
                lines.extend(f"• {err}" for err in errors[:5])
                if len(errors) > 5:
                    lines.append(f"• …dan {len(errors) - 5} lagi ralat")
            await safe_edit(status_msg, "\n".join(lines))

    except asyncio.CancelledError:
        if tracker:
            await tracker.stop("❌ Dibatalkan oleh pengguna.")
        else:
            await safe_edit(status_msg, "❌ Dibatalkan oleh pengguna.")
    except SessionInvalidError as e:
        # The user's saved session is dead (revoked/deactivated/etc).
        # The session has already been invalidated inside _upload_file_to_backup.
        # Tell the user to re-login and abort — do NOT retry.
        print(f"[DirectLink] Session invalid for user {user_id}: {e}")
        if tracker:
            await tracker.stop("❌ Sesi anda telah tamat. Sila /start dan login semula.")
        else:
            await safe_edit(status_msg, "❌ Sesi anda telah tamat. Sila /start dan login semula.")
    except WarpProxyError as e:
        print(f"[DirectLink] WARP proxy error for user {user_id}: {e}")
        if tracker:
            await tracker.stop(f"❌ {e}")
        else:
            try:
                await safe_edit(status_msg, f"❌ {e}")
            except Exception:
                pass
    except Exception as e:
        print(f"[DirectLink] Handler error: {e}")
        import traceback
        traceback.print_exc()
        if tracker:
            await tracker.stop(f"❌ Ralat: {e}")
        else:
            try:
                await safe_edit(status_msg, f"❌ Ralat: {e}")
            except Exception:
                pass
    finally:
        if tracker:
            await tracker.stop()
        # Release this job's slot only — a second job of the same user keeps its
        # own slot, cancellation state and HTTP session.
        release_process(slot)
        # 🧹 Always remove the downloaded (and possibly MKV→MP4 converted) temp
        # video. This runs on EVERY exit path — success, multi-part split return,
        # cancellation, invalid session and unexpected errors — which is what
        # stops converted MP4s from piling up in the temp directory.
        if temp_video_path and os.path.exists(temp_video_path):
            try:
                os.remove(temp_video_path)
            except OSError as e:
                print(f"[DirectLink] Temp video cleanup error: {e}")
        await direct_client.close()
        await clear_reply_markup(status_msg)

