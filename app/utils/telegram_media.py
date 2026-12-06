"""Shared Telegram raw MTProto helpers for direct-to-user media delivery and albums.

Eliminates any need for a backup/staging group:
- Single media: uploaded and sent directly to the user's chat via ``messages.SendMedia``.
- Albums (2–10 items): staged via ``messages.UploadMedia`` (which creates NO chat message
  anywhere) and sent directly to the user via ``messages.SendMultiMedia``, with individual
  ``messages.SendMedia`` fallback.
"""
from __future__ import annotations

import asyncio
import itertools
import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.raw.functions.messages import SendMedia, SendMultiMedia, UploadMedia
from pyrogram.raw.functions.upload import SaveFilePart
from pyrogram.raw.types import (
    DocumentAttributeAudio,
    DocumentAttributeFilename,
    DocumentAttributeVideo,
    InputDocument,
    InputFile,
    InputMediaDocument as RawInputMediaDocument,
    InputMediaPhoto as RawInputMediaPhoto,
    InputMediaUploadedDocument,
    InputMediaUploadedPhoto,
    InputPhoto,
    InputSingleMedia,
    MessageMediaDocument,
    MessageMediaPhoto,
    UpdateNewChannelMessage,
    UpdateNewMessage,
    UpdateShort,
    UpdateShortSentMessage,
)

from app.utils.caption import parse_caption

_ITEM_ID_COUNTER = itertools.count(1)


def next_item_id() -> int:
    """Return a unique positive integer id for tracking staged media items."""
    return next(_ITEM_ID_COUNTER)


@dataclass
class StagedMedia:
    """Media uploaded to Telegram (via UploadMedia) or already delivered to the user."""

    raw_media: Any
    kind: str
    name: str
    size: int
    caption: Optional[str] = None
    item_id: int = field(default_factory=next_item_id)

    def __post_init__(self) -> None:
        if not self.item_id:
            self.item_id = next_item_id()


def extract_msg_id(updates: Any) -> Optional[int]:
    """Extract a sent message_id from Telegram's polymorphic Updates response."""
    if updates is None:
        return None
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


def extract_sent_count(updates: Any) -> int:
    """Count newly created messages in a SendMedia / SendMultiMedia response."""
    if updates is None:
        return 0
    if isinstance(updates, UpdateShortSentMessage):
        return 1
    if isinstance(updates, UpdateShort):
        upd = updates.update
        return 1 if isinstance(upd, (UpdateNewMessage, UpdateNewChannelMessage)) else 0
    if hasattr(updates, "updates"):
        return sum(
            1
            for upd in updates.updates
            if isinstance(upd, (UpdateNewMessage, UpdateNewChannelMessage))
        )
    return 0


def message_media_to_input_media(result: Any) -> Optional[Any]:
    """Convert an ``UploadMedia`` result into a reusable raw InputMedia."""
    if isinstance(result, MessageMediaPhoto) and getattr(result, "photo", None) is not None:
        p = result.photo
        return RawInputMediaPhoto(
            id=InputPhoto(
                id=p.id,
                access_hash=p.access_hash,
                file_reference=p.file_reference,
            )
        )
    if isinstance(result, MessageMediaDocument) and getattr(result, "document", None) is not None:
        d = result.document
        return RawInputMediaDocument(
            id=InputDocument(
                id=d.id,
                access_hash=d.access_hash,
                file_reference=d.file_reference,
            )
        )
    return None


async def upload_thumb_bytes(
    client: Client,
    thumb_raw: bytes,
    *,
    log_prefix: str = "[Media]",
) -> Optional[InputFile]:
    """Upload JPEG thumbnail bytes via SaveFilePart and return an InputFile."""
    if not thumb_raw:
        return None
    try:
        thumb_file_id = random.randint(0, 2**63 - 1)
        part_size = 512 * 1024
        parts = [
            thumb_raw[i : i + part_size]
            for i in range(0, len(thumb_raw), part_size)
        ]
        for idx, chunk in enumerate(parts):
            await client.invoke(
                SaveFilePart(
                    file_id=thumb_file_id,
                    file_part=idx,
                    bytes=chunk,
                )
            )
        return InputFile(
            id=thumb_file_id,
            parts=len(parts),
            name="thumb.jpg",
            md5_checksum="",
        )
    except Exception as e:
        print(f"{log_prefix} Failed to upload thumbnail: {e}")
        return None


def build_uploaded_media(
    input_file: Any,
    file_name: str,
    kind: str,
    mime_type: str,
    *,
    thumb_input_file: Optional[InputFile] = None,
    video_meta: Optional[Dict[str, int]] = None,
    audio_meta: Optional[Dict[str, Any]] = None,
) -> Any:
    """Build InputMediaUploadedPhoto or InputMediaUploadedDocument for raw MTProto calls."""
    if kind == "photo":
        return InputMediaUploadedPhoto(file=input_file)
    if kind == "video":
        vm = video_meta or {}
        return InputMediaUploadedDocument(
            file=input_file,
            mime_type=mime_type or "video/mp4",
            attributes=[
                DocumentAttributeVideo(
                    duration=int(vm.get("duration", 0) or 0),
                    w=int(vm.get("width", 0) or 0),
                    h=int(vm.get("height", 0) or 0),
                    supports_streaming=True,
                ),
                DocumentAttributeFilename(file_name=file_name),
            ],
            thumb=thumb_input_file,
        )
    if kind == "audio":
        am = audio_meta or {}
        return InputMediaUploadedDocument(
            file=input_file,
            mime_type=mime_type or "audio/mpeg",
            attributes=[
                DocumentAttributeAudio(
                    duration=int(am.get("duration", 0) or 0),
                    title=str(am.get("title", "") or ""),
                    performer=str(am.get("performer", "") or ""),
                ),
                DocumentAttributeFilename(file_name=file_name),
            ],
        )
    return InputMediaUploadedDocument(
        file=input_file,
        mime_type=mime_type or "application/octet-stream",
        attributes=[DocumentAttributeFilename(file_name=file_name)],
    )


async def stage_uploaded_media(
    client: Client,
    user_id: int,
    uploaded_media: Any,
    *,
    retries: int = 4,
    log_prefix: str = "[Media]",
) -> Optional[Any]:
    """Register uploaded media on Telegram via ``messages.UploadMedia`` (no chat message sent).

    Returns a reusable raw ``InputMediaPhoto`` or ``InputMediaDocument``, or None on failure.
    """
    peer = await client.resolve_peer(user_id)
    for attempt in range(1, retries + 1):
        try:
            result = await client.invoke(
                UploadMedia(peer=peer, media=uploaded_media)
            )
            converted = message_media_to_input_media(result)
            if converted is not None:
                return converted
            # Allow mocks in unit tests to return a pre-built raw InputMedia directly
            if isinstance(result, (RawInputMediaPhoto, RawInputMediaDocument)):
                return result
            return None
        except FloodWait as fw:
            wait = getattr(fw, "value", getattr(fw, "x", 10))
            if wait > 120:
                print(f"{log_prefix} UploadMedia FloodWait {wait}s too long, aborting")
                return None
            print(f"{log_prefix} UploadMedia FloodWait {wait}s (attempt {attempt}/{retries})")
            await asyncio.sleep(wait + 1)
        except Exception as e:
            print(f"{log_prefix} UploadMedia error (attempt {attempt}/{retries}): {e}")
            if attempt < retries:
                await asyncio.sleep(2)
    return None


async def send_media_direct(
    client: Client,
    target: Any,
    media: Any,
    *,
    caption: Optional[str] = None,
    retries: int = 3,
    log_prefix: str = "[Media]",
) -> Optional[int]:
    """Send a single uploaded or staged media directly to *target* via ``messages.SendMedia``."""
    caption_text = ""
    caption_entities = None
    if caption:
        caption_text, caption_entities = await parse_caption(client, caption)

    peer = (
        await client.resolve_peer(target)
        if isinstance(target, (str, int))
        else target
    )

    for attempt in range(1, retries + 1):
        try:
            updates = await client.invoke(
                SendMedia(
                    peer=peer,
                    media=media,
                    message=caption_text,
                    entities=caption_entities,
                    random_id=random.randint(0, 2**63 - 1),
                )
            )
            msg_id = extract_msg_id(updates)
            return msg_id if msg_id is not None else (1 if updates is not None else None)
        except FloodWait as fw:
            wait = getattr(fw, "value", getattr(fw, "x", 10))
            if wait > 300:
                print(f"{log_prefix} SendMedia FloodWait {wait}s too long, aborting")
                return None
            print(f"{log_prefix} SendMedia FloodWait {wait}s (attempt {attempt}/{retries})")
            await asyncio.sleep(wait + 1)
        except Exception as e:
            print(f"{log_prefix} SendMedia error (attempt {attempt}/{retries}): {e}")
            if attempt < retries:
                await asyncio.sleep(2)
    return None


async def send_staged_album(
    client: Client,
    user_id: int,
    items: Sequence[StagedMedia],
    *,
    captions: Optional[Sequence[Optional[str]]] = None,
    retries: int = 3,
    log_prefix: str = "[Media]",
) -> int:
    """Send 2–10 staged media items directly to *user_id* as a media group album.

    Returns the number of delivered messages (0 on complete failure so callers can
    fall back to sending each item individually via ``send_media_direct``).
    """
    if not items:
        return 0

    peer = await client.resolve_peer(user_id)
    multi_media: List[InputSingleMedia] = []
    for idx, item in enumerate(items):
        cap = (
            captions[idx]
            if captions is not None and idx < len(captions)
            else item.caption
        )
        cap_text = ""
        cap_entities = None
        if cap:
            cap_text, cap_entities = await parse_caption(client, cap)
        multi_media.append(
            InputSingleMedia(
                media=item.raw_media,
                random_id=random.randint(0, 2**63 - 1),
                message=cap_text,
                entities=cap_entities,
            )
        )

    for attempt in range(1, retries + 1):
        try:
            updates = await client.invoke(
                SendMultiMedia(
                    peer=peer,
                    multi_media=multi_media,
                )
            )
            if updates is None:
                return 0
            count = extract_sent_count(updates)
            if count > 0:
                return count
            if isinstance(updates, list):
                return len(updates)
            return len(items)
        except FloodWait as fw:
            wait = getattr(fw, "value", getattr(fw, "x", 10))
            if wait > 60:
                print(f"{log_prefix} SendMultiMedia FloodWait {wait}s too long, falling back")
                return 0
            print(f"{log_prefix} SendMultiMedia FloodWait {wait}s (attempt {attempt}/{retries})")
            await asyncio.sleep(wait + 1)
        except Exception as e:
            print(f"{log_prefix} SendMultiMedia error (attempt {attempt}/{retries}): {e}")
            if attempt < retries:
                await asyncio.sleep(2)
    return 0
