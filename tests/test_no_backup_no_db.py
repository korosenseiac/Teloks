"""Tests verifying removal of backup group and database/info collection, plus local session store and direct media helpers."""
from __future__ import annotations

import asyncio
import os
import re
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0123456789abcdef0123456789abcdef")
os.environ.setdefault("BOT_TOKEN", "123456:TEST_TOKEN_DO_NOT_USE")

from pyrogram.errors import FloodWait
from pyrogram.raw.types import (
    Document,
    InputMediaDocument as RawInputMediaDocument,
    InputMediaPhoto as RawInputMediaPhoto,
    MessageMediaDocument,
    MessageMediaPhoto,
    Photo,
    UpdateNewMessage,
    UpdateShortSentMessage,
)

import app.config as app_config
from app.bot import auth as bot_auth
from app.bot import main as bot_main
from app.bot import session_store
from app.utils import telegram_media


class TestLocalSessionStore(unittest.IsolatedAsyncioTestCase):
    async def test_save_get_update_delete_and_corrupt_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            store_path = os.path.join(tmp, "sessions", "user_sessions.json")
            with patch.object(app_config, "USER_SESSIONS_FILE", store_path):
                self.assertIsNone(await session_store.get_user_session(1001))

                await session_store.save_user_session(1001, "sess_a", 12345, "hash_a")
                got = await session_store.get_user_session(1001)
                self.assertEqual(
                    got,
                    {
                        "user_id": 1001,
                        "session_string": "sess_a",
                        "api_id": 12345,
                        "api_hash": "hash_a",
                    },
                )

                # Update existing user and save another concurrently
                await asyncio.gather(
                    session_store.save_user_session(1001, "sess_b", 12345, "hash_b"),
                    session_store.save_user_session(2002, "sess_2", 67890, "hash_2"),
                )
                self.assertEqual((await session_store.get_user_session(1001))["session_string"], "sess_b")
                self.assertEqual((await session_store.get_user_session(2002))["session_string"], "sess_2")

                # Delete one user without touching the other
                await session_store.delete_user_session(1001)
                self.assertIsNone(await session_store.get_user_session(1001))
                self.assertIsNotNone(await session_store.get_user_session(2002))

                # Corrupt JSON recovers cleanly instead of crashing
                with open(store_path, "w", encoding="utf-8") as fh:
                    fh.write("{not valid json")
                self.assertIsNone(await session_store.get_user_session(2002))


class TestDirectTelegramMediaHelpers(unittest.IsolatedAsyncioTestCase):
    async def test_stage_uploaded_media_photo_and_document(self):
        fake_photo = MagicMock(spec=Photo)
        fake_photo.id = 111
        fake_photo.access_hash = 222
        fake_photo.file_reference = b"ref_p"

        fake_doc = MagicMock(spec=Document)
        fake_doc.id = 333
        fake_doc.access_hash = 444
        fake_doc.file_reference = b"ref_d"

        client = MagicMock()
        client.resolve_peer = AsyncMock(return_value=MagicMock())
        client.invoke = AsyncMock(
            side_effect=[
                MessageMediaPhoto(photo=fake_photo),
                MessageMediaDocument(document=fake_doc),
            ]
        )

        res_photo = await telegram_media.stage_uploaded_media(client, 42, MagicMock())
        self.assertIsInstance(res_photo, RawInputMediaPhoto)
        self.assertEqual(res_photo.id.id, 111)
        self.assertEqual(res_photo.id.access_hash, 222)

        res_doc = await telegram_media.stage_uploaded_media(client, 42, MagicMock())
        self.assertIsInstance(res_doc, RawInputMediaDocument)
        self.assertEqual(res_doc.id.id, 333)
        self.assertEqual(res_doc.id.access_hash, 444)

    async def test_send_media_direct_with_caption_and_floodwait_retry(self):
        client = MagicMock()
        client.resolve_peer = AsyncMock(return_value=MagicMock())
        client.parser = MagicMock()
        client.parser.parse = AsyncMock(return_value={"message": "hello", "entities": []})

        fw = FloodWait(value=1)
        sent = MagicMock(spec=UpdateShortSentMessage)
        sent.id = 777
        client.invoke = AsyncMock(side_effect=[fw, sent])

        with patch.object(telegram_media.asyncio, "sleep", new=AsyncMock()):
            msg_id = await telegram_media.send_media_direct(
                client, 99, MagicMock(), caption="<b>hello</b>"
            )
        self.assertEqual(msg_id, 777)
        self.assertEqual(client.invoke.await_count, 2)

    async def test_send_staged_album_counts_messages_and_handles_failure(self):
        client = MagicMock()
        client.resolve_peer = AsyncMock(return_value=MagicMock())
        client.parser = MagicMock()
        client.parser.parse = AsyncMock(return_value={"message": "cap", "entities": []})

        upd1 = MagicMock(spec=UpdateNewMessage)
        upd2 = MagicMock(spec=UpdateNewMessage)
        updates_resp = MagicMock()
        updates_resp.updates = [upd1, upd2]
        client.invoke = AsyncMock(return_value=updates_resp)

        items = [
            telegram_media.StagedMedia(raw_media=MagicMock(), kind="photo", name="a.jpg", size=10),
            telegram_media.StagedMedia(raw_media=MagicMock(), kind="video", name="b.mp4", size=20),
        ]
        sent = await telegram_media.send_staged_album(
            client, 99, items, captions=[None, "<b>cap</b>"]
        )
        self.assertEqual(sent, 2)

        # Complete failure returns 0 so callers fall back to single sends
        client.invoke = AsyncMock(side_effect=RuntimeError("boom"))
        with patch.object(telegram_media.asyncio, "sleep", new=AsyncMock()):
            sent_fail = await telegram_media.send_staged_album(client, 99, items, retries=2)
        self.assertEqual(sent_fail, 0)


class TestNoProfileAndNoDbAudit(unittest.IsolatedAsyncioTestCase):
    async def test_finalize_login_completes_without_profile_prompt(self):
        with tempfile.TemporaryDirectory() as tmp:
            store_path = os.path.join(tmp, "sessions", "user_sessions.json")
            temp_client = MagicMock()
            temp_client.export_session_string = AsyncMock(return_value="exported_sess")
            temp_client.disconnect = AsyncMock()
            msg = MagicMock()
            msg.reply_text = AsyncMock()

            state = {"data": {"api_id": 12345, "api_hash": "hash123"}}
            with patch.object(app_config, "USER_SESSIONS_FILE", store_path):
                await bot_auth.finalize_login(555, msg, temp_client, state)
                saved = await session_store.get_user_session(555)

            self.assertIsNotNone(saved)
            self.assertEqual(saved["session_string"], "exported_sess")
            msg.reply_text.assert_awaited_once()
            reply_text = msg.reply_text.call_args.args[0]
            self.assertIn("Login Berjaya", reply_text)
            self.assertNotIn("jantina", reply_text.lower())
            self.assertNotIn("profile", reply_text.lower())

    async def test_start_handler_works_without_db_or_profile(self):
        with tempfile.TemporaryDirectory() as tmp:
            store_path = os.path.join(tmp, "sessions", "user_sessions.json")
            msg = MagicMock()
            msg.from_user = MagicMock(id=888, username="tester")
            msg.reply_text = AsyncMock()

            with patch.object(app_config, "USER_SESSIONS_FILE", store_path):
                # Logged out
                await bot_main.start_handler(MagicMock(), msg)
                self.assertIn("login", msg.reply_text.call_args.args[0].lower())

                # Logged in -> directly shows ready message (no profile setup)
                await session_store.save_user_session(888, "sess_888", 12345, "hash888")
                await bot_main.start_handler(MagicMock(), msg)
                reply = msg.reply_text.call_args.args[0]
                self.assertIn("Dah login", reply)
                self.assertNotIn("profile belum lengkap", reply.lower())

    def test_no_database_or_backup_group_references_in_app(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.assertFalse(os.path.exists(os.path.join(root, "app", "database")))

        forbidden = re.compile(
            r"app\.database|\bmotor\b|MONGO_URI|BACKUP_GROUP_ID|backup_group|"
            r"log_forward|add_user|user_profile|checkgroup"
        )
        targets = [os.path.join(root, "main.py"), os.path.join(root, "requirements.txt")]
        for dirpath, _, filenames in os.walk(os.path.join(root, "app")):
            if "__pycache__" in dirpath:
                continue
            for fname in filenames:
                if fname.endswith(".py"):
                    targets.append(os.path.join(dirpath, fname))

        offenders = []
        for path in targets:
            with open(path, "r", encoding="utf-8") as fh:
                for lineno, line in enumerate(fh, 1):
                    if forbidden.search(line):
                        offenders.append(f"{os.path.relpath(path, root)}:{lineno}: {line.strip()}")
        self.assertEqual(offenders, [], "Found forbidden DB/backup references:\n" + "\n".join(offenders))


if __name__ == "__main__":
    unittest.main()
