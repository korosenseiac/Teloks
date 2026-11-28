"""Unit & integration tests for Direct multi-link downloads, /single modifier, and one-time caption flow."""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

os.environ.setdefault("MONGO_URI", "mongodb://127.0.0.1:27017/telegram_forwarder_test")
os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0123456789abcdef0123456789abcdef")
os.environ.setdefault("BOT_TOKEN", "123456:TEST_TOKEN_DO_NOT_USE")

from pyrogram.enums import ParseMode
from pyrogram.types import InputMediaPhoto, InputMediaVideo

from app.bot import main as bot_main
from app.bot import process_registry
from app.direct import handler as direct_handler
from app.hls import handler as hls_handler
from app.utils import caption as caption_mod
from app.utils.media import SINGLE_PATTERN


_REAL_SLEEP = asyncio.sleep


async def _yield_sleep(_seconds: float = 0) -> None:
    await _REAL_SLEEP(0)


def _make_user_message(user_id: int, text: str, username: str = "tester", is_premium: bool = False):
    msg = MagicMock()
    msg.id = 100
    msg.text = text
    msg.caption = None
    msg.photo = None
    msg.document = None
    msg.from_user = MagicMock(id=user_id, username=username, is_premium=is_premium)
    reply_msg = MagicMock()
    reply_msg.id = 200
    reply_msg.edit = AsyncMock()
    reply_msg.edit_text = AsyncMock()
    reply_msg.delete = AsyncMock()
    reply_msg.chat = MagicMock()
    reply_msg.chat.send_action = AsyncMock()
    msg.reply_text = AsyncMock(return_value=reply_msg)
    return msg, reply_msg


def _make_backup_msg(mid: int, kind: str):
    m = MagicMock()
    m.id = mid
    m.empty = False
    m.photo = MagicMock(file_id=f"photo_fid_{mid}") if kind == "photo" else None
    m.video = MagicMock(file_id=f"video_fid_{mid}") if kind == "video" else None
    m.document = MagicMock(file_id=f"doc_fid_{mid}") if kind not in ("photo", "video") else None
    return m


class TestSinglePatternAndUrlExtraction(unittest.TestCase):
    def test_single_pattern_matching(self):
        self.assertIsNotNone(SINGLE_PATTERN.search("/single https://example.com/a.mp4"))
        self.assertIsNotNone(SINGLE_PATTERN.search("https://example.com/a.mp4\n/SINGLE"))
        self.assertIsNotNone(SINGLE_PATTERN.search("https://example.com/a.mp4 /SiNgLe https://example.com/b.mp4"))
        # Must not match inside URLs or partial tokens
        self.assertIsNone(SINGLE_PATTERN.search("https://example.com/single/a.mp4"))
        self.assertIsNone(SINGLE_PATTERN.search("/singlefile https://example.com/a.mp4"))
        self.assertIsNone(SINGLE_PATTERN.search("foo/single https://example.com/a.mp4"))

    def test_extract_direct_urls_multiline_dedup_cleanup_and_exclusions(self):
        text = (
            "/single /skip\n"
            "https://cdn.example.com/vid1.mp4,\n"
            "(https://cdn.example.com/vid2.mp4) https://cdn.example.com/vid1.mp4\n"
            "https://www.mediafire.com/file/abc/test.zip/file\n"
            "https://t.me/somechannel/123\n"
            "https://cdn.example.com/photo(1).jpg;\n"
        )
        urls = direct_handler.extract_direct_urls(text)
        self.assertEqual(
            urls,
            [
                "https://cdn.example.com/vid1.mp4",
                "https://cdn.example.com/vid2.mp4",
                "https://cdn.example.com/photo(1).jpg",
            ],
        )


class TestDirectMultiPromptAndRouting(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        process_registry.active_user_processes.clear()
        process_registry._slots_by_sid.clear()
        caption_mod.user_caption_states.clear()
        caption_mod._user_state_ids.clear()

    def tearDown(self):
        process_registry.active_user_processes.clear()
        process_registry._slots_by_sid.clear()
        caption_mod.user_caption_states.clear()
        caption_mod._user_state_ids.clear()

    async def test_direct_link_handler_multi_reserves_one_slot_and_prompts_once(self):
        user_id = 7001
        text = (
            "/single /skip\n"
            "https://cdn.example.com/ep1.mp4\n"
            "https://cdn.example.com/ep2.mp4\n"
            "https://cdn.example.com/ep3.mp4"
        )
        msg, _ = _make_user_message(user_id, text)

        with patch.object(direct_handler, "get_user_session", new=AsyncMock(return_value={"session": "ok"})), \
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
             patch.object(direct_handler, "get_user_profile", new=AsyncMock(return_value={"gender": "m"})):
            await direct_handler.direct_link_handler(MagicMock(), msg)

        self.assertEqual(process_registry.active_count(user_id), 1)
        msg.reply_text.assert_awaited_once()
        prompt_sent = msg.reply_text.call_args.args[0]
        self.assertIn("3 pautan", prompt_sent)
        self.assertIn("/single", prompt_sent)

        states = caption_mod.list_caption_states(user_id)
        self.assertEqual(len(states), 1)
        state = states[0]
        self.assertEqual(
            state["urls"],
            [
                "https://cdn.example.com/ep1.mp4",
                "https://cdn.example.com/ep2.mp4",
                "https://cdn.example.com/ep3.mp4",
            ],
        )
        self.assertEqual(state["url"], "https://cdn.example.com/ep1.mp4")
        self.assertTrue(state["send_single"])
        self.assertTrue(state["skip_non_videos"])

    async def test_direct_link_handler_rejects_over_limit_without_reserving_slot(self):
        user_id = 7002
        many_urls = "\n".join(
            f"https://cdn.example.com/file_{i}.mp4"
            for i in range(direct_handler.MAX_DIRECT_LINKS_PER_MESSAGE + 1)
        )
        msg, _ = _make_user_message(user_id, many_urls)

        with patch.object(direct_handler, "get_user_session", new=AsyncMock(return_value={"session": "ok"})), \
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
             patch.object(direct_handler, "get_user_profile", new=AsyncMock(return_value={"gender": "m"})):
            await direct_handler.direct_link_handler(MagicMock(), msg)

        self.assertEqual(process_registry.active_count(user_id), 0)
        msg.reply_text.assert_awaited_once()
        self.assertIn("Terlalu banyak", msg.reply_text.call_args.args[0])

    async def test_caption_callbacks_and_exclusion_forward_urls_and_send_single_once(self):
        user_id = 7003
        urls = ["https://cdn.example.com/a.mp4", "https://cdn.example.com/b.mp4"]

        # 1. cap_choose_no
        slot1 = process_registry.reserve_process(user_id, "direct")
        msg1, status1 = _make_user_message(user_id, "\n".join(urls))
        caption_mod.set_caption_state(
            user_id=user_id, flow_type="direct", message=msg1, status_msg=status1,
            url=urls[0], urls=urls, skip_non_videos=False, send_single=True, sid=slot1.sid,
        )
        cb_no = MagicMock()
        cb_no.from_user = MagicMock(id=user_id)
        cb_no.data = f"cap_choose_no:{slot1.sid}"
        cb_no.answer = AsyncMock()
        cb_no.message = status1

        captured = []

        async def fake_process(*args, **kwargs):
            captured.append(kwargs)

        with patch.object(bot_main, "process_direct_download", side_effect=fake_process):
            await bot_main.caption_callback_handler(MagicMock(), cb_no)
            await asyncio.sleep(0)

        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0]["urls"], urls)
        self.assertTrue(captured[0]["send_single"])
        self.assertFalse(captured[0]["enable_caption"])
        self.assertIsNone(captured[0]["exclude_words"])
        process_registry.release_process(slot1)

        # 2. cap_choose_yes -> cap_exclude_skip
        slot2 = process_registry.reserve_process(user_id, "direct")
        msg2, status2 = _make_user_message(user_id, "\n".join(urls))
        caption_mod.set_caption_state(
            user_id=user_id, flow_type="direct", message=msg2, status_msg=status2,
            url=urls[0], urls=urls, skip_non_videos=True, send_single=False, sid=slot2.sid,
        )
        cb_yes = MagicMock(from_user=MagicMock(id=user_id), data=f"cap_choose_yes:{slot2.sid}", answer=AsyncMock(), message=status2)
        cb_skip = MagicMock(from_user=MagicMock(id=user_id), data=f"cap_exclude_skip:{slot2.sid}", answer=AsyncMock(), message=status2)

        with patch.object(bot_main, "process_direct_download", side_effect=fake_process):
            await bot_main.caption_callback_handler(MagicMock(), cb_yes)
            await bot_main.caption_callback_handler(MagicMock(), cb_skip)
            await asyncio.sleep(0)

        self.assertEqual(len(captured), 2)
        self.assertEqual(captured[1]["urls"], urls)
        self.assertFalse(captured[1]["send_single"])
        self.assertTrue(captured[1]["skip_non_videos"])
        self.assertTrue(captured[1]["enable_caption"])
        self.assertIsNone(captured[1]["exclude_words"])
        process_registry.release_process(slot2)

        # 3. cap_choose_yes -> text exclusion reply
        slot3 = process_registry.reserve_process(user_id, "direct")
        msg3, status3 = _make_user_message(user_id, "\n".join(urls))
        caption_mod.set_caption_state(
            user_id=user_id, flow_type="direct", message=msg3, status_msg=status3,
            url=urls[0], urls=urls, skip_non_videos=False, send_single=True, sid=slot3.sid,
        )
        cb_yes3 = MagicMock(from_user=MagicMock(id=user_id), data=f"cap_choose_yes:{slot3.sid}", answer=AsyncMock(), message=status3)
        excl_msg, _ = _make_user_message(user_id, "-promo")
        excl_msg.reply_to_message = status3

        with patch.object(bot_main, "process_direct_download", side_effect=fake_process):
            await bot_main.caption_callback_handler(MagicMock(), cb_yes3)
            handled = await bot_main.handle_caption_exclusion_message(MagicMock(), excl_msg)
            await asyncio.sleep(0)

        self.assertTrue(handled)
        self.assertEqual(len(captured), 3)
        self.assertEqual(captured[2]["urls"], urls)
        self.assertTrue(captured[2]["send_single"])
        self.assertTrue(captured[2]["enable_caption"])
        self.assertEqual(captured[2]["exclude_words"], "-promo")
        process_registry.release_process(slot3)

    async def test_page_hls_handler_yields_to_direct_when_multiple_urls_present(self):
        msg, _ = _make_user_message(
            7004,
            "https://files.example.com/dl?id=1\nhttps://files.example.com/dl?id=2",
        )
        with patch.object(hls_handler, "_ensure_user_ready", new=AsyncMock()) as mock_ready:
            claimed = await hls_handler.page_hls_handler(MagicMock(), msg)
        self.assertFalse(claimed)
        mock_ready.assert_not_awaited()


class TestDirectMultiDeliveryAndPipeline(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        process_registry.active_user_processes.clear()
        process_registry._slots_by_sid.clear()
        caption_mod.user_caption_states.clear()
        caption_mod._user_state_ids.clear()

    def tearDown(self):
        process_registry.active_user_processes.clear()
        process_registry._slots_by_sid.clear()
        caption_mod.user_caption_states.clear()
        caption_mod._user_state_ids.clear()

    async def test_deliver_to_user_multi_album_vs_single(self):
        uploaded = [
            (11, "photo", "img1.jpg", 100),
            (12, "video", "Ep1-tag.mp4", 200),
            (13, "photo", "img2.jpg", 100),
            (14, "video", "Ep2-tag.mp4", 200),
        ]
        status_msg = MagicMock()
        status_msg.edit = AsyncMock()
        status_msg.delete = AsyncMock()

        # 1. Album mode (send_single=False)
        bot_album = MagicMock()
        msg_map = {mid: _make_backup_msg(mid, kind) for mid, kind, _, _ in uploaded}
        bot_album.get_messages = AsyncMock(side_effect=lambda chat_id, ids: [msg_map[i] for i in ids])
        bot_album.send_media_group = AsyncMock(side_effect=lambda uid, ml: [MagicMock() for _ in ml])
        bot_album.copy_message = AsyncMock(return_value=MagicMock())

        with patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            sent, total = await direct_handler._deliver_to_user_multi(
                bot_album, 555, uploaded, status_msg,
                enable_caption=True, exclude_words="-tag", send_single=False,
            )

        self.assertEqual((sent, total), (4, 4))
        self.assertEqual(bot_album.send_media_group.await_count, 2)
        bot_album.copy_message.assert_not_awaited()

        photo_media = bot_album.send_media_group.call_args_list[0].args[1]
        video_media = bot_album.send_media_group.call_args_list[1].args[1]
        self.assertTrue(all(isinstance(m, InputMediaPhoto) for m in photo_media))
        self.assertTrue(all(isinstance(m, InputMediaVideo) for m in video_media))
        self.assertEqual(video_media[0].caption, "🎬 <b>Ep1</b>")
        self.assertEqual(video_media[1].caption, "🎬 <b>Ep2</b>")
        self.assertEqual(video_media[0].parse_mode, ParseMode.HTML)

        # 2. Single mode (send_single=True)
        bot_single = MagicMock()
        bot_single.send_media_group = AsyncMock()
        bot_single.copy_message = AsyncMock(return_value=MagicMock())

        with patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            sent_s, total_s = await direct_handler._deliver_to_user_multi(
                bot_single, 555, uploaded, status_msg,
                enable_caption=True, exclude_words="-tag", send_single=True,
            )

        self.assertEqual((sent_s, total_s), (4, 4))
        bot_single.send_media_group.assert_not_awaited()
        self.assertEqual(bot_single.copy_message.await_count, 4)

        # Verify original order preserved and captions applied to videos only
        calls = [c.kwargs for c in bot_single.copy_message.call_args_list]
        self.assertEqual([c["message_id"] for c in calls], [11, 12, 13, 14])
        self.assertIsNone(calls[0]["caption"])
        self.assertEqual(calls[1]["caption"], "🎬 <b>Ep1</b>")
        self.assertEqual(calls[1]["parse_mode"], ParseMode.HTML)
        self.assertIsNone(calls[2]["caption"])
        self.assertEqual(calls[3]["caption"], "🎬 <b>Ep2</b>")

    async def test_process_direct_download_multi_album_and_single_and_partial_and_skip(self):
        async def run_batch(*, urls, send_single, enable_caption, exclude_words=None, skip_non_videos=False, fail_urls=None):
            fail_urls = set(fail_urls or [])
            user_id = 8001
            msg, status_msg = _make_user_message(user_id, "\n".join(urls))
            slot = process_registry.reserve_process(user_id, "direct", status_msg=status_msg)

            meta_by_url = {
                "https://cdn.example.com/v1-ad.mp4": {"url": "https://cdn.example.com/v1-ad.mp4", "filename": "v1-ad.mp4", "size": 500},
                "https://cdn.example.com/v2-ad.mp4": {"url": "https://cdn.example.com/v2-ad.mp4", "filename": "v2-ad.mp4", "size": 600},
                "https://cdn.example.com/pic1.jpg": {"url": "https://cdn.example.com/pic1.jpg", "filename": "pic1.jpg", "size": 300},
                "https://cdn.example.com/bad.mp4": {"url": "https://cdn.example.com/bad.mp4", "filename": "bad.mp4", "size": 400},
            }

            class _FakeClient:
                async def resolve(self, u):
                    if u in fail_urls:
                        raise ValueError("HTTP 404")
                    return meta_by_url[u]

                async def close(self):
                    pass

            next_mid = [100]
            uploaded_kinds = {}

            async def fake_download_video(client, url, fname, fsize, on_download_chunk=None):
                fd, path = tempfile.mkstemp(suffix=".mp4")
                os.close(fd)
                with open(path, "wb") as fh:
                    fh.write(b"0" * fsize)
                return path

            async def fake_upload(bot, user_client, backup_peer, streamer, file_name, file_size, **kw):
                next_mid[0] += 1
                mid = next_mid[0]
                uploaded_kinds[mid] = direct_handler._classify(file_name)
                return mid, False

            bot = MagicMock()
            bot.get_messages = AsyncMock(
                side_effect=lambda chat_id, ids: [_make_backup_msg(i, uploaded_kinds[i]) for i in ids]
            )
            bot.send_media_group = AsyncMock(side_effect=lambda uid, ml: [MagicMock() for _ in ml])
            bot.copy_message = AsyncMock(return_value=MagicMock())

            edits = []

            async def fake_edit(m, text, **kw):
                edits.append(text)

            with patch.object(direct_handler, "DirectLinkClient", return_value=_FakeClient()), \
                 patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
                 patch.object(direct_handler, "_get_backup_group_peer", new=AsyncMock(return_value=MagicMock())), \
                 patch.object(direct_handler, "_download_video_to_temp", side_effect=fake_download_video), \
                 patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 10, "width": 640, "height": 360})), \
                 patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
                 patch.object(direct_handler, "_upload_file_to_backup", side_effect=fake_upload), \
                 patch.object(direct_handler, "log_forward", new=AsyncMock()), \
                 patch.object(direct_handler, "safe_edit", side_effect=fake_edit), \
                 patch.object(direct_handler, "clear_reply_markup", new=AsyncMock()), \
                 patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
                await direct_handler.process_direct_download(
                    bot, user_id, msg, status_msg,
                    urls=urls,
                    send_single=send_single,
                    enable_caption=enable_caption,
                    exclude_words=exclude_words,
                    skip_non_videos=skip_non_videos,
                    slot_sid=slot.sid,
                )

            return bot, status_msg, edits

        # 1. Multi-link Album mode with caption + exclude_words
        bot1, status1, _ = await run_batch(
            urls=["https://cdn.example.com/v1-ad.mp4", "https://cdn.example.com/v2-ad.mp4"],
            send_single=False, enable_caption=True, exclude_words="-ad",
        )
        bot1.send_media_group.assert_awaited_once()
        bot1.copy_message.assert_not_awaited()
        media_sent = bot1.send_media_group.call_args.args[1]
        self.assertEqual([m.caption for m in media_sent], ["🎬 <b>v1</b>", "🎬 <b>v2</b>"])
        status1.delete.assert_awaited_once()

        # 2. Multi-link Album mode with caption disabled
        bot2, _, _ = await run_batch(
            urls=["https://cdn.example.com/v1-ad.mp4", "https://cdn.example.com/v2-ad.mp4"],
            send_single=False, enable_caption=False,
        )
        bot2.send_media_group.assert_awaited_once()
        media_sent2 = bot2.send_media_group.call_args.args[1]
        self.assertEqual([m.caption for m in media_sent2], [None, None])

        # 3. Multi-link /single mode (videos + photo): never calls send_media_group, captions on videos only
        bot3, status3, _ = await run_batch(
            urls=[
                "https://cdn.example.com/v1-ad.mp4",
                "https://cdn.example.com/pic1.jpg",
                "https://cdn.example.com/v2-ad.mp4",
            ],
            send_single=True, enable_caption=True, exclude_words="-ad",
        )
        bot3.send_media_group.assert_not_awaited()
        self.assertEqual(bot3.copy_message.await_count, 3)
        caps3 = [c.kwargs["caption"] for c in bot3.copy_message.call_args_list]
        self.assertEqual(caps3, ["🎬 <b>v1</b>", None, "🎬 <b>v2</b>"])
        status3.delete.assert_awaited_once()

        # 4. Partial link failure: bad link fails, valid links still deliver, status reports summary
        bot4, status4, edits4 = await run_batch(
            urls=["https://cdn.example.com/bad.mp4", "https://cdn.example.com/v1-ad.mp4"],
            send_single=True, enable_caption=False, fail_urls={"https://cdn.example.com/bad.mp4"},
        )
        bot4.copy_message.assert_awaited_once()
        status4.delete.assert_not_awaited()
        self.assertTrue(any("1 fail berjaya" in e and "HTTP 404" in e for e in edits4))

        # 5. /skip modifier skips non-videos in multi-link mode
        bot5, status5, edits5 = await run_batch(
            urls=["https://cdn.example.com/pic1.jpg", "https://cdn.example.com/v1-ad.mp4"],
            send_single=True, enable_caption=True, skip_non_videos=True,
        )
        bot5.copy_message.assert_awaited_once()
        self.assertEqual(bot5.copy_message.call_args.kwargs["caption"], "🎬 <b>v1-ad</b>")
        self.assertTrue(any("Dilangkau" in e for e in edits5))

    async def test_handle_archive_calls_deliver_once_and_forwards_send_single(self):
        status_msg = MagicMock()
        status_msg.edit = AsyncMock()
        status_msg.delete = AsyncMock()
        msg, _ = _make_user_message(9001, "/single https://cdn.example.com/pack.zip")

        async def fake_dl_archive(client, url, filename, file_size, dest_dir, tracker=None):
            path = os.path.join(dest_dir, filename)
            with open(path, "wb") as fh:
                fh.write(b"zip")
            return path

        async def fake_iter_extract(archive_path, extract_dir, skip_non_videos):
            p1 = os.path.join(extract_dir, "clip1.mp4")
            with open(p1, "wb") as fh:
                fh.write(b"video")
            yield {"path": p1, "name": "clip1.mp4", "size": 5, "kind": "video"}

        with patch.object(direct_handler, "_download_archive_to_temp", side_effect=fake_dl_archive), \
             patch.object(direct_handler, "count_media_in_archive", return_value=1), \
             patch.object(direct_handler, "iter_extract_media", side_effect=fake_iter_extract), \
             patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 5, "width": 320, "height": 240})), \
             patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
             patch.object(direct_handler, "_upload_file_to_backup", new=AsyncMock(return_value=(301, False))), \
             patch.object(direct_handler, "_deliver_to_user_multi", new=AsyncMock(return_value=(1, 1))) as mock_deliver, \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            count = await direct_handler._handle_archive(
                MagicMock(), MagicMock(), MagicMock(), msg, status_msg,
                9001, "https://cdn.example.com/pack.zip", "pack.zip", 100,
                enable_caption=True, exclude_words="x", send_single=True,
            )

        self.assertEqual(count, 1)
        mock_deliver.assert_awaited_once()
        self.assertTrue(mock_deliver.call_args.kwargs["send_single"])
        self.assertTrue(mock_deliver.call_args.kwargs["enable_caption"])
        self.assertEqual(mock_deliver.call_args.kwargs["exclude_words"], "x")


if __name__ == "__main__":
    unittest.main()
