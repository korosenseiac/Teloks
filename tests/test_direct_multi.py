"""Unit & integration tests for Direct multi-link downloads, /single modifier, and one-time caption flow."""

from __future__ import annotations

import asyncio
import os
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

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
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())):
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
        self.assertEqual(direct_handler.MAX_DIRECT_LINKS_PER_MESSAGE, 1000)
        user_id = 7002
        many_urls = "\n".join(
            f"https://cdn.example.com/file_{i}.mp4"
            for i in range(direct_handler.MAX_DIRECT_LINKS_PER_MESSAGE + 1)
        )
        msg, _ = _make_user_message(user_id, many_urls)

        with patch.object(direct_handler, "get_user_session", new=AsyncMock(return_value={"session": "ok"})), \
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())):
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
            direct_handler.StagedMedia(raw_media="photo_11", kind="photo", name="img1.jpg", size=100, item_id=11),
            direct_handler.StagedMedia(raw_media="video_12", kind="video", name="Ep1-tag.mp4", size=200, item_id=12),
            direct_handler.StagedMedia(raw_media="photo_13", kind="photo", name="img2.jpg", size=100, item_id=13),
            direct_handler.StagedMedia(raw_media="video_14", kind="video", name="Ep2-tag.mp4", size=200, item_id=14),
        ]
        status_msg = MagicMock()
        status_msg.edit = AsyncMock()
        status_msg.delete = AsyncMock()

        # 1. Album mode (send_single=False)
        bot_album = MagicMock()
        album_calls = []

        async def fake_album(bot, uid, items, *, captions=None, **kw):
            album_calls.append((list(items), list(captions) if captions is not None else []))
            return len(items)

        with patch.object(direct_handler, "send_staged_album", side_effect=fake_album), \
             patch.object(direct_handler, "send_media_direct", new=AsyncMock(return_value=1)) as mock_single, \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            sent, total = await direct_handler._deliver_to_user_multi(
                bot_album, 555, uploaded, status_msg,
                enable_caption=True, exclude_words="-tag", send_single=False,
            )

        self.assertEqual((sent, total), (4, 4))
        self.assertEqual(len(album_calls), 2)
        mock_single.assert_not_awaited()

        photo_items, photo_caps = album_calls[0]
        video_items, video_caps = album_calls[1]
        self.assertEqual([it.kind for it in photo_items], ["photo", "photo"])
        self.assertEqual(photo_caps, [None, None])
        self.assertEqual([it.kind for it in video_items], ["video", "video"])
        self.assertEqual(video_caps, ["🎬 <b>Ep1</b>", "🎬 <b>Ep2</b>"])

        # 2. Single mode (send_single=True)
        bot_single = MagicMock()
        single_calls = []

        async def fake_single(bot, target, media, *, caption=None, **kw):
            single_calls.append((media, caption))
            return 1

        with patch.object(direct_handler, "send_staged_album", new=AsyncMock(return_value=0)) as mock_album2, \
             patch.object(direct_handler, "send_media_direct", side_effect=fake_single), \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            sent_s, total_s = await direct_handler._deliver_to_user_multi(
                bot_single, 555, uploaded, status_msg,
                enable_caption=True, exclude_words="-tag", send_single=True,
            )

        self.assertEqual((sent_s, total_s), (4, 4))
        mock_album2.assert_not_awaited()
        self.assertEqual(len(single_calls), 4)

        # Verify original order preserved and captions applied to videos only
        self.assertEqual([m for m, _ in single_calls], ["photo_11", "video_12", "photo_13", "video_14"])
        self.assertEqual([c for _, c in single_calls], [None, "🎬 <b>Ep1</b>", None, "🎬 <b>Ep2</b>"])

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
            direct_sends = []
            album_sends = []

            async def fake_download_video(client, url, fname, fsize, on_download_chunk=None):
                fd, path = tempfile.mkstemp(suffix=".mp4")
                os.close(fd)
                with open(path, "wb") as fh:
                    fh.write(b"0" * fsize)
                return path

            async def fake_upload(bot, user_client, uid, streamer, file_name, file_size, *, stage_only=False, caption=None, **kw):
                next_mid[0] += 1
                mid = next_mid[0]
                kind = direct_handler._classify(file_name)
                if not stage_only:
                    direct_sends.append((mid, file_name, caption))
                    return direct_handler.StagedMedia(raw_media=None, kind=kind, name=file_name, size=file_size, caption=caption, item_id=mid), False
                return direct_handler.StagedMedia(raw_media=f"{kind}_raw_{mid}", kind=kind, name=file_name, size=file_size, caption=caption, item_id=mid), False

            async def fake_send_album(bot, uid, items, *, captions=None, **kw):
                album_sends.append([(it.raw_media, captions[i] if captions else None) for i, it in enumerate(items)])
                return len(items)

            async def fake_send_single(bot, target, media, *, caption=None, **kw):
                direct_sends.append((media, None, caption))
                return 1

            bot = MagicMock()
            edits = []

            async def fake_edit(m, text, **kw):
                edits.append(text)

            with patch.object(direct_handler, "DirectLinkClient", return_value=_FakeClient()), \
                 patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
                 patch.object(direct_handler, "_download_video_to_temp", side_effect=fake_download_video), \
                 patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 10, "width": 640, "height": 360})), \
                 patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
                 patch.object(direct_handler, "_upload_media_for_user", side_effect=fake_upload), \
                 patch.object(direct_handler, "send_staged_album", side_effect=fake_send_album), \
                 patch.object(direct_handler, "send_media_direct", side_effect=fake_send_single), \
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

            return album_sends, direct_sends, status_msg, edits

        # 1. Multi-link Album mode with caption + exclude_words
        albums1, singles1, status1, _ = await run_batch(
            urls=["https://cdn.example.com/v1-ad.mp4", "https://cdn.example.com/v2-ad.mp4"],
            send_single=False, enable_caption=True, exclude_words="-ad",
        )
        self.assertEqual(len(albums1), 1)
        self.assertEqual(singles1, [])
        self.assertEqual([cap for _, cap in albums1[0]], ["🎬 <b>v1</b>", "🎬 <b>v2</b>"])
        status1.delete.assert_awaited_once()

        # 2. Multi-link Album mode with caption disabled
        albums2, _, _, _ = await run_batch(
            urls=["https://cdn.example.com/v1-ad.mp4", "https://cdn.example.com/v2-ad.mp4"],
            send_single=False, enable_caption=False,
        )
        self.assertEqual(len(albums2), 1)
        self.assertEqual([cap for _, cap in albums2[0]], [None, None])

        # 3. Multi-link /single mode (videos + photo): never calls send_staged_album, captions on videos only
        albums3, singles3, status3, _ = await run_batch(
            urls=[
                "https://cdn.example.com/v1-ad.mp4",
                "https://cdn.example.com/pic1.jpg",
                "https://cdn.example.com/v2-ad.mp4",
            ],
            send_single=True, enable_caption=True, exclude_words="-ad",
        )
        self.assertEqual(albums3, [])
        self.assertEqual(len(singles3), 3)
        self.assertEqual([cap for _, _, cap in singles3], ["🎬 <b>v1</b>", None, "🎬 <b>v2</b>"])
        status3.delete.assert_awaited_once()

        # 4. Partial link failure: bad link fails, valid links still deliver, status reports summary
        albums4, singles4, status4, edits4 = await run_batch(
            urls=["https://cdn.example.com/bad.mp4", "https://cdn.example.com/v1-ad.mp4"],
            send_single=True, enable_caption=False, fail_urls={"https://cdn.example.com/bad.mp4"},
        )
        self.assertEqual(len(singles4), 1)
        status4.delete.assert_not_awaited()
        self.assertTrue(any("1 fail berjaya" in e and "HTTP 404" in e for e in edits4))

        # 5. /skip modifier skips non-videos in multi-link mode
        albums5, singles5, status5, edits5 = await run_batch(
            urls=["https://cdn.example.com/pic1.jpg", "https://cdn.example.com/v1-ad.mp4"],
            send_single=True, enable_caption=True, skip_non_videos=True,
        )
        self.assertEqual(len(singles5), 1)
        self.assertEqual(singles5[0][2], "🎬 <b>v1-ad</b>")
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

        staged_clip = direct_handler.StagedMedia(raw_media="raw_301", kind="video", name="clip1.mp4", size=5, item_id=301)

        with patch.object(direct_handler, "_download_archive_to_temp", side_effect=fake_dl_archive), \
             patch.object(direct_handler, "count_media_in_archive", return_value=1), \
             patch.object(direct_handler, "iter_extract_media", side_effect=fake_iter_extract), \
             patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 5, "width": 320, "height": 240})), \
             patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
             patch.object(direct_handler, "_upload_media_for_user", new=AsyncMock(return_value=(staged_clip, False))), \
             patch.object(direct_handler, "_deliver_to_user_multi", new=AsyncMock(return_value=(1, 1))) as mock_deliver, \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            count = await direct_handler._handle_archive(
                MagicMock(), MagicMock(), msg, status_msg,
                9001, "https://cdn.example.com/pack.zip", "pack.zip", 100,
                enable_caption=True, exclude_words="x", send_single=True,
            )

        self.assertEqual(count, 1)
        mock_deliver.assert_awaited_once()
        self.assertTrue(mock_deliver.call_args.kwargs["send_single"])
        self.assertTrue(mock_deliver.call_args.kwargs["enable_caption"])
        self.assertEqual(mock_deliver.call_args.kwargs["exclude_words"], "x")


class TestDirectConversionAndMultiOrdering(unittest.IsolatedAsyncioTestCase):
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

    def test_direct_client_guesses_non_mp4_video_extensions(self):
        from app.direct.client import DirectLinkClient

        c = DirectLinkClient()
        self.assertEqual(c._guess_extension("video/x-matroska"), ".mkv")
        self.assertEqual(c._guess_extension("video/webm; codecs=vp9"), ".webm")
        self.assertEqual(c._guess_extension("video/quicktime"), ".mov")
        self.assertEqual(c._guess_extension("video/x-msvideo"), ".avi")
        self.assertEqual(c._guess_extension("video/mp2t"), ".ts")
        self.assertEqual(c._guess_extension("video/x-flv"), ".flv")
        self.assertEqual(c._guess_extension("video/x-ms-wmv"), ".wmv")
        self.assertEqual(c._guess_extension("video/3gpp"), ".3gp")

    async def test_single_direct_converts_non_mp4_only(self):
        from app.utils.video_compressor import ConvertResult

        for filename, expect_conv in (("clip.avi", True), ("clip.mp4", False)):
            user_id = 8101
            url = f"https://cdn.example.com/{filename}"
            msg, status_msg = _make_user_message(user_id, url)
            slot = process_registry.reserve_process(user_id, "direct", status_msg=status_msg)

            class _Client:
                async def resolve(self, u):
                    return {"url": u, "filename": filename, "size": 500}

                async def close(self):
                    pass

            async def fake_dl(client, u, fname, fsize, on_download_chunk=None):
                fd, path = tempfile.mkstemp(suffix=os.path.splitext(fname)[1])
                os.close(fd)
                with open(path, "wb") as fh:
                    fh.write(b"1" * fsize)
                return path

            conv_calls = []

            async def fake_conv(path, fname, status_cb=None):
                conv_calls.append(fname)
                new_path = os.path.splitext(path)[0] + "_conv.mp4"
                with open(new_path, "wb") as fh:
                    fh.write(b"2" * 512)
                os.remove(path)
                return ConvertResult(
                    path=new_path,
                    name=os.path.splitext(fname)[0] + ".mp4",
                    size=512,
                    converted=True,
                )

            uploaded_names = []

            async def fake_upload(bot, uc, uid, streamer, fname, fsize, **kw):
                uploaded_names.append((fname, fsize))
                return direct_handler.StagedMedia(raw_media=None, kind="video", name=fname, size=fsize, item_id=501), False

            bot = MagicMock()

            with patch.object(direct_handler, "DirectLinkClient", return_value=_Client()), \
                 patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
                 patch.object(direct_handler, "_download_video_to_temp", side_effect=fake_dl), \
                 patch.object(direct_handler, "convert_direct_video_to_mp4", side_effect=fake_conv), \
                 patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 10, "width": 640, "height": 360})), \
                 patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
                 patch.object(direct_handler, "_upload_media_for_user", side_effect=fake_upload), \
                 patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
                 patch.object(direct_handler, "clear_reply_markup", new=AsyncMock()), \
                 patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
                await direct_handler.process_direct_download(
                    bot, user_id, msg, status_msg,
                    urls=[url], send_single=False, enable_caption=False,
                    slot_sid=slot.sid,
                )

            if expect_conv:
                self.assertEqual(conv_calls, ["clip.avi"])
                self.assertEqual(uploaded_names, [("clip.mp4", 512)])
            else:
                self.assertEqual(conv_calls, [])
                self.assertEqual(uploaded_names, [("clip.mp4", 500)])

    async def test_multi_link_converts_non_mp4_and_preserves_exact_arrangement(self):
        from app.utils.video_compressor import ConvertResult

        urls = [
            "https://cdn.example.com/ep1.mkv",
            "https://cdn.example.com/ep2.mp4",
            "https://cdn.example.com/ep3.avi",
            "https://cdn.example.com/ep4.webm",
        ]
        meta_map = {
            u: {"url": u, "filename": u.rsplit("/", 1)[-1], "size": 400}
            for u in urls
        }

        for send_single in (False, True):
            user_id = 8201
            msg, status_msg = _make_user_message(user_id, "\n".join(urls))
            slot = process_registry.reserve_process(user_id, "direct", status_msg=status_msg)

            class _Client:
                async def resolve(self, u):
                    return meta_map[u]

                async def close(self):
                    pass

            async def fake_dl(client, u, fname, fsize, on_download_chunk=None):
                fd, path = tempfile.mkstemp(suffix=os.path.splitext(fname)[1])
                os.close(fd)
                with open(path, "wb") as fh:
                    fh.write(b"1" * fsize)
                return path

            converted_inputs = []

            async def fake_conv(path, fname, status_cb=None):
                converted_inputs.append(fname)
                new_path = os.path.splitext(path)[0] + "_conv.mp4"
                with open(new_path, "wb") as fh:
                    fh.write(b"2" * 450)
                os.remove(path)
                return ConvertResult(
                    path=new_path,
                    name=os.path.splitext(fname)[0] + ".mp4",
                    size=450,
                    converted=True,
                )

            next_mid = [100]
            mid_to_name = {}
            album_batches = []
            single_sends = []

            async def fake_upload(bot, uc, uid, streamer, fname, fsize, *, stage_only=False, caption=None, **kw):
                next_mid[0] += 1
                mid = next_mid[0]
                mid_to_name[mid] = fname
                if not stage_only:
                    single_sends.append((mid, caption))
                    return direct_handler.StagedMedia(raw_media=None, kind="video", name=fname, size=fsize, caption=caption, item_id=mid), False
                return direct_handler.StagedMedia(raw_media=f"video_fid_{mid}", kind="video", name=fname, size=fsize, caption=caption, item_id=mid), False

            async def fake_send_album(bot, uid, items, *, captions=None, **kw):
                album_batches.append((
                    [it.raw_media for it in items],
                    list(captions) if captions is not None else [],
                ))
                return len(items)

            bot = MagicMock()

            with patch.object(direct_handler, "DirectLinkClient", return_value=_Client()), \
                 patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
                 patch.object(direct_handler, "_download_video_to_temp", side_effect=fake_dl), \
                 patch.object(direct_handler, "convert_direct_video_to_mp4", side_effect=fake_conv), \
                 patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 10, "width": 640, "height": 360})), \
                 patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
                 patch.object(direct_handler, "_upload_media_for_user", side_effect=fake_upload), \
                 patch.object(direct_handler, "send_staged_album", side_effect=fake_send_album), \
                 patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
                 patch.object(direct_handler, "clear_reply_markup", new=AsyncMock()), \
                 patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
                await direct_handler.process_direct_download(
                    bot, user_id, msg, status_msg,
                    urls=urls, send_single=send_single, enable_caption=True,
                    slot_sid=slot.sid,
                )

            # Only non-MP4 videos were converted
            self.assertEqual(converted_inputs, ["ep1.mkv", "ep3.avi", "ep4.webm"])
            self.assertEqual(
                [mid_to_name[m] for m in sorted(mid_to_name)],
                ["ep1.mp4", "ep2.mp4", "ep3.mp4", "ep4.mp4"],
            )
            if not send_single:
                self.assertEqual(len(album_batches), 1)
                self.assertEqual(album_batches[0][0], ["video_fid_101", "video_fid_102", "video_fid_103", "video_fid_104"])
                self.assertEqual(album_batches[0][1], ["🎬 <b>ep1</b>", "🎬 <b>ep2</b>", "🎬 <b>ep3</b>", "🎬 <b>ep4</b>"])
            else:
                self.assertEqual([m for m, _ in single_sends], [101, 102, 103, 104])
                self.assertEqual([c for _, c in single_sends], ["🎬 <b>ep1</b>", "🎬 <b>ep2</b>", "🎬 <b>ep3</b>", "🎬 <b>ep4</b>"])

    async def test_multi_link_mixed_media_preserves_exact_user_message_order(self):
        from app.utils.video_compressor import ConvertResult

        urls = [
            "https://cdn.example.com/1_vid.mkv",
            "https://cdn.example.com/2_pic.jpg",
            "https://cdn.example.com/3_vid.avi",
            "https://cdn.example.com/4_doc.pdf",
            "https://cdn.example.com/5_vid.webm",
        ]
        meta_map = {
            u: {"url": u, "filename": u.rsplit("/", 1)[-1], "size": 300}
            for u in urls
        }
        user_id = 8301
        msg, status_msg = _make_user_message(user_id, "\n".join(urls))
        slot = process_registry.reserve_process(user_id, "direct", status_msg=status_msg)

        class _Client:
            async def resolve(self, u):
                return meta_map[u]

            async def close(self):
                pass

        async def fake_dl(client, u, fname, fsize, on_download_chunk=None):
            fd, path = tempfile.mkstemp(suffix=os.path.splitext(fname)[1])
            os.close(fd)
            with open(path, "wb") as fh:
                fh.write(b"1" * fsize)
            return path

        async def fake_conv(path, fname, status_cb=None):
            new_path = os.path.splitext(path)[0] + "_conv.mp4"
            with open(new_path, "wb") as fh:
                fh.write(b"2" * 320)
            os.remove(path)
            return ConvertResult(
                path=new_path,
                name=os.path.splitext(fname)[0] + ".mp4",
                size=320,
                converted=True,
            )

        next_mid = [200]

        async def fake_upload(bot, uc, uid, streamer, fname, fsize, **kw):
            next_mid[0] += 1
            mid = next_mid[0]
            kind = direct_handler._classify(fname)
            return direct_handler.StagedMedia(raw_media=f"{kind}_fid_{mid}", kind=kind, name=fname, size=fsize, item_id=mid), False

        delivery_events = []

        async def fake_send_group(bot, uid, items, **kw):
            delivery_events.append(("album", [it.raw_media for it in items]))
            return len(items)

        async def fake_send_single(bot, target, media, **kw):
            delivery_events.append(("single", media))
            return 1

        bot = MagicMock()

        with patch.object(direct_handler, "DirectLinkClient", return_value=_Client()), \
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
             patch.object(direct_handler, "_download_video_to_temp", side_effect=fake_dl), \
             patch.object(direct_handler, "convert_direct_video_to_mp4", side_effect=fake_conv), \
             patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 10, "width": 640, "height": 360})), \
             patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
             patch.object(direct_handler, "_upload_media_for_user", side_effect=fake_upload), \
             patch.object(direct_handler, "send_staged_album", side_effect=fake_send_group), \
             patch.object(direct_handler, "send_media_direct", side_effect=fake_send_single), \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch.object(direct_handler, "clear_reply_markup", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            await direct_handler.process_direct_download(
                bot, user_id, msg, status_msg,
                urls=urls, send_single=False, enable_caption=False,
                slot_sid=slot.sid,
            )

        # Exact user arrangement: [vid1, pic2, vid3] album -> doc4 single -> vid5 single
        self.assertEqual(
            delivery_events,
            [
                ("album", ["video_fid_201", "photo_fid_202", "video_fid_203"]),
                ("single", "document_fid_204"),
                ("single", "video_fid_205"),
            ],
        )

    async def test_multi_link_flushes_bucket_before_large_user_client_upload(self):
        from app.utils.video_compressor import ConvertResult

        urls = [
            "https://cdn.example.com/1_a.mkv",
            "https://cdn.example.com/2_huge.mkv",
            "https://cdn.example.com/3_c.avi",
        ]
        user_id = 8401
        msg, status_msg = _make_user_message(user_id, "\n".join(urls), is_premium=True)
        slot = process_registry.reserve_process(user_id, "direct", status_msg=status_msg)

        small_thresh = 1000
        size_map = {
            "1_a.mkv": 400,
            "2_huge.mkv": 1500,  # > small_thresh -> triggers user_client upload
            "3_c.avi": 400,
        }

        class _Client:
            async def resolve(self, u):
                fn = u.rsplit("/", 1)[-1]
                return {"url": u, "filename": fn, "size": size_map[fn]}

            async def close(self):
                pass

        async def fake_dl(client, u, fname, fsize, on_download_chunk=None):
            fd, path = tempfile.mkstemp(suffix=os.path.splitext(fname)[1])
            os.close(fd)
            with open(path, "wb") as fh:
                fh.write(b"1" * fsize)
            return path

        async def fake_conv(path, fname, status_cb=None):
            new_path = os.path.splitext(path)[0] + "_conv.mp4"
            sz = os.path.getsize(path)
            with open(new_path, "wb") as fh:
                fh.write(b"2" * sz)
            os.remove(path)
            return ConvertResult(
                path=new_path,
                name=os.path.splitext(fname)[0] + ".mp4",
                size=sz,
                converted=True,
            )

        events = []
        next_mid = [300]

        async def fake_upload(bot, uc, uid, streamer, fname, fsize, **kw):
            next_mid[0] += 1
            mid = next_mid[0]
            if fsize > small_thresh:
                events.append(("user_client_deliver", fname))
                return direct_handler.StagedMedia(raw_media=None, kind="video", name=fname, size=fsize, item_id=mid), True
            return direct_handler.StagedMedia(raw_media=mid, kind="video", name=fname, size=fsize, item_id=mid), False

        async def fake_send_single(bot, target, media, **kw):
            events.append(("bot_send", media))
            return 1

        bot = MagicMock()

        with patch.object(direct_handler, "BOT_MAX_UPLOAD", small_thresh), \
             patch.object(direct_handler, "DirectLinkClient", return_value=_Client()), \
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
             patch.object(direct_handler, "_download_video_to_temp", side_effect=fake_dl), \
             patch.object(direct_handler, "convert_direct_video_to_mp4", side_effect=fake_conv), \
             patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 10, "width": 640, "height": 360})), \
             patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
             patch.object(direct_handler, "_upload_media_for_user", side_effect=fake_upload), \
             patch.object(direct_handler, "send_media_direct", side_effect=fake_send_single), \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch.object(direct_handler, "clear_reply_markup", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            await direct_handler.process_direct_download(
                bot, user_id, msg, status_msg,
                urls=urls, send_single=False, enable_caption=False,
                slot_sid=slot.sid,
            )

        # 1_a.mp4 (mid 301) flushed BEFORE 2_huge.mp4 delivers via user_client, then 3_c.mp4 (mid 303)
        self.assertEqual(
            events,
            [
                ("bot_send", 301),
                ("user_client_deliver", "2_huge.mp4"),
                ("bot_send", 303),
            ],
        )

    async def test_deliver_to_user_multi_safety_net_preserves_order(self):
        uploaded = [
            direct_handler.StagedMedia(raw_media=401, kind="video", name="v1.mp4", size=100, item_id=401),
            direct_handler.StagedMedia(raw_media=402, kind="video", name="v2.mp4", size=100, item_id=402),
            direct_handler.StagedMedia(raw_media=403, kind="video", name="v3.mp4", size=100, item_id=403),
        ]
        status_msg = MagicMock()
        status_msg.edit = AsyncMock()
        status_msg.delete = AsyncMock()

        # First pass fails every send_media_direct; safety-net pass succeeds in order
        attempts = {}
        delivered_order = []

        async def flaky_send(bot, target, media, **kw):
            attempts[media] = attempts.get(media, 0) + 1
            if attempts[media] == 1:
                return None
            delivered_order.append(media)
            return media

        bot = MagicMock()

        with patch.object(direct_handler, "send_media_direct", side_effect=flaky_send), \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            sent, total = await direct_handler._deliver_to_user_multi(
                bot, 555, uploaded, status_msg,
                send_single=True, finalize_status=False,
            )

        self.assertEqual((sent, total), (3, 3))
        self.assertEqual(delivered_order, [401, 402, 403])

    async def test_multi_link_html_video_page_resolves_to_mp4_in_order(self):
        urls = [
            "https://www.fullhd.to/videos/1001/sample-one/",
            "https://www.fullhd.to/videos/1002/sample-two/",
        ]
        user_id = 8501
        msg, status_msg = _make_user_message(user_id, "\n".join(urls))
        slot = process_registry.reserve_process(user_id, "direct", status_msg=status_msg)

        class _HtmlPageClient:
            async def resolve(self, u):
                return {"url": u, "filename": "file", "size": 0, "content_type": "text/html"}

            async def close(self):
                pass

        async def fake_page_dl(message, status, page_url, cancel_kb, *, file_index=0, file_total=0):
            fd, path = tempfile.mkstemp(suffix=".mp4")
            os.close(fd)
            with open(path, "wb") as fh:
                fh.write(b"\x00\x00\x00\x18ftypisom" + b"0" * 512)
            name = f"clip_{file_index}.mp4"
            return path, name, os.path.getsize(path)

        uploaded_names = []
        next_mid = [500]

        async def fake_upload(bot, uc, uid, streamer, fname, fsize, **kw):
            next_mid[0] += 1
            mid = next_mid[0]
            uploaded_names.append(fname)
            return direct_handler.StagedMedia(
                raw_media=f"video_fid_{mid}", kind="video", name=fname, size=fsize, item_id=mid
            ), False

        album_items = []

        async def fake_album(bot, uid, items, **kw):
            album_items.append([it.name for it in items])
            return len(items)

        with patch.object(direct_handler, "DirectLinkClient", return_value=_HtmlPageClient()), \
             patch.object(direct_handler.manager, "get_client", new=AsyncMock(return_value=MagicMock())), \
             patch.object(direct_handler, "_resolve_and_download_html_video_page", side_effect=fake_page_dl), \
             patch.object(direct_handler, "_get_video_metadata", new=AsyncMock(return_value={"duration": 120, "width": 1920, "height": 1080})), \
             patch.object(direct_handler, "_generate_video_thumb", new=AsyncMock(return_value=None)), \
             patch.object(direct_handler, "_upload_media_for_user", side_effect=fake_upload), \
             patch.object(direct_handler, "send_staged_album", side_effect=fake_album), \
             patch.object(direct_handler, "safe_edit", new=AsyncMock()), \
             patch.object(direct_handler, "clear_reply_markup", new=AsyncMock()), \
             patch("app.direct.handler.asyncio.sleep", side_effect=_yield_sleep):
            await direct_handler.process_direct_download(
                MagicMock(), user_id, msg, status_msg,
                urls=urls, send_single=False, enable_caption=False,
                slot_sid=slot.sid,
            )

        self.assertEqual(uploaded_names, ["clip_1.mp4", "clip_2.mp4"])
        self.assertEqual(album_items, [["clip_1.mp4", "clip_2.mp4"]])


if __name__ == "__main__":
    unittest.main()
