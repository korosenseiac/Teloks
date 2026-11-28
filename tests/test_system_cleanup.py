"""Unit & integration tests for system resource status (/status) and leftover temp/media cleanup (/clean)."""

from __future__ import annotations

import os

os.environ.setdefault("MONGO_URI", "mongodb://127.0.0.1:27017/telegram_forwarder_test")
os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0123456789abcdef0123456789abcdef")
os.environ.setdefault("BOT_TOKEN", "123456:TEST_TOKEN_DO_NOT_USE")

import asyncio
import shutil
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from app.bot import main as bot_main
from app.utils import system_cleanup as sc


def _write_bytes(path: str, size: int, mtime: float | None = None) -> str:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(b"x" * size)
    if mtime is not None:
        os.utime(path, (mtime, mtime))
    return path


def _make_message(user_id: int | None, text: str = "/status", command: list[str] | None = None):
    msg = MagicMock()
    if user_id is None:
        msg.from_user = None
    else:
        msg.from_user = MagicMock(id=user_id, username=f"user_{user_id}")
    msg.text = text
    msg.command = command if command is not None else text.lstrip("/").split()
    reply_msg = MagicMock()
    reply_msg.edit_text = AsyncMock()
    reply_msg.edit = AsyncMock()
    msg.reply_text = AsyncMock(return_value=reply_msg)
    return msg, reply_msg


def _make_callback(user_id: int | None, data: str, with_message: bool = True):
    cb = MagicMock()
    cb.data = data
    cb.from_user = None if user_id is None else MagicMock(id=user_id)
    cb.answer = AsyncMock()
    if with_message:
        cb.message = MagicMock()
        cb.message.edit_text = AsyncMock()
        cb.message.edit = AsyncMock()
    else:
        cb.message = None
    return cb


class TestFormattingAndMetrics(unittest.TestCase):
    def test_format_bytes_and_progress_bar(self):
        self.assertEqual(sc.format_bytes(0), "0 B")
        self.assertEqual(sc.format_bytes(-50), "0 B")
        self.assertEqual(sc.format_bytes(512), "512 B")
        self.assertEqual(sc.format_bytes(1024), "1.00 KB")
        self.assertEqual(sc.format_bytes(1024 * 1024 * 5), "5.00 MB")
        self.assertEqual(sc.format_bytes(1024 ** 3 * 2), "2.00 GB")

        self.assertEqual(sc.render_progress_bar(0, width=10), "░░░░░░░░░░")
        self.assertEqual(sc.render_progress_bar(50, width=10), "█████░░░░░")
        self.assertEqual(sc.render_progress_bar(100, width=10), "██████████")
        self.assertEqual(sc.render_progress_bar(-20, width=10), "░░░░░░░░░░")
        self.assertEqual(sc.render_progress_bar(150, width=10), "██████████")

    def test_parse_linux_meminfo_modern_and_legacy(self):
        modern = (
            "MemTotal:        2048000 kB\n"
            "MemFree:          256000 kB\n"
            "MemAvailable:    1024000 kB\n"
            "Buffers:           64000 kB\n"
            "Cached:           512000 kB\n"
            "SwapTotal:       1024000 kB\n"
            "SwapFree:         768000 kB\n"
        )
        ram = sc.parse_linux_meminfo(modern)
        self.assertIsNotNone(ram)
        assert ram is not None
        self.assertEqual(ram.total_bytes, 2048000 * 1024)
        self.assertEqual(ram.available_bytes, 1024000 * 1024)
        self.assertEqual(ram.used_bytes, 1024000 * 1024)
        self.assertAlmostEqual(ram.percent, 50.0, places=2)
        self.assertEqual(ram.swap_total_bytes, 1024000 * 1024)
        self.assertEqual(ram.swap_used_bytes, 256000 * 1024)

        legacy = (
            "MemTotal:        1000000 kB\n"
            "MemFree:          100000 kB\n"
            "Buffers:          100000 kB\n"
            "Cached:           300000 kB\n"
        )
        ram_legacy = sc.parse_linux_meminfo(legacy)
        self.assertIsNotNone(ram_legacy)
        assert ram_legacy is not None
        self.assertEqual(ram_legacy.available_bytes, 500000 * 1024)
        self.assertEqual(ram_legacy.used_bytes, 500000 * 1024)
        self.assertAlmostEqual(ram_legacy.percent, 50.0, places=2)

        self.assertIsNone(sc.parse_linux_meminfo(""))
        self.assertIsNone(sc.parse_linux_meminfo("Invalid: data\n"))

    def test_live_disk_and_ram_metrics(self):
        disk = sc.get_disk_usage()
        self.assertIsNotNone(disk)
        assert disk is not None
        self.assertGreater(disk.total_bytes, 0)
        self.assertGreaterEqual(disk.free_bytes, 0)
        self.assertGreaterEqual(disk.percent, 0.0)
        self.assertLessEqual(disk.percent, 100.0)

        ram = sc.get_ram_usage()
        self.assertIsNotNone(ram)
        assert ram is not None
        self.assertGreater(ram.total_bytes, 0)
        self.assertGreaterEqual(ram.available_bytes, 0)
        self.assertEqual(ram.used_bytes, ram.total_bytes - ram.available_bytes)
        self.assertGreaterEqual(ram.percent, 0.0)
        self.assertLessEqual(ram.percent, 100.0)


class TestScannerAndCleaner(unittest.TestCase):
    def setUp(self):
        self.sandbox = tempfile.mkdtemp(prefix="sys_cleanup_test_")
        self.fake_tmp = os.path.join(self.sandbox, "tmp")
        self.fake_root = os.path.join(self.sandbox, "bot")
        self.fake_torrent = os.path.join(self.fake_root, "tmp", "torrent_downloads")
        self.fake_downloads = os.path.join(self.fake_root, "downloads")
        self.fake_hls_custom = os.path.join(self.sandbox, "custom_hls")
        self.fake_convert_custom = os.path.join(self.sandbox, "custom_convert")
        for d in (
            self.fake_tmp,
            self.fake_root,
            self.fake_torrent,
            self.fake_downloads,
            self.fake_hls_custom,
            self.fake_convert_custom,
        ):
            os.makedirs(d, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.sandbox, ignore_errors=True)

    def _scan(self, **kwargs):
        defaults = dict(
            active_jobs=0,
            temp_dir=self.fake_tmp,
            project_root=self.fake_root,
            torrent_dir=self.fake_torrent,
            hls_dir=self.fake_hls_custom,
            convert_dir=self.fake_convert_custom,
            downloads_dirs=[self.fake_downloads],
        )
        defaults.update(kwargs)
        return sc.scan_leftover_temp_media(**defaults)

    def _clean(self, **kwargs):
        defaults = dict(
            active_jobs=0,
            temp_dir=self.fake_tmp,
            project_root=self.fake_root,
            torrent_dir=self.fake_torrent,
            hls_dir=self.fake_hls_custom,
            convert_dir=self.fake_convert_custom,
            downloads_dirs=[self.fake_downloads],
        )
        defaults.update(kwargs)
        return sc.clean_leftover_temp_media(**defaults)

    def test_scan_detects_all_bot_patterns_and_ignores_unrelated(self):
        # Bot temp files & dirs in fake_tmp
        _write_bytes(os.path.join(self.fake_tmp, "direct_link_123456_vid.mp4"), 1000)
        _write_bytes(os.path.join(self.fake_tmp, "direct_archive_abc", "a.mp4"), 500)
        _write_bytes(os.path.join(self.fake_tmp, "direct_split_abc", "part1.mp4"), 400)
        _write_bytes(os.path.join(self.fake_tmp, "hls_job_xyz", "seg0.ts"), 300)
        os.makedirs(os.path.join(self.fake_tmp, "hls_empty_dir"), exist_ok=True)
        _write_bytes(os.path.join(self.fake_tmp, ".hls_12345.mp4"), 200)
        _write_bytes(os.path.join(self.fake_tmp, "hls_ytc_1.txt"), 50)
        _write_bytes(os.path.join(self.fake_tmp, "hls_ytdl_2.txt"), 60)
        _write_bytes(os.path.join(self.fake_tmp, "torrent_abc", "movie.mkv"), 2000)
        _write_bytes(os.path.join(self.fake_tmp, "torrent_split_1", "p1.mp4"), 700)
        _write_bytes(os.path.join(self.fake_tmp, "mf_archive_1", "clip.mp4"), 800)
        _write_bytes(os.path.join(self.fake_tmp, "tg_archive_1", "photo.jpg"), 150)
        _write_bytes(os.path.join(self.fake_tmp, "thumb_1", "thumb.jpg"), 80)
        _write_bytes(os.path.join(self.fake_tmp, "tg_media_abcdef.mp4"), 900)
        _write_bytes(os.path.join(self.fake_tmp, ".convert_999.mp4"), 600)
        _write_bytes(os.path.join(self.fake_tmp, ".convert_888.tmp"), 100)

        # Custom HLS / Convert dirs
        _write_bytes(os.path.join(self.fake_hls_custom, "hls_custom_1", "out.mp4"), 450)
        _write_bytes(os.path.join(self.fake_convert_custom, ".convert_777.mp4"), 350)

        # Owned scratch dirs
        _write_bytes(os.path.join(self.fake_torrent, "some_torrent_folder", "ep1.mkv"), 1500)
        _write_bytes(os.path.join(self.fake_downloads, "leftover_thumb.jpg"), 250)

        # Unrelated files/dirs that MUST be ignored
        unrelated_file = _write_bytes(os.path.join(self.fake_tmp, "random_user_file.txt"), 9999)
        unrelated_dir = os.path.join(self.fake_tmp, "other_app_cache")
        _write_bytes(os.path.join(unrelated_dir, "keep.dat"), 8888)
        env_file = _write_bytes(os.path.join(self.fake_root, ".env"), 100)
        session_file = _write_bytes(os.path.join(self.fake_root, "bot.session"), 100)

        # Optional symlink safety check (skip if OS disallows symlink creation)
        symlink_target = _write_bytes(os.path.join(self.sandbox, "do_not_delete.txt"), 500)
        symlink_path = os.path.join(self.fake_tmp, "direct_link_symlink.mp4")
        symlink_created = False
        try:
            os.symlink(symlink_target, symlink_path)
            symlink_created = True
        except (OSError, NotImplementedError):
            symlink_created = False

        scan = self._scan()
        self.assertTrue(scan.has_leftovers)
        self.assertEqual(scan.total_items, 20)
        self.assertEqual(scan.total_files, 19)  # hls_empty_dir has 0 files
        expected_bytes = (
            1000 + 500 + 400 + 300 + 200 + 50 + 60 + 2000 + 700 + 800
            + 150 + 80 + 900 + 600 + 100 + 450 + 350 + 1500 + 250
        )
        self.assertEqual(scan.total_bytes, expected_bytes)

        found_names = {i.name for i in scan.items}
        self.assertNotIn("random_user_file.txt", found_names)
        self.assertNotIn("other_app_cache", found_names)
        self.assertNotIn("direct_link_symlink.mp4", found_names)
        self.assertIn("hls_empty_dir", found_names)

        # Clean everything (active_jobs=0)
        res = self._clean()
        self.assertEqual(res.removed_items, 20)
        self.assertEqual(res.removed_files, 19)
        self.assertEqual(res.freed_bytes, expected_bytes)
        self.assertEqual(res.failed_items, [])
        self.assertEqual(res.skipped_in_use, 0)

        # Root scratch dirs & unrelated files MUST survive
        self.assertTrue(os.path.isdir(self.fake_torrent))
        self.assertTrue(os.path.isdir(self.fake_downloads))
        self.assertTrue(os.path.isfile(unrelated_file))
        self.assertTrue(os.path.isdir(unrelated_dir))
        self.assertTrue(os.path.isfile(env_file))
        self.assertTrue(os.path.isfile(session_file))
        if symlink_created:
            self.assertTrue(os.path.isfile(symlink_target))

        # Re-scan should now be completely clean
        after = self._scan()
        self.assertFalse(after.has_leftovers)
        self.assertEqual(after.total_items, 0)

    def test_deduplication_when_custom_dirs_match_temp_dir(self):
        _write_bytes(os.path.join(self.fake_tmp, ".hls_dup.mp4"), 300)
        _write_bytes(os.path.join(self.fake_tmp, ".convert_dup.mp4"), 400)
        scan = self._scan(hls_dir=self.fake_tmp, convert_dir=self.fake_tmp)
        self.assertEqual(scan.total_items, 2)
        self.assertEqual(scan.total_bytes, 700)

    def test_active_job_protection_and_force_override(self):
        now = time.time()
        old_mtime = now - 3600  # 1 hour ago (before active job)
        recent_mtime = now - 10  # 10s ago (belongs to active job)

        old_file = _write_bytes(
            os.path.join(self.fake_tmp, "direct_link_old.mp4"), 1000, mtime=old_mtime
        )
        recent_dir = os.path.join(self.fake_tmp, "hls_active_job")
        recent_seg = _write_bytes(
            os.path.join(recent_dir, "seg1.ts"), 2000, mtime=recent_mtime
        )
        # Even if dir mtime itself were old, child mtime is recent -> protected
        os.utime(recent_dir, (old_mtime, old_mtime))

        scan = self._scan(active_jobs=1, active_since=now - 120, now=now)
        self.assertEqual(scan.total_items, 1)
        self.assertEqual(scan.items[0].name, "direct_link_old.mp4")
        self.assertEqual(len(scan.protected_items), 1)
        self.assertEqual(scan.protected_items[0].name, "hls_active_job")
        self.assertTrue(scan.protected_items[0].in_use)

        # Safe /clean removes old leftover, skips active item
        res = self._clean(force=False, active_jobs=1, active_since=now - 120, now=now)
        self.assertEqual(res.removed_items, 1)
        self.assertEqual(res.freed_bytes, 1000)
        self.assertEqual(res.skipped_in_use, 1)
        self.assertEqual(res.skipped_in_use_bytes, 2000)
        self.assertFalse(os.path.exists(old_file))
        self.assertTrue(os.path.exists(recent_seg))

        # /clean force removes protected item too
        res_force = self._clean(force=True, active_jobs=1, active_since=now - 120, now=now)
        self.assertEqual(res_force.removed_items, 1)
        self.assertEqual(res_force.freed_bytes, 2000)
        self.assertEqual(res_force.skipped_in_use, 0)
        self.assertFalse(os.path.exists(recent_dir))

    def test_clean_continues_when_one_item_fails(self):
        f1 = _write_bytes(os.path.join(self.fake_tmp, "direct_link_1.mp4"), 500)
        f2 = _write_bytes(os.path.join(self.fake_tmp, "direct_link_2.mp4"), 600)
        orig_remove = os.remove

        def flaky_remove(path):
            if os.path.abspath(path) == os.path.abspath(f1):
                raise PermissionError("file in use")
            return orig_remove(path)

        with patch("app.utils.system_cleanup.os.remove", side_effect=flaky_remove):
            res = self._clean()

        self.assertEqual(res.removed_items, 1)
        self.assertEqual(res.freed_bytes, 600)
        self.assertEqual(len(res.failed_items), 1)
        self.assertEqual(res.failed_items[0][0], "direct_link_1.mp4")
        self.assertTrue(os.path.exists(f1))
        self.assertFalse(os.path.exists(f2))


class TestSystemBotHandlers(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot_main._clean_in_progress = False

    def tearDown(self):
        bot_main._clean_in_progress = False

    def _sample_snapshot(self, with_leftovers: bool = True) -> sc.SystemStatusSnapshot:
        items = (
            [
                sc.TempMediaItem(
                    path="/tmp/hls_1",
                    name="hls_1",
                    category="hls",
                    is_dir=True,
                    size_bytes=50 * 1024 * 1024,
                    file_count=12,
                    latest_mtime=1000.0,
                )
            ]
            if with_leftovers
            else []
        )
        return sc.SystemStatusSnapshot(
            disk=sc.DiskUsage("/opt/bot", 20 * 1024**3, 12 * 1024**3, 8 * 1024**3, 60.0),
            temp_disk=None,
            ram=sc.RamUsage(
                total_bytes=1024**3,
                used_bytes=512 * 1024**2,
                available_bytes=512 * 1024**2,
                percent=50.0,
                process_rss_bytes=64 * 1024**2,
            ),
            scan=sc.TempScanResult(items=items, protected_items=[], scanned_roots=["/tmp"], active_jobs=0),
            active_jobs=0,
        )

    async def test_owner_auth_for_status_clean_and_callbacks(self):
        # Fail-closed when OWNER_ID == 0
        with patch.object(bot_main, "OWNER_ID", 0):
            msg, _ = _make_message(999, "/status")
            with patch.object(bot_main, "collect_system_status") as m_st:
                await bot_main.system_status_handler(MagicMock(), msg)
                m_st.assert_not_called()
                self.assertIn("OWNER_ID", msg.reply_text.call_args.args[0])

        # Non-owner denied
        with patch.object(bot_main, "OWNER_ID", 111222):
            for handler, cmd_text in (
                (bot_main.system_status_handler, "/status"),
                (bot_main.system_clean_handler, "/clean"),
            ):
                msg, _ = _make_message(999999, cmd_text)
                with patch.object(bot_main, "collect_system_status") as m_st, \
                     patch.object(bot_main, "clean_leftover_temp_media") as m_cl:
                    await handler(MagicMock(), msg)
                    m_st.assert_not_called()
                    m_cl.assert_not_called()
                    self.assertIn("Akses ditolak", msg.reply_text.call_args.args[0])

            for cb_data in ("sys_status_refresh", "sys_clean"):
                cb = _make_callback(999999, cb_data)
                with patch.object(bot_main, "collect_system_status") as m_st, \
                     patch.object(bot_main, "clean_leftover_temp_media") as m_cl:
                    await bot_main.system_callback_handler(MagicMock(), cb)
                    m_st.assert_not_called()
                    m_cl.assert_not_called()
                    cb.answer.assert_awaited_once()
                    self.assertTrue(cb.answer.call_args.kwargs.get("show_alert"))

    async def test_owner_status_with_and_without_leftovers(self):
        with patch.object(bot_main, "OWNER_ID", 42):
            # With leftovers -> shows clean button
            msg, _ = _make_message(42, "/status")
            snap = self._sample_snapshot(with_leftovers=True)
            with patch.object(bot_main, "collect_system_status", return_value=snap), \
                 patch.object(bot_main, "safe_edit", new=AsyncMock()) as m_edit:
                await bot_main.system_status_handler(MagicMock(), msg)
                text = m_edit.call_args.args[1]
                kb = m_edit.call_args.kwargs.get("reply_markup")
                self.assertIn("Cakera Keras", text)
                self.assertIn("Memori (RAM)", text)
                self.assertIn("50.00 MB", text)
                self.assertIn("HLS", text)
                callbacks = [btn.callback_data for row in kb.inline_keyboard for btn in row]
                self.assertIn("sys_clean", callbacks)
                self.assertIn("sys_status_refresh", callbacks)

            # Without leftovers -> omits clean button
            msg2, _ = _make_message(42, "/status")
            snap_clean = self._sample_snapshot(with_leftovers=False)
            with patch.object(bot_main, "collect_system_status", return_value=snap_clean), \
                 patch.object(bot_main, "safe_edit", new=AsyncMock()) as m_edit2:
                await bot_main.system_status_handler(MagicMock(), msg2)
                text2 = m_edit2.call_args.args[1]
                kb2 = m_edit2.call_args.kwargs.get("reply_markup")
                self.assertIn("Tiada sisa temp/media dikesan", text2)
                callbacks2 = [btn.callback_data for row in kb2.inline_keyboard for btn in row]
                self.assertNotIn("sys_clean", callbacks2)
                self.assertIn("sys_status_refresh", callbacks2)

    async def test_owner_clean_and_force_and_double_click_guard(self):
        sample_res = sc.CleanupResult(
            removed_items=2,
            removed_files=5,
            freed_bytes=10 * 1024 * 1024,
            skipped_in_use=0,
            skipped_in_use_bytes=0,
            failed_items=[],
            active_jobs=0,
            disk_before=sc.DiskUsage("/opt/bot", 20 * 1024**3, 12 * 1024**3, 8 * 1024**3, 60.0),
            disk_after=sc.DiskUsage("/opt/bot", 20 * 1024**3, 12 * 1024**3, 8 * 1024**3, 60.0),
            categories_cleaned={"hls": (2, 10 * 1024 * 1024)},
        )

        with patch.object(bot_main, "OWNER_ID", 42):
            # /clean (force=False)
            msg, _ = _make_message(42, "/clean", ["clean"])
            with patch.object(bot_main, "clean_leftover_temp_media", return_value=sample_res) as m_cl, \
                 patch.object(bot_main, "safe_edit", new=AsyncMock()) as m_edit:
                await bot_main.system_clean_handler(MagicMock(), msg)
                m_cl.assert_called_once_with(force=False)
                self.assertIn("10.00 MB", m_edit.call_args.args[1])

            # /clean force (force=True)
            msg_f, _ = _make_message(42, "/clean force", ["clean", "force"])
            with patch.object(bot_main, "clean_leftover_temp_media", return_value=sample_res) as m_clf, \
                 patch.object(bot_main, "safe_edit", new=AsyncMock()):
                await bot_main.system_clean_handler(MagicMock(), msg_f)
                m_clf.assert_called_once_with(force=True)

            # Double-click race guard on sys_clean callback
            shared_msg = MagicMock()
            cb1 = _make_callback(42, "sys_clean")
            cb2 = _make_callback(42, "sys_clean")
            cb1.message = shared_msg
            cb2.message = shared_msg

            clean_calls = 0

            def slow_clean(force=False):
                nonlocal clean_calls
                clean_calls += 1
                time.sleep(0.05)
                return sample_res

            with patch.object(bot_main, "clean_leftover_temp_media", side_effect=slow_clean), \
                 patch.object(bot_main, "safe_edit", new=AsyncMock()):
                await asyncio.gather(
                    bot_main.system_callback_handler(MagicMock(), cb1),
                    bot_main.system_callback_handler(MagicMock(), cb2),
                )

            self.assertEqual(clean_calls, 1)
            self.assertTrue(cb2.answer.call_args.kwargs.get("show_alert"))
            self.assertFalse(bot_main._clean_in_progress)


if __name__ == "__main__":
    unittest.main()
