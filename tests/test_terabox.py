"""Unit tests for TeraBox pagination, SSR completion, and folder listing."""

from __future__ import annotations

import asyncio
import json
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

os.environ.setdefault("MONGO_URI", "mongodb://127.0.0.1:27017/telegram_forwarder_test")
os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0123456789abcdef0123456789abcdef")
os.environ.setdefault("BOT_TOKEN", "123456:TEST_TOKEN_DO_NOT_USE")

from app.terabox.client import (
    TeraBoxClient,
    _merge_file_items,
    _parse_has_more,
    _surl_variants,
)
from app.terabox.handler import (
    _collect_own_files,
    _pending_tb_folders,
    navigate_temp_folder,
)


def _make_entries(start: int, count: int, prefix: str = "file", isdir: int = 0):
    return [
        {
            "fs_id": start + i,
            "server_filename": f"{prefix}_{start + i}.mp4" if not isdir else f"{prefix}_{start + i}",
            "path": f"/temp/{prefix}_{start + i}.mp4" if not isdir else f"/temp/{prefix}_{start + i}",
            "size": 1024 if not isdir else 0,
            "isdir": isdir,
        }
        for i in range(count)
    ]


class _FakeResponse:
    def __init__(self, payload, status: int = 200, url: str = "https://www.terabox.com/share/list"):
        self._payload = payload
        self.status = status
        self.url = MagicMock()
        self.url.scheme = "https"
        self.url.host = "www.terabox.com"

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self, content_type=None):
        return self._payload


class _FakeSession:
    def __init__(self, handler):
        self._handler = handler

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def get(self, url, **kwargs):
        return self._handler(url, kwargs)


class TestTeraBoxHelpers(unittest.TestCase):
    def test_parse_has_more_variants(self):
        self.assertIs(_parse_has_more({"has_more": 1}), True)
        self.assertIs(_parse_has_more({"has_more": 0}), False)
        self.assertIs(_parse_has_more({"has_more": True}), True)
        self.assertIs(_parse_has_more({"has_more": False}), False)
        self.assertIs(_parse_has_more({"has_more": "1"}), True)
        self.assertIs(_parse_has_more({"has_more": "0"}), False)
        self.assertIs(_parse_has_more({"has_more": "true"}), True)
        self.assertIs(_parse_has_more({"has_more": "false"}), False)
        self.assertIs(_parse_has_more({"hasMore": 1}), True)
        self.assertIs(_parse_has_more({"hasMore": "0"}), False)
        self.assertIsNone(_parse_has_more({}))
        self.assertIsNone(_parse_has_more({"has_more": None}))

    def test_surl_variants(self):
        self.assertEqual(_surl_variants("1abcXYZ", prefer_no_prefix=True), ["abcXYZ", "1abcXYZ"])
        self.assertEqual(_surl_variants("1abcXYZ", prefer_no_prefix=False), ["1abcXYZ", "abcXYZ"])
        self.assertEqual(_surl_variants("abcXYZ", prefer_no_prefix=True), ["abcXYZ", "1abcXYZ"])
        self.assertEqual(_surl_variants("abcXYZ", prefer_no_prefix=False), ["1abcXYZ", "abcXYZ"])

    def test_merge_file_items_deduplicates_preserving_order(self):
        a = _make_entries(1, 3)
        b = _make_entries(2, 4)
        merged = _merge_file_items(a, b)
        self.assertEqual([x["fs_id"] for x in merged], [1, 2, 3, 4, 5])


class TestTeraBoxSSRAndSharePagination(unittest.IsolatedAsyncioTestCase):
    def test_parse_share_html_extracts_files_total_has_more_randsk_and_from_ssr(self):
        ssr_files = _make_entries(1, 17)
        state = {
            "pinia": {
                "share": {
                    "shareInfo": {
                        "shareid": "999888",
                        "uk": "777666",
                        "sign": "abc123",
                        "timestamp": "1700000000",
                        "filesTotal": 65,
                        "randsk": "encoded%2Frandsk",
                    },
                    "shareFiles": ssr_files,
                    "hasMore": True,
                }
            }
        }
        html = f"<html><script>window.__INITIAL_STATE__ = {json.dumps(state)};</script></html>"

        parsed = TeraBoxClient._parse_share_html(html)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["shareid"], "999888")
        self.assertEqual(parsed["uk"], "777666")
        self.assertEqual(len(parsed["file_list"]), 17)
        self.assertEqual(parsed["files_total"], 65)
        self.assertIs(parsed["has_more"], True)
        self.assertEqual(parsed["randsk"], "encoded%2Frandsk")
        self.assertIs(parsed["_from_ssr"], True)

    async def test_complete_share_info_paginates_17_ssr_items_to_all_65(self):
        client = TeraBoxClient("fake_ndus")
        client._share_uk = "777666"
        client._share_id = "999888"

        all_65 = _make_entries(1, 65)
        pages = {
            1: {"errno": 0, "list": all_65[0:17]},
            2: {"errno": 0, "list": all_65[17:34]},
            3: {"errno": 0, "list": all_65[34:51]},
            4: {"errno": 0, "list": all_65[51:65]},
            5: {"errno": 0, "list": []},
        }

        async def fake_fetch_su(surl, share_host, page=1, num=100):
            client._randsk = "token_from_shorturlinfo"
            return {"errno": 0, "shareid": 999888, "uk": 777666, "randsk": "token_from_shorturlinfo", "list": all_65[0:17]}

        async def fake_short_url_list(surl, remote_dir="", page=1, num=100, share_host=None):
            return pages.get(page, {"errno": 0, "list": []})

        info = {
            "errno": 0,
            "shareid": "999888",
            "uk": "777666",
            "file_list": all_65[:17],
            "files_total": 65,
            "_from_ssr": True,
        }

        with patch.object(client, "_fetch_shorturlinfo_with_jar", side_effect=fake_fetch_su) as mock_su, \
             patch.object(client, "short_url_list", side_effect=fake_short_url_list):
            completed = await client._complete_share_info(info, "1abcXYZ", "1024terabox.com")

        mock_su.assert_awaited_once()
        self.assertEqual(client._randsk, "token_from_shorturlinfo")
        self.assertEqual(len(completed["file_list"]), 65)
        self.assertEqual([x["fs_id"] for x in completed["file_list"]], list(range(1, 66)))

    async def test_complete_share_info_paginates_ssr_17_items_without_files_total_or_has_more(self):
        client = TeraBoxClient("fake_ndus")
        client._share_uk = "777666"
        client._share_id = "999888"
        client._randsk = "already_have_randsk"

        all_65 = _make_entries(1, 65)
        pages = {
            1: {"errno": 0, "list": all_65[0:20]},
            2: {"errno": 0, "list": all_65[20:40]},
            3: {"errno": 0, "list": all_65[40:65]},
            4: {"errno": 0, "list": []},
        }

        async def fake_short_url_list(surl, remote_dir="", page=1, num=100, share_host=None):
            return pages.get(page, {"errno": 0, "list": []})

        info = {
            "errno": 0,
            "shareid": "999888",
            "uk": "777666",
            "file_list": all_65[:17],
            "_from_ssr": True,
        }

        with patch.object(client, "short_url_list", side_effect=fake_short_url_list):
            completed = await client._complete_share_info(info, "1abcXYZ", "1024terabox.com")

        self.assertEqual(len(completed["file_list"]), 65)

    async def test_complete_share_info_preserves_ssr_items_and_falls_back_to_shorturlinfo_pagination(self):
        client = TeraBoxClient("fake_ndus")
        client._share_uk = "777666"
        client._share_id = "999888"

        all_40 = _make_entries(1, 40)

        async def fake_fetch_su(surl, share_host, page=1, num=100):
            if page == 1:
                return {"errno": 0, "shareid": 999888, "uk": 777666, "list": all_40[0:17]}
            if page == 2:
                return {"errno": 0, "list": all_40[17:34]}
            if page == 3:
                return {"errno": 0, "list": all_40[34:40]}
            return {"errno": 0, "list": []}

        info = {
            "errno": 0,
            "shareid": "999888",
            "uk": "777666",
            "file_list": all_40[:17],
            "files_total": 40,
            "_from_ssr": True,
        }

        with patch.object(client, "_fetch_shorturlinfo_with_jar", side_effect=fake_fetch_su), \
             patch.object(client, "short_url_list_all", new=AsyncMock(return_value={"errno": 105})):
            completed = await client._complete_share_info(info, "1abcXYZ", "1024terabox.com")

        self.assertEqual(len(completed["file_list"]), 40)
        self.assertEqual([x["fs_id"] for x in completed["file_list"]], list(range(1, 41)))

    async def test_complete_share_info_keeps_ssr_items_if_all_fallbacks_fail(self):
        client = TeraBoxClient("fake_ndus")
        client._share_uk = "777666"
        client._share_id = "999888"
        ssr_17 = _make_entries(1, 17)

        info = {
            "errno": 0,
            "shareid": "999888",
            "uk": "777666",
            "file_list": ssr_17,
            "files_total": 65,
            "_from_ssr": True,
        }

        with patch.object(client, "_fetch_shorturlinfo_with_jar", new=AsyncMock(return_value={"errno": 400210})), \
             patch.object(client, "short_url_list_all", new=AsyncMock(return_value={"errno": 105})):
            completed = await client._complete_share_info(info, "1abcXYZ", "1024terabox.com")

        self.assertEqual(len(completed["file_list"]), 17)

    async def test_short_url_list_tries_surl_variants_and_caches_working_pair(self):
        client = TeraBoxClient("fake_ndus")
        client._share_domain = "https://www.terabox.com"
        client._share_uk = "777666"
        client._share_id = "999888"

        seen_calls = []

        def fake_get(url, kwargs):
            seen_calls.append(url)
            # Only the with-prefix variant succeeds on this mock server
            if "shorturl=1abcXYZ" in url:
                if "page=1" in url:
                    return _FakeResponse({"errno": 0, "list": _make_entries(1, 2)})
                if "page=2" in url:
                    return _FakeResponse({"errno": 0, "list": _make_entries(3, 2)})
            return _FakeResponse({"errno": 105, "list": []})

        with patch("app.terabox.client.aiohttp.TCPConnector", return_value=MagicMock()), \
             patch("app.terabox.client.aiohttp.ClientSession", return_value=_FakeSession(fake_get)):
            r1 = await client.short_url_list("1abcXYZ", page=1)
            r2 = await client.short_url_list("1abcXYZ", page=2)

        self.assertEqual(r1["errno"], 0)
        self.assertEqual(r2["errno"], 0)
        self.assertEqual(client._share_list_working, ("https://www.terabox.com", "1abcXYZ"))
        # Page 1 tried no-prefix (failed) then with-prefix (succeeded);
        # Page 2 went straight to cached with-prefix (1 request only).
        self.assertEqual(len(seen_calls), 3)
        self.assertIn("shorturl=abcXYZ", seen_calls[0])
        self.assertIn("shorturl=1abcXYZ", seen_calls[1])
        self.assertIn("shorturl=1abcXYZ", seen_calls[2])
        self.assertIn("page=2", seen_calls[2])


class TestTeraBoxOwnDirPaginationAndHandler(unittest.IsolatedAsyncioTestCase):
    async def test_get_remote_dir_all_paginates_65_files_without_has_more(self):
        client = TeraBoxClient("fake_ndus")
        all_65 = _make_entries(1, 65)
        pages = {
            1: {"errno": 0, "list": all_65[0:17]},
            2: {"errno": 0, "list": all_65[17:34]},
            3: {"errno": 0, "list": all_65[34:51]},
            4: {"errno": 0, "list": all_65[51:65]},
            5: {"errno": 0, "list": []},
        }

        async def fake_get_remote_dir(remote_dir, page=1, num=100):
            return pages.get(page, {"errno": 0, "list": []})

        with patch.object(client, "get_remote_dir", side_effect=fake_get_remote_dir) as mock_grd:
            res = await client.get_remote_dir_all("/terabox_temp_123/Folder", num=100)

        self.assertEqual(res["errno"], 0)
        self.assertEqual(len(res["list"]), 65)
        self.assertEqual([x["fs_id"] for x in res["list"]], list(range(1, 66)))
        self.assertEqual(mock_grd.await_count, 5)

    async def test_get_remote_dir_all_stops_when_endpoint_repeats_page_1(self):
        client = TeraBoxClient("fake_ndus")
        page1_items = _make_entries(1, 17)

        async def repeating_dir(remote_dir, page=1, num=100):
            return {"errno": 0, "list": page1_items}

        with patch.object(client, "get_remote_dir", side_effect=repeating_dir) as mock_grd:
            res = await client.get_remote_dir_all("/terabox_temp_123")

        self.assertEqual(len(res["list"]), 17)
        # Page 1 collected 17 items; page 2 saw 0 new items and stopped immediately
        self.assertEqual(mock_grd.await_count, 2)

    async def test_get_remote_dir_all_respects_explicit_has_more_zero_and_string_zero(self):
        client = TeraBoxClient("fake_ndus")
        items = _make_entries(1, 10)

        for has_more_val in (0, "0", False):
            with patch.object(
                client,
                "get_remote_dir",
                new=AsyncMock(return_value={"errno": 0, "list": items, "has_more": has_more_val}),
            ) as mock_grd:
                res = await client.get_remote_dir_all("/terabox_temp_123")
                self.assertEqual(len(res["list"]), 10)
                self.assertEqual(mock_grd.await_count, 1)

    async def test_collect_own_files_collects_all_65_plus_nested_subfolder_files(self):
        client = TeraBoxClient("fake_ndus")
        root_files = _make_entries(1, 50)
        sub_folder = {
            "fs_id": 9000,
            "server_filename": "Sub",
            "path": "/temp/Sub",
            "size": 0,
            "isdir": 1,
        }
        sub_files = _make_entries(101, 20)

        async def fake_get_remote_dir(remote_dir, page=1, num=100):
            if remote_dir == "/temp":
                if page == 1:
                    return {"errno": 0, "list": root_files[:17]}
                if page == 2:
                    return {"errno": 0, "list": root_files[17:34]}
                if page == 3:
                    return {"errno": 0, "list": root_files[34:50] + [sub_folder]}
                return {"errno": 0, "list": []}
            if remote_dir == "/temp/Sub":
                if page == 1:
                    return {"errno": 0, "list": sub_files[:17]}
                if page == 2:
                    return {"errno": 0, "list": sub_files[17:20]}
                return {"errno": 0, "list": []}
            return {"errno": 0, "list": []}

        with patch.object(client, "get_remote_dir", side_effect=fake_get_remote_dir):
            collected = await _collect_own_files(client, "/temp", depth=0, max_depth=5)

        self.assertEqual(len(collected), 70)
        self.assertEqual(
            [x["fs_id"] for x in collected],
            list(range(1, 51)) + list(range(101, 121)),
        )

    async def test_navigate_temp_folder_shows_all_65_files_not_17(self):
        client = TeraBoxClient("fake_ndus")
        all_65 = _make_entries(1, 65)

        async def fake_get_remote_dir(remote_dir, page=1, num=100):
            start = (page - 1) * 17
            return {"errno": 0, "list": all_65[start : start + 17]}

        prompt_msg = MagicMock()
        prompt_msg.delete = AsyncMock()
        captured = {}

        async def fake_reply_text(text, reply_markup=None):
            captured["text"] = text
            captured["reply_markup"] = reply_markup
            # Resolve the pending navigation future as if the user tapped "files"
            nav_key = "42_0"
            if nav_key in _pending_tb_folders:
                _pending_tb_folders[nav_key]["future"].set_result("files")
            return prompt_msg

        message = MagicMock()
        message.reply_text = AsyncMock(side_effect=fake_reply_text)
        bot = MagicMock()

        with patch.object(client, "get_remote_dir", side_effect=fake_get_remote_dir):
            target_path, mode = await navigate_temp_folder(
                bot, 42, message, client, "/terabox_temp_xyz"
            )

        self.assertEqual((target_path, mode), ("/terabox_temp_xyz", "files_only"))
        self.assertIn("65 fail", captured["text"])
        buttons = [
            btn.text
            for row in captured["reply_markup"].inline_keyboard
            for btn in row
        ]
        self.assertIn("📄 Fail Semasa Sahaja (65)", buttons)


if __name__ == "__main__":
    unittest.main()
