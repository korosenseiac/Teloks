"""Unit and real-ffmpeg integration tests for Direct-specific video -> MP4 converter."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

os.environ.setdefault("MONGO_URI", "mongodb://127.0.0.1:27017/telegram_forwarder_test")
os.environ.setdefault("API_ID", "12345")
os.environ.setdefault("API_HASH", "0123456789abcdef0123456789abcdef")
os.environ.setdefault("BOT_TOKEN", "123456:TEST_TOKEN_DO_NOT_USE")

from app.direct import converter as direct_conv
from app.utils import video_compressor


def _ffmpeg_ok() -> bool:
    return shutil.which("ffmpeg") is not None and shutil.which("ffprobe") is not None


def _probe_file(path: str) -> dict:
    out = subprocess.run(
        [
            "ffprobe", "-v", "error",
            "-show_entries", "stream=codec_type,codec_name",
            "-show_entries", "format=format_name",
            "-of", "json",
            path,
        ],
        capture_output=True,
        text=True,
    )
    if out.returncode != 0 or not out.stdout:
        return {}
    return json.loads(out.stdout)


def _make_video(path: str, vcodec: str, acodec: str, *, duration: str = "2") -> bool:
    return (
        subprocess.run(
            [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-f", "lavfi", "-i", "testsrc=size=320x240:rate=25",
                "-f", "lavfi", "-i", "sine=frequency=440",
                "-t", duration,
                "-c:v", vcodec, "-c:a", acodec,
                path,
            ],
            capture_output=True,
        ).returncode
        == 0
    )


def _faststart_ok(path: str) -> bool:
    with open(path, "rb") as fh:
        head = fh.read(16384)
    moov, mdat = head.find(b"moov"), head.find(b"mdat")
    return 0 <= moov < mdat


class TestDirectConverterDecisions(unittest.TestCase):
    def test_detection_and_isolation_from_torrent_converter(self):
        for ext in (
            ".mkv", ".avi", ".mov", ".webm", ".flv", ".ts", ".m2ts",
            ".wmv", ".m4v", ".3gp", ".ogv", ".mpg", ".mpeg", ".mts", ".3g2", ".qt",
        ):
            self.assertTrue(direct_conv.is_direct_video(f"sample{ext}"), ext)
            self.assertTrue(direct_conv.needs_mp4_conversion(f"sample{ext}"), ext)
            self.assertTrue(direct_conv.needs_mp4_conversion(f"SAMPLE{ext.upper()}"), ext)

        # Already MP4 -> never converted
        self.assertTrue(direct_conv.is_direct_video("movie.mp4"))
        self.assertFalse(direct_conv.needs_mp4_conversion("movie.mp4"))
        self.assertFalse(direct_conv.needs_mp4_conversion("MOVIE.MP4"))

        # Non-videos -> never converted
        for name in ("photo.jpg", "pack.zip", "doc.pdf", "song.mp3", ""):
            self.assertFalse(direct_conv.is_direct_video(name), name)
            self.assertFalse(direct_conv.needs_mp4_conversion(name), name)

        # Feature toggle disables Direct conversion cleanly
        with patch.object(direct_conv, "DIRECT_VIDEO_TO_MP4", False):
            self.assertFalse(direct_conv.needs_mp4_conversion("movie.avi"))

        # Isolation: app.utils.video_compressor stays MKV-only (Torrent unaffected)
        self.assertTrue(video_compressor.is_convertible("movie.mkv"))
        self.assertFalse(video_compressor.is_convertible("clip.avi"))
        self.assertFalse(video_compressor.is_convertible("clip.webm"))
        self.assertFalse(video_compressor.is_convertible("clip.mov"))

    def test_decide_plan_and_ffmpeg_args(self):
        def _probe(streams, fmt="matroska,webm"):
            return {"streams": streams, "format": {"format_name": fmt}}

        # 1. Pure stream copy (h264 + aac)
        modes, info, reason = direct_conv._decide_plan(
            _probe([
                {"index": 0, "codec_type": "video", "codec_name": "h264"},
                {"index": 1, "codec_type": "audio", "codec_name": "aac"},
            ]),
            allow_reencode=True,
        )
        self.assertEqual(modes, ["copy", "copy-video-aac", "fast-transcode"])
        self.assertEqual(reason, "")
        self.assertFalse(info["needs_adtstoasc"])
        args = direct_conv._build_ffmpeg_args("in.mkv", "out.mp4", "copy", **info)
        self.assertIn("-c", args)
        self.assertIn("copy", args)
        self.assertIn("-threads", args)
        self.assertEqual(args[args.index("-threads") + 1], "1")
        self.assertIn("+faststart", args)
        self.assertNotIn("-tag:v", args)

        # 2. HEVC gets -tag:v hvc1 for iOS/Telegram compatibility
        modes, info, _ = direct_conv._decide_plan(
            _probe([
                {"index": 0, "codec_type": "video", "codec_name": "hevc"},
                {"index": 1, "codec_type": "audio", "codec_name": "aac"},
            ]),
            allow_reencode=True,
        )
        self.assertEqual(modes[0], "copy")
        args_hevc = direct_conv._build_ffmpeg_args("in.mkv", "out.mp4", "copy", **info)
        self.assertIn("-tag:v", args_hevc)
        self.assertEqual(args_hevc[args_hevc.index("-tag:v") + 1], "hvc1")

        # 3. MPEG-TS + AAC gets -bsf:a aac_adtstoasc on copy
        modes, info, _ = direct_conv._decide_plan(
            _probe(
                [
                    {"index": 0, "codec_type": "video", "codec_name": "h264"},
                    {"index": 1, "codec_type": "audio", "codec_name": "aac"},
                ],
                fmt="mpegts",
            ),
            allow_reencode=True,
        )
        self.assertEqual(modes[0], "copy")
        self.assertTrue(info["needs_adtstoasc"])
        args_ts = direct_conv._build_ffmpeg_args("in.ts", "out.mp4", "copy", **info)
        self.assertIn("-bsf:a", args_ts)
        self.assertEqual(args_ts[args_ts.index("-bsf:a") + 1], "aac_adtstoasc")

        # 4. VP9 + Opus -> video stream copy + AAC audio (zero video re-encoding)
        modes, info, _ = direct_conv._decide_plan(
            _probe([
                {"index": 0, "codec_type": "video", "codec_name": "vp9"},
                {"index": 1, "codec_type": "audio", "codec_name": "opus"},
            ]),
            allow_reencode=True,
        )
        self.assertEqual(modes, ["copy-video-aac", "fast-transcode"])
        args_vp9 = direct_conv._build_ffmpeg_args("in.webm", "out.mp4", "copy-video-aac", **info)
        self.assertIn("-c:v", args_vp9)
        self.assertEqual(args_vp9[args_vp9.index("-c:v") + 1], "copy")
        self.assertEqual(args_vp9[args_vp9.index("-c:a") + 1], "aac")

        # 5. H.264 + AC3 -> copy-video-aac
        modes, _, _ = direct_conv._decide_plan(
            _probe([
                {"index": 0, "codec_type": "video", "codec_name": "h264"},
                {"index": 1, "codec_type": "audio", "codec_name": "ac3"},
            ]),
            allow_reencode=True,
        )
        self.assertEqual(modes[0], "copy-video-aac")

        # 6. VP8 / WMV3 -> fast-transcode with ultrafast + zerolatency + bounded threads + even scale
        for vc, ac in (("vp8", "vorbis"), ("wmv3", "wmav2"), ("flv1", "mp3")):
            modes, info, reason = direct_conv._decide_plan(
                _probe([
                    {"index": 0, "codec_type": "video", "codec_name": vc},
                    {"index": 1, "codec_type": "audio", "codec_name": ac},
                ]),
                allow_reencode=True,
            )
            self.assertEqual(modes, ["fast-transcode"], vc)
            self.assertEqual(reason, "", vc)
            args_ft = direct_conv._build_ffmpeg_args("in.vid", "out.mp4", "fast-transcode", **info)
            self.assertEqual(args_ft[args_ft.index("-c:v") + 1], "libx264")
            self.assertEqual(args_ft[args_ft.index("-preset") + 1], "ultrafast")
            self.assertEqual(args_ft[args_ft.index("-tune") + 1], "zerolatency")
            self.assertLessEqual(int(args_ft[args_ft.index("-threads") + 1]), direct_conv.DIRECT_REENCODE_THREADS)
            self.assertIn("scale=trunc(iw/2)*2:trunc(ih/2)*2", args_ft)

        # 7. attached_pic cover art stream is skipped in favor of real video stream
        modes, info, _ = direct_conv._decide_plan(
            _probe([
                {"index": 0, "codec_type": "video", "codec_name": "mjpeg", "disposition": {"attached_pic": 1}},
                {"index": 1, "codec_type": "video", "codec_name": "h264", "disposition": {"attached_pic": 0}},
                {"index": 2, "codec_type": "audio", "codec_name": "aac"},
            ]),
            allow_reencode=True,
        )
        self.assertEqual(info["video_index"], 1)
        self.assertEqual(info["vcodec"], "h264")
        self.assertEqual(modes[0], "copy")
        args_cov = direct_conv._build_ffmpeg_args("in.mkv", "out.mp4", "copy", **info)
        self.assertIn("0:1", args_cov)

        # 8. allow_reencode=False skips unsupported video codecs
        modes, _, reason = direct_conv._decide_plan(
            _probe([{"index": 0, "codec_type": "video", "codec_name": "vp8"}]),
            allow_reencode=False,
        )
        self.assertEqual(modes, [])
        self.assertEqual(reason, direct_conv.R_UNSUPPORTED_VIDEO)


@unittest.skipUnless(_ffmpeg_ok(), "ffmpeg/ffprobe required for Direct converter integration tests")
class TestDirectConverterRealFFmpeg(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.work = tempfile.mkdtemp(prefix="direct_conv_test_")

    def tearDown(self):
        shutil.rmtree(self.work, ignore_errors=True)

    async def test_remux_and_transcode_formats(self):
        cases = [
            ("direct_link_1001_clip.mkv", "clip.mkv", "libx264", "aac", "h264", "aac"),
            ("direct_link_1002_clip.avi", "clip.avi", "mpeg4", "libmp3lame", "mpeg4", "mp3"),
            ("direct_link_1003_clip.ts", "clip.ts", "libx264", "aac", "h264", "aac"),
            ("direct_link_1004_clip.webm", "clip.webm", "libvpx-vp9", "libopus", "vp9", "aac"),
            ("direct_link_1005_vp8.webm", "vp8.webm", "libvpx", "libvorbis", "h264", "aac"),
        ]
        for disk_name, display_name, vc, ac, want_v, want_a in cases:
            src = os.path.join(self.work, disk_name)
            self.assertTrue(_make_video(src, vc, ac), f"failed to build {disk_name}")
            res = await direct_conv.convert_direct_video_to_mp4(src, display_name)
            self.assertTrue(res.converted, f"{display_name}: reason={res.reason}")
            self.assertTrue(res.name.endswith(".mp4"), res.name)
            self.assertEqual(res.name, os.path.splitext(display_name)[0] + ".mp4")
            self.assertTrue(os.path.exists(res.path))
            self.assertFalse(os.path.exists(src), f"source {src} should be removed")
            self.assertEqual(res.size, os.path.getsize(res.path))
            self.assertTrue(_faststart_ok(res.path), f"faststart missing for {display_name}")
            probed = _probe_file(res.path)
            codecs = {s["codec_type"]: s["codec_name"] for s in probed.get("streams", [])}
            self.assertEqual(codecs.get("video"), want_v, f"{display_name}: {codecs}")
            self.assertEqual(codecs.get("audio"), want_a, f"{display_name}: {codecs}")

    async def test_mp4_input_untouched(self):
        src = os.path.join(self.work, "direct_link_2001_already.mp4")
        self.assertTrue(_make_video(src, "libx264", "aac"))
        orig_size = os.path.getsize(src)
        res = await direct_conv.convert_direct_video_to_mp4(src, "already.mp4")
        self.assertFalse(res.converted)
        self.assertEqual(res.reason, direct_conv.R_ALREADY_MP4)
        self.assertEqual(res.path, src)
        self.assertEqual(res.size, orig_size)
        self.assertTrue(os.path.exists(src))

    async def test_same_display_name_no_disk_collision(self):
        src1 = os.path.join(self.work, "direct_link_111111_video.mkv")
        src2 = os.path.join(self.work, "direct_link_222222_video.mkv")
        self.assertTrue(_make_video(src1, "libx264", "aac"))
        self.assertTrue(_make_video(src2, "libx264", "aac"))

        res1 = await direct_conv.convert_direct_video_to_mp4(src1, "video.mkv")
        res2 = await direct_conv.convert_direct_video_to_mp4(src2, "video.mkv")
        self.assertTrue(res1.converted and res2.converted)
        self.assertEqual(res1.name, "video.mp4")
        self.assertEqual(res2.name, "video.mp4")
        self.assertNotEqual(res1.path, res2.path)
        self.assertTrue(os.path.exists(res1.path) and os.path.exists(res2.path))

    async def test_cancellation_cleans_scratch_and_keeps_source(self):
        src = os.path.join(self.work, "direct_link_3001_cancel.mkv")
        self.assertTrue(_make_video(src, "libx264", "aac"))

        async def _never_finishes(args, dst_tmp, timeout):
            with open(dst_tmp, "wb") as fh:
                fh.write(b"partial")
            await asyncio.sleep(60)
            return False

        with patch.object(direct_conv, "_run_ffmpeg", side_effect=_never_finishes):
            task = asyncio.create_task(direct_conv.convert_direct_video_to_mp4(src, "cancel.mkv"))
            await asyncio.sleep(0.1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertTrue(os.path.exists(src))
        self.assertEqual([f for f in os.listdir(self.work) if f.startswith(".convert_")], [])

    async def test_corrupt_input_falls_back_to_original(self):
        bad = os.path.join(self.work, "direct_link_4001_broken.avi")
        with open(bad, "wb") as fh:
            fh.write(b"not a valid video" * 30)
        res = await direct_conv.convert_direct_video_to_mp4(bad, "broken.avi")
        self.assertFalse(res.converted)
        self.assertEqual(res.path, bad)
        self.assertEqual(res.name, "broken.avi")
        self.assertTrue(os.path.exists(bad))


if __name__ == "__main__":
    unittest.main()
