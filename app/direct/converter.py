"""
direct/converter.py — Direct-specific non-MP4 video → MP4 conversion helpers.

Specific to the Direct download pipeline only (does not alter Torrent or any
other feature). Converts any downloaded Direct video whose extension is not
``.mp4`` into an MP4 container using the fastest, most lightweight method
possible for low-RAM VPS hosts:

1. ``copy`` (pure stream copy — 0% re-encode, 0% compression):
   Used whenever the video codec is MP4-compatible (H.264, HEVC, AV1, MPEG-4,
   MPEG-2, VC-1, VP9) and audio is already MP4-safe (AAC, MP3) or absent.
   Runs at disk I/O speed (~20-45 MB RAM even on multi-GB videos).
2. ``copy-video-aac`` (video stream copy + audio-only AAC):
   Used when the video codec is MP4-compatible but audio is not MP4-safe
   (Opus, Vorbis, AC-3, E-AC-3, DTS, FLAC, PCM, WMA, etc.), or as a fallback
   if pure copy fails. Video is untouched (zero compression); audio encodes
   at 50-200x realtime (~35-65 MB RAM).
3. ``fast-transcode`` (last-resort ultra-fast low-RAM H.264 + AAC):
   Used ONLY when ``DIRECT_REENCODE_FALLBACK`` is enabled and the video codec
   cannot be muxed into MP4 at all (VP8, WMV3/WMV2, FLV1, Theora, RV40,
   H.263, ProRes, etc.) or stream copy fails. Uses ``-preset ultrafast`` +
   ``-tune zerolatency`` + bounded ``-threads`` to minimize RAM and wall time.

Shares the bot-wide ``convert_semaphore()`` from ``app.utils.video_compressor``
so the VPS never exceeds ``CONVERT_CONCURRENCY`` concurrent ffmpeg processes.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import shutil
from typing import Any, Callable, Dict, List, Optional, Tuple

from app.config import (
    CONVERT_TEMP_DIR,
    DIRECT_CONVERT_TIMEOUT,
    DIRECT_REENCODE_FALLBACK,
    DIRECT_REENCODE_THREADS,
    DIRECT_VIDEO_TO_MP4,
)
from app.utils.media import VIDEO_EXTS, ext as _ext
from app.utils.video_compressor import ConvertResult, convert_semaphore

# ---------------------------------------------------------------------------
# Extensions & codec compatibility tables
# ---------------------------------------------------------------------------

# All video extensions recognized by the Direct pipeline.
DIRECT_VIDEO_EXTS = VIDEO_EXTS | {".mpg", ".mpeg", ".mpe", ".mts", ".3g2", ".qt"}

# Video codecs that can be stream-copied directly into an MP4 container with
# zero re-encoding and zero compression.
MP4_REMUX_VIDEO = {"h264", "hevc", "av1", "mpeg4", "mpeg2video", "vc1", "vp9"}

# Audio codecs that can be stream-copied directly into MP4 without transcoding.
MP4_REMUX_AUDIO = {"aac", "mp3"}

# Outcome reason codes (logging / debugging / tests).
R_DISABLED = "disabled"
R_ALREADY_MP4 = "already-mp4"
R_NOT_VIDEO = "not-video"
R_NO_FFMPEG = "no-ffmpeg"
R_PROBE_FAILED = "probe-failed"
R_NO_VIDEO = "no-video"
R_UNSUPPORTED_VIDEO = "unsupported-video"
R_LOW_DISK = "low-disk"
R_FFMPEG_FAILED = "ffmpeg-failed"


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def is_direct_video(file_name: str) -> bool:
    """Return True when *file_name* has a video extension supported by Direct."""
    if not file_name:
        return False
    return _ext(file_name) in DIRECT_VIDEO_EXTS


def needs_mp4_conversion(file_name: str) -> bool:
    """Return True when *file_name* is a non-MP4 Direct video and feature is on."""
    if not DIRECT_VIDEO_TO_MP4 or not file_name:
        return False
    e = _ext(file_name)
    return e in DIRECT_VIDEO_EXTS and e != ".mp4"


def _mp4_name(file_name: str) -> str:
    """Return *file_name* with its extension replaced by ``.mp4``."""
    base, _ = os.path.splitext(file_name)
    return f"{base}.mp4" if base else "video.mp4"


def _safe_size(path: str) -> int:
    """``os.path.getsize`` that returns 0 instead of raising."""
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _safe_threads(cap: int) -> int:
    """Clamp ffmpeg thread count to keep RAM low on small VPS hosts."""
    return max(1, min(max(1, cap), os.cpu_count() or 1))


def _has_disk_space(directory: str, size: int) -> bool:
    """True when *directory* can hold a second copy of *size* bytes."""
    try:
        free = shutil.disk_usage(directory).free
    except OSError:
        return True
    return free >= int(size * 1.05) + 200 * 1024 * 1024


def _log(msg: str) -> None:
    """ASCII-safe print that can never raise (e.g. Windows cp1252 stdout)."""
    try:
        print(msg)
    except Exception:
        pass


async def _notify(status_cb: Optional[Callable[[str], Any]], text: str) -> None:
    """Best-effort status message; never lets a UI failure break conversion."""
    if status_cb is None:
        return
    try:
        await status_cb(text)
    except Exception as e:
        _log(f"[DirectConvert] status_cb failed: {e}")


def _derive_output_path(input_path: str, file_name: str) -> Tuple[str, str, str]:
    """Return ``(out_dir, final_path, display_name)`` without disk collisions.

    Multiple concurrent jobs or multi-link URLs can share the same display
    ``file_name`` (e.g. ``video.mkv``). Deriving ``final_path`` from
    ``input_path``'s unique stem prevents collisions while keeping the clean
    ``.mp4`` display name for Telegram.
    """
    new_name = _mp4_name(file_name)
    out_dir = CONVERT_TEMP_DIR or os.path.dirname(os.path.abspath(input_path))
    if CONVERT_TEMP_DIR:
        final_path = os.path.join(
            out_dir,
            f"direct_link_{random.randint(100000, 999999)}_{new_name}",
        )
    else:
        src_stem = os.path.splitext(os.path.basename(input_path))[0]
        final_path = os.path.join(out_dir, f"{src_stem}.mp4")
        if os.path.abspath(final_path) == os.path.abspath(input_path):
            final_path = os.path.join(out_dir, f"{src_stem}_mp4.mp4")
    return out_dir, final_path, new_name


# ---------------------------------------------------------------------------
# ffprobe / ffmpeg plumbing
# ---------------------------------------------------------------------------

async def _probe_streams(path: str) -> Optional[dict]:
    """Return ffprobe's JSON description of *path*, or None when it fails."""
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe", "-v", "error",
            "-show_entries", "stream=index,codec_type,codec_name:stream_disposition=attached_pic",
            "-show_entries", "format=format_name,duration",
            "-of", "json",
            path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=60)
        if proc.returncode != 0 or not stdout:
            return None
        return json.loads(stdout.decode("utf-8", "replace"))
    except asyncio.CancelledError:
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass
        raise
    except Exception as e:
        _log(f"[DirectConvert] ffprobe failed for {path}: {e}")
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass
        return None


def _decide_plan(
    probe: Optional[dict],
    *,
    allow_reencode: Optional[bool] = None,
) -> Tuple[List[str], Dict[str, Any], str]:
    """Choose the fastest ordered list of ffmpeg modes for *probe*.

    Returns ``(modes, info, reason)`` where ``modes`` is a non-empty list of
    modes to attempt in order (``"copy"``, ``"copy-video-aac"``,
    ``"fast-transcode"``), or ``([], {}, reason_code)`` when conversion must
    be skipped.
    """
    if allow_reencode is None:
        allow_reencode = DIRECT_REENCODE_FALLBACK

    if not probe:
        return [], {}, R_PROBE_FAILED

    streams = probe.get("streams") or []
    all_video = [
        s for s in streams
        if (s.get("codec_type") or "").lower() == "video"
    ]
    if not all_video:
        return [], {}, R_NO_VIDEO

    # Prefer the first real video stream over embedded cover art (attached_pic).
    real_video = [
        s for s in all_video
        if (s.get("disposition") or {}).get("attached_pic", 0) != 1
    ]
    primary_video = real_video[0] if real_video else all_video[0]
    vcodec = (primary_video.get("codec_name") or "").lower()
    raw_idx = primary_video.get("index")
    video_index = int(raw_idx) if isinstance(raw_idx, int) or (isinstance(raw_idx, str) and raw_idx.isdigit()) else 0

    audio_codecs = [
        (s.get("codec_name") or "").lower()
        for s in streams
        if (s.get("codec_type") or "").lower() == "audio"
    ]

    fmt_name = ((probe.get("format") or {}).get("format_name") or "").lower()
    needs_adtstoasc = (
        "mpegts" in fmt_name
        and bool(audio_codecs)
        and all(a == "aac" for a in audio_codecs)
    )

    info: Dict[str, Any] = {
        "video_index": video_index,
        "vcodec": vcodec,
        "needs_adtstoasc": needs_adtstoasc,
    }

    if vcodec in MP4_REMUX_VIDEO:
        if not audio_codecs or all(a in MP4_REMUX_AUDIO for a in audio_codecs):
            modes = ["copy", "copy-video-aac"]
        else:
            modes = ["copy-video-aac"]
        if allow_reencode:
            modes.append("fast-transcode")
        return modes, info, ""

    if allow_reencode:
        return ["fast-transcode"], info, ""

    return [], info, R_UNSUPPORTED_VIDEO


def _build_ffmpeg_args(
    src: str,
    dst: str,
    mode: str,
    *,
    video_index: int = 0,
    vcodec: str = "",
    needs_adtstoasc: bool = False,
) -> List[str]:
    """Build ffmpeg argv for the requested Direct conversion *mode*."""
    args = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-i", src,
        "-map", f"0:{video_index}",
        "-map", "0:a?",
        "-sn", "-dn", "-map_chapters", "-1",
    ]

    if mode == "copy":
        args += ["-c", "copy", "-threads", "1"]
        if vcodec == "hevc":
            args += ["-tag:v", "hvc1"]
        if needs_adtstoasc:
            args += ["-bsf:a", "aac_adtstoasc"]
    elif mode == "copy-video-aac":
        args += [
            "-c:v", "copy",
            "-c:a", "aac", "-b:a", "192k",
            "-threads", str(_safe_threads(2)),
        ]
        if vcodec == "hevc":
            args += ["-tag:v", "hvc1"]
    elif mode == "fast-transcode":
        args += [
            "-c:v", "libx264",
            "-preset", "ultrafast",
            "-tune", "zerolatency",
            "-crf", "23",
            "-pix_fmt", "yuv420p",
            "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2",
            "-threads", str(_safe_threads(DIRECT_REENCODE_THREADS)),
            "-c:a", "aac", "-b:a", "128k",
        ]
    else:
        raise ValueError(f"Unknown conversion mode: {mode}")

    args += [
        "-fflags", "+genpts",
        "-avoid_negative_ts", "make_zero",
        "-max_muxing_queue_size", "1024",
        "-movflags", "+faststart",
        dst,
    ]
    return args


async def _run_ffmpeg(args: List[str], dst_tmp: str, timeout: int) -> bool:
    """Run ffmpeg, returning True only when a usable output file was produced."""
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await asyncio.wait_for(proc.wait(), timeout=max(60, timeout))
        if proc.returncode != 0:
            _log(f"[DirectConvert] ffmpeg exited with code {proc.returncode}")
            return False
        if not os.path.exists(dst_tmp) or os.path.getsize(dst_tmp) < 1024:
            _log("[DirectConvert] ffmpeg produced no usable output")
            return False
        return True
    except asyncio.TimeoutError:
        _log(f"[DirectConvert] ffmpeg timed out after {timeout}s - killing process")
        return False
    except asyncio.CancelledError:
        raise
    except Exception as e:
        _log(f"[DirectConvert] ffmpeg error: {e}")
        return False
    finally:
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=10)
            except BaseException:
                pass


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

async def _convert_locked(
    input_path: str,
    file_name: str,
    original: ConvertResult,
    final_path: str,
    out_dir: str,
    new_name: str,
    status_cb: Optional[Callable[[str], Any]],
) -> ConvertResult:
    """Conversion work performed while holding the shared conversion semaphore."""
    probe = await _probe_streams(input_path)
    modes, info, reason = _decide_plan(probe, allow_reencode=DIRECT_REENCODE_FALLBACK)
    if not modes:
        _log(f"[DirectConvert] Skipping {file_name}: {reason}")
        original.reason = reason
        return original

    try:
        os.makedirs(out_dir, exist_ok=True)
    except OSError as e:
        _log(f"[DirectConvert] Cannot create output dir {out_dir}: {e}")
        original.reason = R_FFMPEG_FAILED
        return original

    if not _has_disk_space(out_dir, original.size):
        _log(f"[DirectConvert] Not enough free disk for {file_name} - skipping")
        original.reason = R_LOW_DISK
        await _notify(
            status_cb,
            "⚠️ Ruang cakera tidak cukup untuk tukar ke MP4 — fail asal dimuat naik.",
        )
        return original

    dst_tmp = os.path.join(
        out_dir, f".convert_{random.randint(10 ** 9, 10 ** 10)}.mp4"
    )
    src_ext_upper = _ext(file_name).lstrip(".").upper() or "VIDEO"
    ok = False
    used_mode = modes[0]
    try:
        await _notify(status_cb, f"🔄 Menukar {src_ext_upper} → MP4: `{file_name}`…")

        for idx_mode, mode in enumerate(modes):
            if idx_mode > 0 and os.path.exists(dst_tmp):
                try:
                    os.remove(dst_tmp)
                except OSError:
                    pass
                _log(f"[DirectConvert] Retrying {file_name} with mode={mode}")

            used_mode = mode
            args = _build_ffmpeg_args(
                input_path,
                dst_tmp,
                mode,
                video_index=info["video_index"],
                vcodec=info["vcodec"],
                needs_adtstoasc=info["needs_adtstoasc"],
            )
            ok = await _run_ffmpeg(args, dst_tmp, DIRECT_CONVERT_TIMEOUT)
            if ok:
                break

        if not ok:
            original.reason = R_FFMPEG_FAILED
            return original

        os.replace(dst_tmp, final_path)
        ok = True
        new_size = _safe_size(final_path)
        try:
            if os.path.abspath(input_path) != os.path.abspath(final_path):
                os.remove(input_path)
        except OSError as e:
            _log(f"[DirectConvert] Could not remove source {input_path}: {e}")

        _log(
            f"[DirectConvert] OK {file_name} -> {new_name} ({used_mode}), "
            f"{original.size} -> {new_size} bytes"
        )
        return ConvertResult(
            path=final_path,
            name=new_name,
            size=new_size,
            converted=True,
        )
    finally:
        if not ok and os.path.exists(dst_tmp):
            try:
                os.remove(dst_tmp)
            except OSError:
                pass


def _recover_result(
    final_path: str, new_name: str, original: ConvertResult
) -> ConvertResult:
    """Recover published MP4 if an unexpected error occurred after source removal."""
    if not os.path.exists(original.path):
        if os.path.exists(final_path) and _safe_size(final_path) > 0:
            _log(f"[DirectConvert] Recovered published output after error: {final_path}")
            original.path = final_path
            original.name = new_name
            original.size = _safe_size(final_path)
            original.converted = True
            original.reason = ""
            return original

    original.converted = False
    original.reason = R_FFMPEG_FAILED
    return original


async def convert_direct_video_to_mp4(
    input_path: str,
    file_name: str,
    *,
    status_cb: Optional[Callable[[str], Any]] = None,
) -> ConvertResult:
    """Convert a non-MP4 Direct video to MP4; returns original on skip/failure."""
    original = ConvertResult(
        path=input_path,
        name=file_name,
        size=_safe_size(input_path),
        converted=False,
    )

    if not DIRECT_VIDEO_TO_MP4:
        original.reason = R_DISABLED
        return original

    e = _ext(file_name)
    if e == ".mp4":
        original.reason = R_ALREADY_MP4
        return original
    if e not in DIRECT_VIDEO_EXTS:
        original.reason = R_NOT_VIDEO
        return original

    if shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None:
        _log("[DirectConvert] ffmpeg/ffprobe not installed - skipping conversion")
        original.reason = R_NO_FFMPEG
        return original

    if not os.path.exists(input_path):
        _log(f"[DirectConvert] Source missing: {input_path}")
        original.reason = R_PROBE_FAILED
        return original

    out_dir, final_path, new_name = _derive_output_path(input_path, file_name)

    async with convert_semaphore():
        try:
            return await _convert_locked(
                input_path, file_name, original, final_path, out_dir, new_name, status_cb
            )
        except asyncio.CancelledError:
            _log(f"[DirectConvert] Cancelled while converting {file_name}")
            raise
        except Exception as e:
            _log(f"[DirectConvert] Unexpected error for {file_name}: {e}")
            return _recover_result(final_path, new_name, original)
