"""
System resource monitoring (Disk & RAM) and leftover temp/media scanner/cleaner.

Zero external dependencies: relies solely on the Python standard library
(``shutil.disk_usage``, Linux ``/proc/meminfo`` + ``/proc/self/status``,
Windows ``ctypes`` ``GlobalMemoryStatusEx`` / ``GetProcessMemoryInfo``), with
an optional ``psutil`` fallback on other platforms.
"""
from __future__ import annotations

import ctypes
import fnmatch
import os
import shutil
import stat
import tempfile
import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from app import config as app_config

PROJECT_ROOT = os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
)

CATEGORY_LABELS: Dict[str, str] = {
    "direct": "Direct",
    "hls": "HLS",
    "torrent": "Torrent",
    "mediafire": "MediaFire",
    "telegram": "Telegram",
    "convert": "Convert",
    "downloads": "Downloads",
}

# Patterns scanned inside the system temp directory (tempfile.gettempdir())
_TEMP_DIR_PATTERNS: Tuple[Tuple[str, str], ...] = (
    ("direct_archive_*", "direct"),
    ("direct_split_*", "direct"),
    ("hls_*", "hls"),
    ("torrent_*", "torrent"),
    ("mf_archive_*", "mediafire"),
    ("tg_archive_*", "telegram"),
    ("thumb_*", "telegram"),
    ("convert_selftest_*", "convert"),
)

_TEMP_FILE_PATTERNS: Tuple[Tuple[str, str], ...] = (
    ("direct_link_*", "direct"),
    (".hls_*.mp4", "hls"),
    ("hls_ytc_*.txt", "hls"),
    ("hls_ytdl_*.txt", "hls"),
    ("tg_media_*", "telegram"),
    (".convert_*.mp4", "convert"),
    (".convert_*.tmp", "convert"),
)

_HLS_DIR_PATTERNS: Tuple[Tuple[str, str], ...] = (("hls_*", "hls"),)
_HLS_FILE_PATTERNS: Tuple[Tuple[str, str], ...] = ((".hls_*.mp4", "hls"),)

_CONVERT_FILE_PATTERNS: Tuple[Tuple[str, str], ...] = (
    (".convert_*.mp4", "convert"),
    (".convert_*.tmp", "convert"),
    ("direct_link_*", "convert"),
)


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------

@dataclass
class DiskUsage:
    path: str
    total_bytes: int
    used_bytes: int
    free_bytes: int
    percent: float


@dataclass
class RamUsage:
    total_bytes: int
    used_bytes: int
    available_bytes: int
    percent: float
    swap_total_bytes: int = 0
    swap_used_bytes: int = 0
    process_rss_bytes: Optional[int] = None


@dataclass
class TempMediaItem:
    path: str
    name: str
    category: str
    is_dir: bool
    size_bytes: int
    file_count: int
    latest_mtime: float
    in_use: bool = False


@dataclass
class TempScanResult:
    items: List[TempMediaItem] = field(default_factory=list)
    protected_items: List[TempMediaItem] = field(default_factory=list)
    scanned_roots: List[str] = field(default_factory=list)
    active_jobs: int = 0

    @property
    def has_leftovers(self) -> bool:
        return bool(self.items)

    @property
    def total_items(self) -> int:
        return len(self.items)

    @property
    def total_files(self) -> int:
        return sum(i.file_count for i in self.items)

    @property
    def total_bytes(self) -> int:
        return sum(i.size_bytes for i in self.items)

    @property
    def protected_bytes(self) -> int:
        return sum(i.size_bytes for i in self.protected_items)

    def by_category(self) -> Dict[str, Tuple[int, int]]:
        summary: Dict[str, Tuple[int, int]] = {}
        for item in self.items:
            count, total = summary.get(item.category, (0, 0))
            summary[item.category] = (count + 1, total + item.size_bytes)
        return summary


@dataclass
class CleanupResult:
    removed_items: int
    removed_files: int
    freed_bytes: int
    skipped_in_use: int
    skipped_in_use_bytes: int
    failed_items: List[Tuple[str, str]]
    active_jobs: int
    disk_before: Optional[DiskUsage]
    disk_after: Optional[DiskUsage]
    categories_cleaned: Dict[str, Tuple[int, int]] = field(default_factory=dict)


@dataclass
class SystemStatusSnapshot:
    disk: Optional[DiskUsage]
    temp_disk: Optional[DiskUsage]
    ram: Optional[RamUsage]
    scan: TempScanResult
    active_jobs: int


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------

def format_bytes(num_bytes: int) -> str:
    """Format a byte count as a human-readable string (B, KB, MB, GB, TB)."""
    try:
        value = float(num_bytes)
    except (TypeError, ValueError):
        return "0 B"
    if value <= 0:
        return "0 B"
    units = ("B", "KB", "MB", "GB", "TB", "PB")
    idx = 0
    while value >= 1024.0 and idx < len(units) - 1:
        value /= 1024.0
        idx += 1
    if idx == 0:
        return f"{int(value)} B"
    return f"{value:.2f} {units[idx]}"


def render_progress_bar(percent: float, width: int = 10) -> str:
    """Render a compact Unicode progress bar clamped to 0..100."""
    width = max(1, int(width))
    clamped = max(0.0, min(100.0, float(percent)))
    filled = int(round((clamped / 100.0) * width))
    filled = max(0, min(width, filled))
    return ("█" * filled) + ("░" * (width - filled))


# ---------------------------------------------------------------------------
# Disk & RAM metrics (stdlib, cross-platform)
# ---------------------------------------------------------------------------

def _existing_ancestor(path: str) -> str:
    cur = os.path.abspath(path)
    while cur and not os.path.exists(cur):
        parent = os.path.dirname(cur)
        if parent == cur:
            break
        cur = parent
    return cur


def get_disk_usage(path: Optional[str] = None) -> Optional[DiskUsage]:
    """Return disk usage for *path* (defaults to ``PROJECT_ROOT``)."""
    target = _existing_ancestor(path or PROJECT_ROOT)
    try:
        usage = shutil.disk_usage(target)
    except OSError:
        return None
    total = int(usage.total)
    used = int(usage.used)
    free = int(usage.free)
    percent = (used / total * 100.0) if total > 0 else 0.0
    return DiskUsage(
        path=target,
        total_bytes=total,
        used_bytes=used,
        free_bytes=free,
        percent=percent,
    )


def _same_filesystem(path_a: str, path_b: str) -> bool:
    """Return True when *path_a* and *path_b* reside on the same mount/drive."""
    a = _existing_ancestor(path_a)
    b = _existing_ancestor(path_b)
    if os.name == "nt":
        drive_a = os.path.splitdrive(a)[0].upper()
        drive_b = os.path.splitdrive(b)[0].upper()
        return bool(drive_a) and drive_a == drive_b
    try:
        return os.stat(a).st_dev == os.stat(b).st_dev
    except OSError:
        return False


def parse_linux_meminfo(content: str) -> Optional[RamUsage]:
    """Parse ``/proc/meminfo`` text into a :class:`RamUsage` instance."""
    if not content:
        return None
    values_kb: Dict[str, int] = {}
    for line in content.splitlines():
        if ":" not in line:
            continue
        key, rest = line.split(":", 1)
        parts = rest.strip().split()
        if not parts:
            continue
        try:
            values_kb[key.strip()] = int(parts[0])
        except ValueError:
            continue

    mem_total_kb = values_kb.get("MemTotal")
    if not mem_total_kb or mem_total_kb <= 0:
        return None

    if "MemAvailable" in values_kb:
        mem_avail_kb = max(0, values_kb["MemAvailable"])
    else:
        mem_avail_kb = max(
            0,
            values_kb.get("MemFree", 0)
            + values_kb.get("Buffers", 0)
            + values_kb.get("Cached", 0),
        )

    total_bytes = mem_total_kb * 1024
    available_bytes = min(total_bytes, mem_avail_kb * 1024)
    used_bytes = max(0, total_bytes - available_bytes)
    percent = (used_bytes / total_bytes * 100.0) if total_bytes > 0 else 0.0

    swap_total_kb = max(0, values_kb.get("SwapTotal", 0))
    swap_free_kb = max(0, values_kb.get("SwapFree", 0))
    swap_total_bytes = swap_total_kb * 1024
    swap_used_bytes = max(0, (swap_total_kb - min(swap_total_kb, swap_free_kb)) * 1024)

    return RamUsage(
        total_bytes=total_bytes,
        used_bytes=used_bytes,
        available_bytes=available_bytes,
        percent=percent,
        swap_total_bytes=swap_total_bytes,
        swap_used_bytes=swap_used_bytes,
    )


def _read_process_rss_bytes() -> Optional[int]:
    """Return the current Python process resident memory (RSS) in bytes."""
    # Linux /proc/self/status
    if os.path.isfile("/proc/self/status"):
        try:
            with open("/proc/self/status", "r", encoding="utf-8", errors="ignore") as fh:
                for line in fh:
                    if line.startswith("VmRSS:"):
                        parts = line.split()
                        if len(parts) >= 2:
                            return int(parts[1]) * 1024
        except (OSError, ValueError):
            pass

    # Windows GetProcessMemoryInfo
    if os.name == "nt":
        try:
            class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
                _fields_ = [
                    ("cb", ctypes.c_ulong),
                    ("PageFaultCount", ctypes.c_ulong),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            counters = _PROCESS_MEMORY_COUNTERS()
            counters.cb = ctypes.sizeof(counters)
            handle = ctypes.windll.kernel32.GetCurrentProcess()
            if ctypes.windll.psapi.GetProcessMemoryInfo(
                handle, ctypes.byref(counters), counters.cb
            ):
                return int(counters.WorkingSetSize)
        except Exception:
            pass

    return None


def _read_windows_ram_usage() -> Optional[RamUsage]:
    """Read physical & pagefile memory on Windows using ``GlobalMemoryStatusEx``."""
    try:
        class _MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = [
                ("dwLength", ctypes.c_ulong),
                ("dwMemoryLoad", ctypes.c_ulong),
                ("ullTotalPhys", ctypes.c_ulonglong),
                ("ullAvailPhys", ctypes.c_ulonglong),
                ("ullTotalPageFile", ctypes.c_ulonglong),
                ("ullAvailPageFile", ctypes.c_ulonglong),
                ("ullTotalVirtual", ctypes.c_ulonglong),
                ("ullAvailVirtual", ctypes.c_ulonglong),
                ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
            ]

        stat_ex = _MEMORYSTATUSEX()
        stat_ex.dwLength = ctypes.sizeof(stat_ex)
        if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat_ex)):
            return None

        total_bytes = int(stat_ex.ullTotalPhys)
        if total_bytes <= 0:
            return None
        available_bytes = min(total_bytes, int(stat_ex.ullAvailPhys))
        used_bytes = max(0, total_bytes - available_bytes)
        percent = used_bytes / total_bytes * 100.0
        return RamUsage(
            total_bytes=total_bytes,
            used_bytes=used_bytes,
            available_bytes=available_bytes,
            percent=percent,
        )
    except Exception:
        return None


def get_ram_usage() -> Optional[RamUsage]:
    """Return system RAM usage (and current process RSS when readable)."""
    ram: Optional[RamUsage] = None

    if os.path.isfile("/proc/meminfo"):
        try:
            with open("/proc/meminfo", "r", encoding="utf-8", errors="ignore") as fh:
                ram = parse_linux_meminfo(fh.read())
        except OSError:
            ram = None
    elif os.name == "nt":
        ram = _read_windows_ram_usage()

    if ram is None:
        try:
            import psutil  # type: ignore

            vm = psutil.virtual_memory()
            swap = psutil.swap_memory()
            ram = RamUsage(
                total_bytes=int(vm.total),
                used_bytes=int(vm.used),
                available_bytes=int(vm.available),
                percent=float(vm.percent),
                swap_total_bytes=int(swap.total),
                swap_used_bytes=int(swap.used),
            )
        except Exception:
            return None

    ram.process_rss_bytes = _read_process_rss_bytes()
    return ram


# ---------------------------------------------------------------------------
# Active-job inspection
# ---------------------------------------------------------------------------

def get_active_job_info() -> Tuple[int, Optional[float]]:
    """Return ``(active_job_count, earliest_created_at)`` from process_registry."""
    try:
        from app.bot.process_registry import active_jobs_summary

        return active_jobs_summary()
    except Exception:
        return 0, None


# ---------------------------------------------------------------------------
# Leftover temp/media scanner & cleaner
# ---------------------------------------------------------------------------

def _measure_entry(path: str) -> Optional[Tuple[int, int, float, bool]]:
    """Measure ``(size_bytes, file_count, latest_mtime, is_dir)`` without following symlinks."""
    try:
        st = os.lstat(path)
    except OSError:
        return None

    mode = st.st_mode
    if stat.S_ISLNK(mode):
        return None

    if stat.S_ISREG(mode):
        return int(st.st_size), 1, float(st.st_mtime), False

    if not stat.S_ISDIR(mode):
        return None

    total_size = 0
    file_count = 0
    latest_mtime = float(st.st_mtime)
    stack = [path]

    while stack:
        cur_dir = stack.pop()
        try:
            with os.scandir(cur_dir) as it:
                for entry in it:
                    try:
                        if entry.is_symlink():
                            continue
                        est = entry.stat(follow_symlinks=False)
                        if est.st_mtime > latest_mtime:
                            latest_mtime = float(est.st_mtime)
                        if stat.S_ISDIR(est.st_mode):
                            stack.append(entry.path)
                        elif stat.S_ISREG(est.st_mode):
                            total_size += int(est.st_size)
                            file_count += 1
                    except OSError:
                        continue
        except OSError:
            continue

    return total_size, file_count, latest_mtime, True


def _match_category(
    name: str,
    is_dir: bool,
    dir_patterns: Sequence[Tuple[str, str]],
    file_patterns: Sequence[Tuple[str, str]],
) -> Optional[str]:
    patterns = dir_patterns if is_dir else file_patterns
    for pattern, category in patterns:
        if fnmatch.fnmatch(name, pattern):
            return category
    return None


def _norm_key(path: str) -> str:
    return os.path.normcase(os.path.realpath(path))


def _resolve_downloads_dirs(
    project_root: str,
    downloads_dirs: Optional[Iterable[str]],
) -> List[str]:
    if downloads_dirs is not None:
        return [os.path.abspath(p) for p in downloads_dirs if p]
    candidates = [os.path.join(project_root, "downloads"), os.path.abspath("downloads")]
    unique: List[str] = []
    seen = set()
    for p in candidates:
        key = _norm_key(p)
        if key not in seen:
            seen.add(key)
            unique.append(p)
    return unique


def scan_leftover_temp_media(
    active_jobs: Optional[int] = None,
    active_since: Optional[float] = None,
    *,
    temp_dir: Optional[str] = None,
    project_root: Optional[str] = None,
    torrent_dir: Optional[str] = None,
    hls_dir: Optional[str] = None,
    convert_dir: Optional[str] = None,
    downloads_dirs: Optional[Iterable[str]] = None,
    now: Optional[float] = None,
) -> TempScanResult:
    """Scan all bot temp/media locations and classify leftover vs in-use items."""
    if active_jobs is None:
        active_jobs, active_since = get_active_job_info()
    active_jobs = max(0, int(active_jobs))

    eff_now = time.time() if now is None else float(now)
    eff_root = os.path.abspath(project_root or PROJECT_ROOT)
    eff_temp_dir = os.path.abspath(temp_dir or tempfile.gettempdir())
    eff_torrent_dir = (
        os.path.abspath(torrent_dir)
        if torrent_dir is not None
        else (os.path.abspath(app_config.TORRENT_DOWNLOAD_DIR) if app_config.TORRENT_DOWNLOAD_DIR else "")
    )
    eff_hls_dir = (
        os.path.abspath(hls_dir)
        if hls_dir is not None
        else (os.path.abspath(app_config.HLS_TEMP_DIR) if app_config.HLS_TEMP_DIR else "")
    )
    eff_convert_dir = (
        os.path.abspath(convert_dir)
        if convert_dir is not None
        else (os.path.abspath(app_config.CONVERT_TEMP_DIR) if app_config.CONVERT_TEMP_DIR else "")
    )
    eff_downloads_dirs = _resolve_downloads_dirs(eff_root, downloads_dirs)

    protection_cutoff: Optional[float] = None
    if active_jobs > 0:
        if active_since is not None:
            protection_cutoff = min(float(active_since) - 60.0, eff_now - 300.0)
        else:
            protection_cutoff = eff_now - 300.0

    scanned_roots: List[str] = []
    seen_roots = set()
    seen_items = set()
    items: List[TempMediaItem] = []
    protected_items: List[TempMediaItem] = []

    def _record_root(root_path: str) -> None:
        key = _norm_key(root_path)
        if key not in seen_roots:
            seen_roots.add(key)
            scanned_roots.append(root_path)

    def _consider_path(path: str, name: str, category: str) -> None:
        key = _norm_key(path)
        if key in seen_items:
            return
        measured = _measure_entry(path)
        if measured is None:
            return
        seen_items.add(key)
        size_bytes, file_count, latest_mtime, is_dir = measured
        in_use = (
            protection_cutoff is not None and latest_mtime >= protection_cutoff
        )
        item = TempMediaItem(
            path=path,
            name=name,
            category=category,
            is_dir=is_dir,
            size_bytes=size_bytes,
            file_count=file_count,
            latest_mtime=latest_mtime,
            in_use=in_use,
        )
        if in_use:
            protected_items.append(item)
        else:
            items.append(item)

    def _scan_patterned_dir(
        directory: str,
        dir_patterns: Sequence[Tuple[str, str]],
        file_patterns: Sequence[Tuple[str, str]],
    ) -> None:
        if not directory or not os.path.isdir(directory):
            return
        _record_root(directory)
        try:
            with os.scandir(directory) as it:
                for entry in it:
                    try:
                        if entry.is_symlink():
                            continue
                        is_dir = entry.is_dir(follow_symlinks=False)
                        is_file = not is_dir and entry.is_file(follow_symlinks=False)
                        if not is_dir and not is_file:
                            continue
                    except OSError:
                        continue
                    category = _match_category(
                        entry.name, is_dir, dir_patterns, file_patterns
                    )
                    if category is not None:
                        _consider_path(entry.path, entry.name, category)
        except OSError:
            pass

    def _scan_owned_dir_children(directory: str, category: str) -> None:
        if not directory or not os.path.isdir(directory):
            return
        _record_root(directory)
        try:
            with os.scandir(directory) as it:
                for entry in it:
                    try:
                        if entry.is_symlink():
                            continue
                    except OSError:
                        continue
                    _consider_path(entry.path, entry.name, category)
        except OSError:
            pass

    # 1. System temp dir (pattern-restricted)
    _scan_patterned_dir(eff_temp_dir, _TEMP_DIR_PATTERNS, _TEMP_FILE_PATTERNS)

    # 2. Optional configured HLS & Convert temp dirs (pattern-restricted)
    if eff_hls_dir:
        _scan_patterned_dir(eff_hls_dir, _HLS_DIR_PATTERNS, _HLS_FILE_PATTERNS)
    if eff_convert_dir:
        _scan_patterned_dir(eff_convert_dir, (), _CONVERT_FILE_PATTERNS)

    # 3. Bot-owned scratch roots (only children, never the root directory itself)
    if eff_torrent_dir:
        _scan_owned_dir_children(eff_torrent_dir, "torrent")
    for dl_dir in eff_downloads_dirs:
        _scan_owned_dir_children(dl_dir, "downloads")

    items.sort(key=lambda i: (-i.size_bytes, i.name))
    protected_items.sort(key=lambda i: (-i.size_bytes, i.name))

    return TempScanResult(
        items=items,
        protected_items=protected_items,
        scanned_roots=scanned_roots,
        active_jobs=active_jobs,
    )


def clean_leftover_temp_media(
    *,
    force: bool = False,
    active_jobs: Optional[int] = None,
    active_since: Optional[float] = None,
    temp_dir: Optional[str] = None,
    project_root: Optional[str] = None,
    torrent_dir: Optional[str] = None,
    hls_dir: Optional[str] = None,
    convert_dir: Optional[str] = None,
    downloads_dirs: Optional[Iterable[str]] = None,
    now: Optional[float] = None,
) -> CleanupResult:
    """Remove leftover bot temp/media files and return a detailed summary."""
    eff_root = os.path.abspath(project_root or PROJECT_ROOT)
    disk_before = get_disk_usage(eff_root)

    scan = scan_leftover_temp_media(
        active_jobs=active_jobs,
        active_since=active_since,
        temp_dir=temp_dir,
        project_root=eff_root,
        torrent_dir=torrent_dir,
        hls_dir=hls_dir,
        convert_dir=convert_dir,
        downloads_dirs=downloads_dirs,
        now=now,
    )

    targets = list(scan.items)
    if force:
        targets.extend(scan.protected_items)
        skipped_in_use = 0
        skipped_in_use_bytes = 0
    else:
        skipped_in_use = len(scan.protected_items)
        skipped_in_use_bytes = scan.protected_bytes

    removed_items = 0
    removed_files = 0
    freed_bytes = 0
    failed_items: List[Tuple[str, str]] = []
    categories_cleaned: Dict[str, Tuple[int, int]] = {}

    for item in targets:
        try:
            # Final symlink guard before deletion
            if os.path.islink(item.path):
                continue
            if item.is_dir:
                shutil.rmtree(item.path)
            else:
                os.remove(item.path)
            removed_items += 1
            removed_files += item.file_count
            freed_bytes += item.size_bytes
            cnt, sz = categories_cleaned.get(item.category, (0, 0))
            categories_cleaned[item.category] = (cnt + 1, sz + item.size_bytes)
        except FileNotFoundError:
            # Already removed by a finishing job
            continue
        except OSError as exc:
            failed_items.append((item.name, str(exc) or type(exc).__name__))

    disk_after = get_disk_usage(eff_root)

    return CleanupResult(
        removed_items=removed_items,
        removed_files=removed_files,
        freed_bytes=freed_bytes,
        skipped_in_use=skipped_in_use,
        skipped_in_use_bytes=skipped_in_use_bytes,
        failed_items=failed_items,
        active_jobs=scan.active_jobs,
        disk_before=disk_before,
        disk_after=disk_after,
        categories_cleaned=categories_cleaned,
    )


def collect_system_status(
    *,
    active_jobs: Optional[int] = None,
    active_since: Optional[float] = None,
    temp_dir: Optional[str] = None,
    project_root: Optional[str] = None,
    torrent_dir: Optional[str] = None,
    hls_dir: Optional[str] = None,
    convert_dir: Optional[str] = None,
    downloads_dirs: Optional[Iterable[str]] = None,
    now: Optional[float] = None,
) -> SystemStatusSnapshot:
    """Collect a full snapshot of disk usage, RAM usage, and leftover temp/media."""
    eff_root = os.path.abspath(project_root or PROJECT_ROOT)
    eff_temp_dir = os.path.abspath(temp_dir or tempfile.gettempdir())

    disk = get_disk_usage(eff_root)
    temp_disk: Optional[DiskUsage] = None
    if not _same_filesystem(eff_root, eff_temp_dir):
        temp_disk = get_disk_usage(eff_temp_dir)

    ram = get_ram_usage()
    scan = scan_leftover_temp_media(
        active_jobs=active_jobs,
        active_since=active_since,
        temp_dir=eff_temp_dir,
        project_root=eff_root,
        torrent_dir=torrent_dir,
        hls_dir=hls_dir,
        convert_dir=convert_dir,
        downloads_dirs=downloads_dirs,
        now=now,
    )

    return SystemStatusSnapshot(
        disk=disk,
        temp_disk=temp_disk,
        ram=ram,
        scan=scan,
        active_jobs=scan.active_jobs,
    )
