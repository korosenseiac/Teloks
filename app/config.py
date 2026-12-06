import os
from dotenv import load_dotenv

load_dotenv()

# Admin/Bot Credentials
API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")

# Configuration
OWNER_ID = int(os.getenv("OWNER_ID", "0"))
USER_SESSIONS_FILE = os.getenv(
    "USER_SESSIONS_FILE",
    os.path.join(os.path.dirname(os.path.dirname(__file__)), "sessions", "user_sessions.json"),
)

# TeraBox
TERABOX_NDUS = os.getenv("TERABOX_NDUS", "")

# Torrent (aria2c)
ARIA2_RPC_PORT = int(os.getenv("ARIA2_RPC_PORT", "6800"))
ARIA2_RPC_SECRET = os.getenv("ARIA2_RPC_SECRET", "")
# Hard ceiling for the TOTAL torrent size. Oversized videos are split into
# parts automatically (2 GB regular / 4 GB premium per-file limit), so this
# only guards against absurdly large multi-hundred-GB torrents.
TORRENT_MAX_SIZE = int(os.getenv("TORRENT_MAX_SIZE", str(50 * 1024 * 1024 * 1024)))  # 50 GB default
TORRENT_DOWNLOAD_DIR = os.getenv("TORRENT_DOWNLOAD_DIR", os.path.join(os.path.dirname(os.path.dirname(__file__)), "tmp", "torrent_downloads"))

# Torrent timeouts (seconds)
TORRENT_STALL_TIMEOUT = int(os.getenv("TORRENT_STALL_TIMEOUT", "600"))   # abort after Ns with no progress
TORRENT_TOTAL_TIMEOUT = int(os.getenv("TORRENT_TOTAL_TIMEOUT", "7200"))  # abort after Ns overall wait

# Peer discovery (aria2c)
# aria2 binds ONE fixed port for both incoming peer connections (TCP) and DHT
# (UDP). A fixed, non-default port avoids the ISP-throttled 6881-6999 range
# and lets the VPS firewall be opened reliably (see deploy/install.sh).
TORRENT_LISTEN_PORT = int(os.getenv("TORRENT_LISTEN_PORT", "51413"))
# aria2 retries IPv6 (AAAA) lookups / connections before falling back to IPv4.
# On servers without working IPv6 this shows up as "many seeders but no peers".
# Set to false if your host has working IPv6 and the swarm is IPv6-friendly.
TORRENT_DISABLE_IPV6 = os.getenv("TORRENT_DISABLE_IPV6", "true").lower() in ("1", "true", "yes", "on")
# Optional comma-separated override for the public fallback tracker list.
TORRENT_TRACKERS = os.getenv("TORRENT_TRACKERS", "")

# ---------------------------------------------------------------------------
# MKV → MP4 remux (stream copy — no re-encode, no quality loss)
# ---------------------------------------------------------------------------
# Enabled by default. Conversion is strictly best-effort: any failure (no
# ffmpeg, unsupported codec, low disk, timeout, cancellation) falls back to
# uploading the original MKV, so this can never break an existing flow.
MKV_TO_MP4 = os.getenv("MKV_TO_MP4", "true").lower() in ("1", "true", "yes", "on")

# Extensions that get remuxed. MP4 (H.264 + AAC) is what Telegram streams.
CONVERT_EXTENSIONS = {".mkv"}

# Hard timeout (seconds) for a single ffmpeg remux before it is killed.
CONVERT_TIMEOUT = int(os.getenv("CONVERT_TIMEOUT", "1800"))

# How many conversions may run at once. 1 keeps the bot comfortably inside the
# service's MemoryMax cgroup limit and avoids disk I/O thrash on a small VPS.
CONVERT_CONCURRENCY = int(os.getenv("CONVERT_CONCURRENCY", "1"))

# Where converted MP4s are written. Empty = next to the source file (default),
# which keeps every converted file inside the pipeline's own temp directory so
# the existing cleanup sweeps remove it automatically. Only point this at a
# central directory if you rely on cleanup_orphaned_convert_dirs() too.
CONVERT_TEMP_DIR = os.getenv("CONVERT_TEMP_DIR", "")

# ---------------------------------------------------------------------------
# Direct feature: non-MP4 video → MP4 (fastest stream-copy first, low-RAM VPS)
# ---------------------------------------------------------------------------
# Specific to the Direct link pipeline only (does not affect Torrent or other
# handlers). Any downloaded Direct video whose extension is not .mp4 is
# remuxed into MP4 using stream copy (zero video re-encoding / compression)
# whenever the video codec is MP4-compatible, falling back to an ultra-fast,
# thread-capped low-RAM transcode only for exotic codecs (VP8/WMV/FLV1/etc.).
DIRECT_VIDEO_TO_MP4 = os.getenv("DIRECT_VIDEO_TO_MP4", "true").lower() in ("1", "true", "yes", "on")
DIRECT_CONVERT_TIMEOUT = int(os.getenv("DIRECT_CONVERT_TIMEOUT", str(CONVERT_TIMEOUT)))
DIRECT_REENCODE_FALLBACK = os.getenv("DIRECT_REENCODE_FALLBACK", "true").lower() in ("1", "true", "yes", "on")
DIRECT_REENCODE_THREADS = int(os.getenv("DIRECT_REENCODE_THREADS", "2"))

# ---------------------------------------------------------------------------
# HLS / m3u8 → MP4 (download + stream-copy remux)
# ---------------------------------------------------------------------------
# Enabled by default. The stream is downloaded (parallel, SOCKS5-proxy aware)
# and remuxed into MP4 with the SAME method as MKV → MP4 above: ffmpeg stream
# copy, no re-encode, no quality loss. Every failure path falls back to the
# next engine, and a complete failure reports an error instead of uploading a
# broken file.
HLS_ENABLED = os.getenv("HLS_ENABLED", "true").lower() in ("1", "true", "yes", "on")

# Which download engine to use:
#   auto     — proxy-aware Python segment downloader first, ffmpeg as fallback
#              (recommended: the segment downloader is parallel AND routes
#               through the same proxy.txt SOCKS5 tunnel as every other
#               download in this bot, which ffmpeg cannot use)
#   segments — Python segment downloader only
#   ffmpeg   — let ffmpeg fetch the playlist itself (single process, sequential,
#              no SOCKS5 support)
HLS_ENGINE = os.getenv("HLS_ENGINE", "auto").strip().lower()

# Highest variant to keep from a master playlist (0 = best available).
# e.g. 720 downloads the best variant up to 720p, which keeps MP4s small.
HLS_MAX_HEIGHT = int(os.getenv("HLS_MAX_HEIGHT", "0"))

# Cap the recording length in seconds. Live streams (no #EXT-X-ENDLIST) never
# end on their own, and a very long VOD would fill the disk before uploading;
# 0 disables the cap (live streams then record until the user taps 🚫 Batal).
HLS_MAX_DURATION = int(os.getenv("HLS_MAX_DURATION", "0"))

# Parallel segment downloads and per-segment retries.
HLS_SEGMENT_WORKERS = int(os.getenv("HLS_SEGMENT_WORKERS", "16"))
HLS_SEGMENT_RETRIES = int(os.getenv("HLS_SEGMENT_RETRIES", "5"))

# Network timeouts (seconds) for HLS playlists, connection setup, and segments.
HLS_CONNECT_TIMEOUT = int(os.getenv("HLS_CONNECT_TIMEOUT", "15"))
HLS_SEGMENT_TIMEOUT = int(os.getenv("HLS_SEGMENT_TIMEOUT", "120"))

# Hard timeout (seconds) for one ffmpeg download/remux before it is killed.
HLS_TIMEOUT = int(os.getenv("HLS_TIMEOUT", "1800"))

# Last-resort full re-encode when the stream cannot be stream-copied at all
# (rare: exotic codecs). Costs CPU time — off by default.
HLS_REENCODE_FALLBACK = os.getenv("HLS_REENCODE_FALLBACK", "false").lower() in ("1", "true", "yes", "on")

# Where the finished MP4 is written. Empty = the system temp dir (the job's own
# temp directory owns the cleanup, plus cleanup_orphaned_hls_dirs() at startup).
HLS_TEMP_DIR = os.getenv("HLS_TEMP_DIR", "")

# Ignore proxy.txt for HLS downloads and connect directly instead. Useful when
# the configured SOCKS5 proxy is blocked by (or cannot reach) the HLS CDN.
HLS_DISABLE_PROXY = os.getenv("HLS_DISABLE_PROXY", "false").lower() in ("1", "true", "yes", "on")

# When proxy.txt is unreachable or fails proxy connect/handshake, retry directly
# so a dead/blocked proxy does not stall or break HLS downloads.
HLS_PROXY_FALLBACK_DIRECT = os.getenv("HLS_PROXY_FALLBACK_DIRECT", "true").lower() in ("1", "true", "yes", "on")

# Page → manifest extraction. Some CDNs only accept the playlist URL *they*
# minted for the client that loaded the page (the token embeds that client's
# IP/ASN), so a playlist URL copied out of a browser gets 403 from this server
# whatever headers it sends. When enabled, a *page* link is fetched with the
# same client/proxy as the download, the m3u8 inside it is extracted, and that
# freshly minted URL is downloaded instead — the site then signs it for us.
# Links that turn out not to be video pages keep flowing to the Direct handler.
HLS_PAGE_EXTRACT = os.getenv("HLS_PAGE_EXTRACT", "true").lower() in ("1", "true", "yes", "on")

# Bytes of a page read while looking for a manifest (the scan stops there).
HLS_PAGE_MAX_BYTES = int(os.getenv("HLS_PAGE_MAX_BYTES", str(4 * 1024 * 1024)))

# How many candidate manifest URLs one page may offer. Each candidate is
# verified with a real request before it is used, so this also caps that work.
HLS_PAGE_MAX_CANDIDATES = int(os.getenv("HLS_PAGE_MAX_CANDIDATES", "5"))

# Follow embed/iframe hops when the submitted page has no manifest of its own
# (players are often hidden behind /embed/… or nested 2-3 iframes deep).
HLS_PAGE_FOLLOW_EMBED = os.getenv("HLS_PAGE_FOLLOW_EMBED", "true").lower() in ("1", "true", "yes", "on")
HLS_PAGE_EMBED_DEPTH = int(os.getenv("HLS_PAGE_EMBED_DEPTH", "3"))

# Optional yt-dlp extractor / fallback downloader tier (gracefully skipped if
# yt-dlp is not installed).
HLS_YTDLP_ENABLED = os.getenv("HLS_YTDLP_ENABLED", "true").lower() in ("1", "true", "yes", "on")
HLS_YTDLP_TIMEOUT = int(os.getenv("HLS_YTDLP_TIMEOUT", "25"))

# Optional curl_cffi Chrome TLS impersonation fallback on HTTP 403/503 WAF blocks
# (gracefully skipped if curl_cffi is not installed).
HLS_CURL_CFFI_ENABLED = os.getenv("HLS_CURL_CFFI_ENABLED", "true").lower() in ("1", "true", "yes", "on")

# Reply with a short hint when a page clearly embeds a player but no readable
# manifest was found, so the user knows to send the .m3u8 link instead.
HLS_PAGE_HINT = os.getenv("HLS_PAGE_HINT", "true").lower() in ("1", "true", "yes", "on")

# Headless-browser fallback (optional). Some hosts build the playlist URL inside
# obfuscated JavaScript behind device/bot fingerprinting — there is no .m3u8 in
# the HTML and no JSON endpoint to call, so only running the page can reach it.
# With Playwright + Chromium installed the page is opened once, the first m3u8
# request is captured, and that URL (minted for OUR egress, which is what makes
# signed CDNs work) is downloaded normally. Without the package this is skipped.
#   install: sudo bash deploy/install-browser.sh
# Chromium goes into <bot dir>/ms-playwright, not into the bot user's home: the
# systemd unit uses ProtectHome=true, which hides /home from the service.
HLS_BROWSER_ENABLED = os.getenv("HLS_BROWSER_ENABLED", "true").lower() in ("1", "true", "yes", "on")

# Seconds to wait for the page to request its manifest.
HLS_BROWSER_TIMEOUT = int(os.getenv("HLS_BROWSER_TIMEOUT", "60"))

# Chromium is closed again after this many idle seconds (frees ~400 MB RAM).
HLS_BROWSER_IDLE = int(os.getenv("HLS_BROWSER_IDLE", "120"))

# How many browser jobs may run at once (each context costs RAM).
HLS_BROWSER_MAX_CONCURRENCY = int(os.getenv("HLS_BROWSER_MAX_CONCURRENCY", "1"))

# Browser proxy: "auto" uses proxy.txt, "none" goes direct. Chromium cannot use
# an authenticated SOCKS5 proxy, so "auto" falls back to a direct connection
# there (with a log line).
HLS_BROWSER_PROXY = os.getenv("HLS_BROWSER_PROXY", "auto").strip().lower()

# Abort ads/images/fonts/CSS and known ad hosts while scanning: faster, cheaper,
# and it keeps the page from pulling megabytes of ad media.
HLS_BROWSER_BLOCK_ADS = os.getenv("HLS_BROWSER_BLOCK_ADS", "true").lower() in ("1", "true", "yes", "on")

# ---------------------------------------------------------------------------
# Concurrency
# ---------------------------------------------------------------------------
# How many download/upload jobs a SINGLE user may run at the same time.
# Every job gets its own "🚫 Batal" button and a slot is reserved as soon as a
# link is accepted (a job waiting at the caption prompt already counts), so a
# user can never start more jobs than this even by spamming links.
# 2 doubles per-user throughput. Keep it in mind together with the service
# limits in deploy/install.sh (MemoryMax / CPUQuota) and CONVERT_CONCURRENCY.
MAX_CONCURRENT_PROCESSES = int(os.getenv("MAX_CONCURRENT_PROCESSES", "2"))

# ---------------------------------------------------------------------------
# Cloudflare WARP (wireproxy) — optional local SOCKS5 + HTTP proxy
# ---------------------------------------------------------------------------
# Loopback host only — non-loopback values are rejected/clamped to 127.0.0.1
# so unauthenticated local proxy ports are never exposed to the network.
WARP_BIND_HOST = os.getenv("WARP_BIND_HOST", "127.0.0.1").strip() or "127.0.0.1"
WARP_SOCKS5_PORT = int(os.getenv("WARP_SOCKS5_PORT", "40000"))
WARP_HTTP_PORT = int(os.getenv("WARP_HTTP_PORT", "40001"))

# Directory for wireproxy binary, wgcf credentials, wireproxy.conf, pid, logs,
# and local fallback state. Defaults to <project_root>/warp so it remains
# writable inside deploy/install.sh's hardened systemd sandbox
# (ProtectSystem=strict, ProtectHome=true, ReadWritePaths=$BOT_DIR).
WARP_DATA_DIR = os.getenv(
    "WARP_DATA_DIR",
    os.path.join(os.path.dirname(os.path.dirname(__file__)), "warp"),
)
WARP_SERVICE_NAME = os.getenv("WARP_SERVICE_NAME", "warp-wireproxy").strip() or "warp-wireproxy"
WARP_MTU = int(os.getenv("WARP_MTU", "1280"))
WARP_KEEPALIVE = int(os.getenv("WARP_KEEPALIVE", "25"))
WARP_ENDPOINT = (
    os.getenv("WARP_ENDPOINT", "engage.cloudflareclient.com:2408").strip()
    or "engage.cloudflareclient.com:2408"
)
WARP_TRACE_TIMEOUT = int(os.getenv("WARP_TRACE_TIMEOUT", "12"))


