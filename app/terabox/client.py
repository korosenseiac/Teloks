"""
TeraBoxClient — async Python port of the TeraBox JS API (TeraBoxApp class).

Reference: https://seiya-npm.github.io/terabox-api/html/api.js.html
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import random
import re
import ssl
import time
import urllib.parse
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import yarl


# ---------------------------------------------------------------------------
# SSL context that excludes ECDHE-RSA-AES128-SHA (matches JS buildConnector)
# ---------------------------------------------------------------------------

def _build_ssl_context() -> ssl.SSLContext:
    ctx = ssl.create_default_context()
    # Exclude the cipher that causes issues matching JS ':!ECDHE-RSA-AES128-SHA'
    try:
        ciphers = ssl._DEFAULT_CIPHERS if hasattr(ssl, "_DEFAULT_CIPHERS") else "DEFAULT"
        # Build a list without the problematic cipher
        excluded = "ECDHE-RSA-AES128-SHA"
        ciphers_str = ":".join(
            c for c in ctx.get_ciphers() if c.get("name") != excluded
        )
        if ciphers_str:
            ctx.set_ciphers(ciphers_str)
    except Exception:
        pass  # If cipher manipulation fails, continue with defaults
    return ctx


_TERABOX_SSL_CTX = _build_ssl_context()

# ---------------------------------------------------------------------------
# Connector factories
# ---------------------------------------------------------------------------

def _default_connector() -> aiohttp.TCPConnector:
    return aiohttp.TCPConnector(ssl=None)  # use default ssl


def _restricted_connector() -> aiohttp.TCPConnector:
    """Used for short_url_info / short_url_list (cipher-restricted TLS)."""
    return aiohttp.TCPConnector(ssl=_TERABOX_SSL_CTX)


def _is_valid_id(value: Any) -> bool:
    """
    True only for a real, non-zero TeraBox numeric id.

    TeraBox share pages are SPAs that ship *placeholder* metadata
    (``"shareid":0``, ``"uk":0``) before their XHR completes — and the
    string ``"0"`` is truthy in Python, so a plain ``if result["shareid"]``
    silently turns "page not readable" into "success".
    """
    if value is None:
        return False
    text = str(value).strip()
    return text.isdigit() and int(text) > 0


def _find_share_info_node(
    node: Any, parent: Optional[Dict[str, Any]] = None, depth: int = 0
) -> Optional[Tuple[Dict[str, Any], Optional[Dict[str, Any]]]]:
    """
    Depth-first search for the dict that carries a *real* share id.

    TeraBox keeps moving its payload around: older pages exposed it as
    ``state["share"]``; current pages nest it at
    ``state["pinia"]["share"]["shareInfo"]``.  Instead of hard-coding a path,
    walk the whole decoded state and accept the first node that has both a
    positive ``shareid`` and a positive owner ``uk`` (the SPA also ships a
    decoy ``"uk": 0`` in its logged-out user store).
    """
    if depth > 12:
        return None
    if isinstance(node, dict):
        if _is_valid_id(node.get("shareid")) and (
            _is_valid_id(node.get("uk")) or _is_valid_id(node.get("owner_id"))
        ):
            return node, parent
        for value in node.values():
            found = _find_share_info_node(value, node, depth + 1)
            if found:
                return found
    elif isinstance(node, list):
        for value in node[:50]:
            found = _find_share_info_node(value, parent, depth + 1)
            if found:
                return found
    return None


def _find_file_list_node(node: Any, depth: int = 0) -> List[Dict[str, Any]]:
    """Return the longest list of file entries (dicts carrying ``fs_id``)."""
    if depth > 12:
        return []
    best: List[Dict[str, Any]] = []
    if isinstance(node, list):
        if node and all(isinstance(x, dict) and "fs_id" in x for x in node[:3]):
            best = [x for x in node if isinstance(x, dict)]
        else:
            for value in node[:50]:
                candidate = _find_file_list_node(value, depth + 1)
                if len(candidate) > len(best):
                    best = candidate
    elif isinstance(node, dict):
        for value in node.values():
            candidate = _find_file_list_node(value, depth + 1)
            if len(candidate) > len(best):
                best = candidate
    return best


def _find_json_object(text: str, start: int) -> Optional[str]:
    """
    Return the brace-balanced ``{...}`` object that begins at *start*.

    Used by the regex fallback to lift a ``"shareInfo": {...}`` blob out of
    raw HTML without being fooled by nested objects (a non-greedy regex stops
    at the first inner ``}``).  String literals and escapes are respected.
    """
    if start < 0 or start >= len(text) or text[start] != "{":
        return None
    depth = 0
    in_string = False
    escaped = False
    for idx in range(start, len(text)):
        ch = text[idx]
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start:idx + 1]
    return None


def _entry_dedup_key(item: Dict[str, Any]) -> Optional[str]:
    """Return a stable deduplication key for a TeraBox file/folder entry."""
    if not isinstance(item, dict):
        return None
    fs_id = item.get("fs_id")
    if fs_id is not None and str(fs_id).strip() != "":
        return f"id:{fs_id}"
    path = item.get("path")
    if path is not None and str(path).strip() != "":
        return f"path:{path}"
    name = item.get("server_filename")
    if name is not None and str(name).strip() != "":
        return f"name:{name}"
    return None


def _merge_file_items(
    existing: List[Dict[str, Any]], incoming: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Merge file entry lists preserving order and deduplicating by entry key."""
    merged: List[Dict[str, Any]] = []
    seen: set[str] = set()
    for source in (existing, incoming):
        for item in source:
            key = _entry_dedup_key(item)
            if key is not None:
                if key in seen:
                    continue
                seen.add(key)
            merged.append(item)
    return merged


def _parse_has_more(data: Dict[str, Any]) -> Optional[bool]:
    """
    Parse TeraBox's ``has_more`` / ``hasMore`` flag safely.

    Returns ``True``/``False`` when explicitly present, or ``None`` when
    omitted/unrecognized. Handles string ``"0"``/``"false"`` without falling
    into Python's ``bool("0") is True`` trap.
    """
    if not isinstance(data, dict):
        return None
    for key in ("has_more", "hasMore", "hasmore"):
        if key not in data:
            continue
        val = data.get(key)
        if val is None:
            continue
        if isinstance(val, bool):
            return val
        if isinstance(val, (int, float)):
            return val != 0
        if isinstance(val, str):
            text = val.strip().lower()
            if text in ("1", "true", "yes"):
                return True
            if text in ("0", "false", "no", ""):
                return False
    return None


def _surl_variants(surl: str, prefer_no_prefix: bool = False) -> List[str]:
    """Return deduplicated with-``1`` and without-``1`` share-code variants."""
    no_prefix = surl[1:] if surl.startswith("1") and len(surl) > 1 else surl
    with_prefix = surl if surl.startswith("1") else ("1" + surl)
    ordered = [no_prefix, with_prefix] if prefer_no_prefix else [with_prefix, no_prefix]
    variants: List[str] = []
    for candidate in ordered:
        if candidate and candidate not in variants:
            variants.append(candidate)
    return variants


# ---------------------------------------------------------------------------
# TeraBoxClient
# ---------------------------------------------------------------------------

class TeraBoxClient:
    """
    Async client for TeraBox public API.

    Usage::

        client = TeraBoxClient(ndus_token="…")
        await client.update_app_data()
        await client.check_login()
        info = await client.short_url_info("1abcXYZ")
    """

    DEFAULT_DOMAIN = "https://www.terabox.com"
    USER_AGENT = (
        "terabox;1.40.0.132;PC;PC-Windows;10.0.26100;WindowsTeraBox"
    )

    # ------------------------------------------------------------------ init

    def __init__(self, ndus_token: str) -> None:
        self.ndus_token = ndus_token
        self.domain = self.DEFAULT_DOMAIN
        # Cookie string sent with every request
        self._cookie_str = f"lang=en; ndus={ndus_token}"
        # App-level tokens obtained from update_app_data()
        self.js_token: str = ""
        self.bds_token: str = ""
        self.logid: str = ""
        self.csrf: str = ""
        self.pcf_token: str = ""
        self.account_id: str = ""
        # Shared aiohttp session (created lazily)
        self._session: Optional[aiohttp.ClientSession] = None
        # Saved cookie jar from successful share-page scrape
        self._share_jar: Optional[aiohttp.CookieJar] = None
        # randsk token from share verification (needed as cookie for share/list)
        self._randsk: str = ""
        # Domain that actually served the share data (after redirects)
        self._share_domain: str = ""
        # All domains seen during share page scraping (for fallback)
        self._scrape_seen_domains: List[str] = []
        # Share auth tokens from shorturlinfo (needed for share/list)
        self._share_uk: str = ""
        self._share_id: str = ""
        self._share_sign: str = ""
        self._share_timestamp: str = ""
        # Cached working (domain, shorturl) pair for paginated /share/list calls
        self._share_list_working: Optional[Tuple[str, str]] = None

    # ---------------------------------------------------------------- helpers

    BROWSER_UA = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    )

    @property
    def _headers(self) -> Dict[str, str]:
        return {
            "User-Agent": self.USER_AGENT,
            "Cookie": self._cookie_str,
            "Referer": self.domain + "/",
            "Accept-Encoding": "identity",
        }

    def _generate_logid(self) -> str:
        """Generate a logid similar to the TeraBox web client."""
        ts = str(int(time.time() * 1000))
        raw = f"{ts}{self.ndus_token[:8]}"
        return hashlib.md5(raw.encode()).hexdigest().upper()

    def _session_for(self, restricted: bool = False) -> aiohttp.ClientSession:
        """Return a fresh one-shot session (each call creates a new one)."""
        connector = _restricted_connector() if restricted else _default_connector()
        return aiohttp.ClientSession(
            connector=connector,
            headers=self._headers,
        )

    async def close(self) -> None:
        """Close the shared session if open."""
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None

    # --------------------------------------------------------- _extract_js_token

    @staticmethod
    def _extract_js_token(html: str) -> str:
        """
        Extract the actual jsToken value from an HTML page.

        TeraBox embeds jsToken in two known formats:
          1. jsToken = "HEXSTRING"                                       → direct
          2. jsToken = "function%20fn%28a%29...fn%28%22HEXSTRING%22%29"  → URL-encoded wrapper

        In case (2) the value is URL-encoded inside the quotes, so we
        URL-decode it first, then extract the fn() argument.
        """
        # Step 0: Handle eval(decodeURIComponent(`...jsToken...`))
        duri_match = re.search(r'decodeURIComponent\(`([^`]*jsToken[^`]*)`\)', html)
        if duri_match:
            decoded_block = urllib.parse.unquote(duri_match.group(1))
            inner = re.search(r'fn\("([A-Fa-f0-9]{32,})"\)', decoded_block)
            if inner:
                return inner.group(1)

        # Step 1: Try fn("HEX") directly in the raw HTML (unlikely but free)
        fn_match = re.search(r'fn\(\\?"([A-Fa-f0-9]{32,})\\?"\)', html)
        if fn_match:
            return fn_match.group(1)

        # Step 2: Broad capture of jsToken = "..." (may be URL-encoded wrapper)
        m = (
            re.search(r'jsToken\s*=\s*"([^"]+)"', html)
            or re.search(r"jsToken\s*=\s*'([^']+)'", html)
            or re.search(r'"jsToken"\s*:\s*"([^"]+)"', html)
        )
        if not m:
            return ""

        raw = m.group(1)

        # Step 3: URL-decode the captured value (may be encoded once or twice)
        decoded = urllib.parse.unquote(raw)
        decoded2 = urllib.parse.unquote(decoded)
        print(f"[TB] _extract_js_token raw_len={len(raw)} decoded_preview={decoded2[:80]!r}")

        # Step 4: Look for fn("HEXSTRING") in the decoded value
        for candidate in (decoded2, decoded, raw):
            inner = re.search(r'fn\("([A-Fa-f0-9]{32,})"\)', candidate)
            if inner:
                return inner.group(1)

        # Step 5: If decoded value is purely hex (direct token), return it
        if re.fullmatch(r'[A-Fa-f0-9]{32,}', decoded2):
            return decoded2

        # Step 6: If it looks like code / not a token, reject it.
        if "function" in decoded2 or "{" in decoded2:
            # Last resort: try to find any long hex string in the decoded value
            hex_match = re.search(r'([A-Fa-f0-9]{64,})', decoded2)
            if hex_match:
                return hex_match.group(1)
            return ""

        return raw

    # -------------------------------------------------------- update_app_data

    async def update_app_data(self, custom_path: Optional[str] = None) -> bool:
        """
        Fetch the TeraBox main page and extract JS/BD tokens.
        Mirrors TeraBoxApp#updateAppData (lines 491–575 of api.js).
        """
        path = custom_path or "main"
        url = f"{self.domain}/{path}"
        print(f"[TB] update_app_data → GET {url}")
        try:
            async with self._session_for() as session:
                async with session.get(
                    url,
                    allow_redirects=True,
                    timeout=aiohttp.ClientTimeout(total=30),
                ) as resp:
                    # Handle redirect to different hostname
                    if resp.url.host != urllib.parse.urlparse(self.domain).hostname:
                        self.domain = f"{resp.url.scheme}://{resp.url.host}"
                        self._cookie_str = f"lang=en; ndus={self.ndus_token}"
                        print(f"[TB] update_app_data → domain redirected to {self.domain}")

                    html = await resp.text(errors="replace")
                    print(f"[TB] update_app_data ← HTTP {resp.status} | html_len={len(html)}")

            # Extract jsToken — try multiple patterns
            self.js_token = self._extract_js_token(html)

            # Extract templateData JSON blob
            template_match = re.search(
                r'locals\.templateData\s*=\s*(\{.*?\});\s*\n', html, re.DOTALL
            )
            if not template_match:
                # Fallback: look for window.templateData
                template_match = re.search(
                    r'window\.templateData\s*=\s*(\{.*?\});', html, re.DOTALL
                )
            if template_match:
                try:
                    data = json.loads(template_match.group(1))
                    self.csrf = data.get("csrf", "")
                    self.pcf_token = data.get("pcfToken", "")
                    self.bds_token = data.get("bdstoken", "")
                    self.account_id = str(data.get("uk", ""))
                    self.logid = data.get("logid", "")
                except json.JSONDecodeError:
                    pass

            # Alternative: look for bdstoken directly
            if not self.bds_token:
                bds_match = re.search(r'"bdstoken"\s*:\s*"([^"]+)"', html)
                if bds_match:
                    self.bds_token = bds_match.group(1)

            print(
                f"[TB] update_app_data → tokens: "
                f"js_token={'OK' if self.js_token else 'MISSING'} "
                f"bds_token={'OK' if self.bds_token else 'MISSING'} "
                f"logid={self.logid!r} csrf={self.csrf!r}"
            )

            # If jsToken still missing, try fetching /disk/home page as fallback
            if not self.js_token and not custom_path:
                print("[TB] update_app_data → jsToken MISSING, retrying with /disk/home")
                await self.update_app_data("disk/home")

            return True

        except Exception as e:
            print(f"[TB] update_app_data error: {e}")
            return False

    # ----------------------------------------------------------- check_login

    async def check_login(self) -> bool:
        """
        Verify the NDUS token is still valid.
        Mirrors TeraBoxApp#checkLogin (lines 696–729 of api.js).
        Returns True if logged in, False otherwise.
        """
        candidates: List[str] = []
        for d in (self.domain, "https://dm.terabox.com", "https://www.terabox.com"):
            if d and d not in candidates:
                candidates.append(d)

        for idx, domain in enumerate(candidates):
            self.domain = domain
            url = f"{self.domain}/api/check/login"
            print(f"[TB] check_login → GET {url}")

            # For fallback domains, refresh tokens first so subsequent account
            # APIs (create_dir/share_transfer/filemanager) use the right domain.
            if idx > 0:
                await self.update_app_data()

            try:
                async with self._session_for() as session:
                    async with session.get(
                        url,
                        timeout=aiohttp.ClientTimeout(total=15),
                        allow_redirects=False,
                    ) as resp:
                        # 302 may carry region-domain-prefix header
                        new_prefix = resp.headers.get("x-redirect-domain", "")
                        if new_prefix:
                            self.domain = f"https://{new_prefix}.terabox.com"
                            print(f"[TB] check_login → domain redirected to {self.domain}")
                        data = await resp.json(content_type=None)
                        print(f"[TB] check_login ← HTTP {resp.status} | {data}")
                        errno = data.get("errno", -1)
                        if errno == 0:
                            return True
                        print(f"[TB] check_login: errno={errno} on {domain}, trying next domain")
            except Exception as e:
                print(f"[TB] check_login error on {domain}: {e}")

        return False

    # -------------------------------------------------------- short_url_info

    async def short_url_info(
        self, surl: str, share_host: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Fetch share metadata (share_id, uk, file list).

        Multi-strategy approach to bypass datacenter IP anti-bot:
        1. Browser-session scrape with cookie chain (WAP, sharing/link, /s/)
        2. REST API with different configurations (UA, clienttype, jsToken)

        Parameters
        ----------
        surl : str
            The raw code from the share URL path.
        share_host : str, optional
            Hostname from the original share URL.
        """
        base = f"https://{share_host}" if share_host else self.domain

        # A new link means every piece of share state from the previous one
        # is stale (the client is a singleton shared by all users).
        self.reset_share_state()

        # -------- Strategy 1: Browser-session scrape --------
        page_data = await self._scrape_share_page(base, surl)
        # A usable payload needs BOTH a real shareid and the owner uk: the
        # owner id is what /share/list (and share_transfer) key on, so a
        # "shareid but no uk" scrape is only a half-answer and must not stop
        # us from trying the REST API.
        if (
            page_data
            and _is_valid_id(page_data.get("shareid"))
            and _is_valid_id(page_data.get("uk"))
        ):
            print(
                f"[TB] short_url_info → got valid data from scrape "
                f"(shareid={page_data['shareid']} uk={page_data['uk']} "
                f"files={len(page_data.get('file_list') or [])})"
            )
            self._apply_randsk(page_data)
            return await self._complete_share_info(
                {**page_data, "errno": 0}, surl, share_host
            )
        if page_data:
            print(
                f"[TB] short_url_info → scrape incomplete: shareid="
                f"{page_data.get('shareid')!r} uk={page_data.get('uk')!r} — "
                f"trying REST API"
            )
        # Keep whatever the scrape managed to read so the handler can report a
        # meaningful "incomplete metadata" error if the API is blocked too.
        scrape_fallback = page_data

        # -------- Strategy 2: REST API with multiple configs --------
        browser_ua = (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        )
        # Ensure jsToken is available
        if not self.js_token:
            if share_host and share_host not in self.domain:
                await self._fetch_js_token_from(base)
            else:
                await self.update_app_data()

        api_configs = [
            # (extra_params, user_agent, description)
            (
                {"jsToken": self.js_token, "web": "1", "channel": "dubox", "clienttype": "0"},
                self.USER_AGENT, "desktop+jsToken",
            ),
            ({}, browser_ua, "browser_minimal"),
            ({"clienttype": "5"}, browser_ua, "mobile_ct"),
        ]

        # Build alternative surl variants to try
        # /s/CODE  → CODE includes a 1-char type prefix (usually '1')
        # sharing/link?surl=CODE → CODE does NOT include the prefix
        # API shorturl param needs the prefix.  Try both variants.
        surl_variants = [surl]
        if surl.startswith("1") and len(surl) > 1:
            surl_variants.append(surl[1:])   # also try without '1' prefix
        else:
            surl_variants.append("1" + surl)  # also try with '1' prefix

        last_data = None
        for try_surl in surl_variants:
            for extra, ua, desc in api_configs:
                params = {"app_id": "250528", "shorturl": try_surl, "root": "1", **extra}
                url = f"{base}/api/shorturlinfo?" + urllib.parse.urlencode(params)
                print(f"[TB] short_url_info({desc}, surl={try_surl!r}) → GET {url}")
                try:
                    req_headers = {
                        "User-Agent": ua,
                        "Cookie": self._cookie_str,
                        "Referer": base + "/",
                        "Accept-Encoding": "identity",
                    }
                    async with self._session_for(restricted=True) as session:
                        async with session.get(
                            url, headers=req_headers,
                            timeout=aiohttp.ClientTimeout(total=20),
                        ) as resp:
                            data = await resp.json(content_type=None)
                            errno = data.get("errno", -1)
                            print(f"[TB] short_url_info({desc}) ← HTTP {resp.status} | errno={errno} | keys={list(data.keys())}")
                            if errno == 0:
                                if _is_valid_id(data.get("shareid")):
                                    self._apply_randsk(data)
                                    return await self._complete_share_info(
                                        data, surl, share_host
                                    )
                                print(
                                    f"[TB] short_url_info({desc}) → errno=0 but "
                                    f"placeholder shareid={data.get('shareid')!r}, continuing"
                                )
                                last_data = data
                                continue
                            last_data = data
                            if errno not in (400210, -6):
                                return data  # Non-verify error, stop trying
                except Exception as e:
                    print(f"[TB] short_url_info({desc}) error: {e}")
                    continue

        print(f"[TB] short_url_info → all strategies exhausted")
        return last_data or scrape_fallback

    async def _fetch_shorturlinfo_with_jar(
        self,
        surl: str,
        share_host: Optional[str],
        page: int = 1,
        num: int = 100,
    ) -> Optional[Dict[str, Any]]:
        """
        Query ``/api/shorturlinfo`` using cookies accumulated in ``self._share_jar``.

        Used to obtain ``randsk`` / auth tokens after an SSR scrape and as a
        paginated fallback when ``/share/list`` fails.
        """
        base = f"https://{share_host}" if share_host else self.domain
        api_domains: List[str] = []
        for candidate in (
            self._share_domain,
            base,
            *getattr(self, "_scrape_seen_domains", []),
        ):
            if candidate and candidate not in api_domains:
                api_domains.append(candidate)

        cookie_map: Dict[str, str] = {}
        if self._share_jar:
            for c in self._share_jar:
                cookie_map[c.key] = c.value
        cookie_map.setdefault("lang", "en")
        cookie_map["ndus"] = self.ndus_token
        cookie_str = "; ".join(f"{k}={v}" for k, v in cookie_map.items())

        surl_variants = _surl_variants(surl, prefer_no_prefix=False)
        last_data: Optional[Dict[str, Any]] = None

        for api_domain in api_domains:
            for try_surl in surl_variants:
                params: Dict[str, str] = {
                    "app_id": "250528",
                    "shorturl": try_surl,
                    "root": "1",
                    "page": str(page),
                    "num": str(num),
                }
                if self.js_token:
                    params["jsToken"] = self.js_token

                api_url = f"{api_domain}/api/shorturlinfo"
                print(
                    f"[TB] _fetch_shorturlinfo_with_jar → GET {api_url} "
                    f"(surl={try_surl!r} page={page} num={num})"
                )
                try:
                    connector = aiohttp.TCPConnector(ssl=None)
                    jar = self._share_jar or aiohttp.CookieJar(unsafe=True)
                    async with aiohttp.ClientSession(
                        connector=connector,
                        cookie_jar=jar,
                    ) as session:
                        async with session.get(
                            api_url,
                            params=params,
                            headers={
                                "User-Agent": self.BROWSER_UA,
                                "Cookie": cookie_str,
                                "Referer": f"{api_domain}/",
                                "Accept-Encoding": "identity",
                            },
                            allow_redirects=True,
                            timeout=aiohttp.ClientTimeout(total=20),
                        ) as resp:
                            data = await resp.json(content_type=None)
                            errno = data.get("errno", -1)
                            items_len = len(data.get("list") or data.get("file_list") or [])
                            print(
                                f"[TB] _fetch_shorturlinfo_with_jar ← HTTP {resp.status} "
                                f"| errno={errno} | files={items_len} | page={page}"
                            )
                            last_data = data
                            if errno == 0 and (
                                _is_valid_id(data.get("shareid"))
                                or (page > 1 and items_len > 0)
                            ):
                                self._apply_randsk(data)
                                return data
                except Exception as e:
                    print(f"[TB] _fetch_shorturlinfo_with_jar error ({api_domain}): {e}")

        return last_data

    async def _complete_share_info(
        self,
        info: Dict[str, Any],
        surl: str,
        share_host: Optional[str],
    ) -> Dict[str, Any]:
        """
        Ensure the payload carries the *complete* root file list.

        ``/api/shorturlinfo`` may return metadata only, and TeraBox SSR pages
        commonly truncate ``shareFiles`` to the first page (e.g., 17–20 items)
        even when the share root contains 60+ files.  This step paginates
        ``/share/list`` (with ``/api/shorturlinfo`` fallback) and merges all
        discovered root entries without ever discarding items already parsed.
        """
        items: List[Dict[str, Any]] = list(info.get("file_list") or info.get("list") or [])
        raw_total = info.get("files_total")
        try:
            files_total = int(raw_total) if raw_total is not None and str(raw_total).strip().isdigit() else 0
        except (TypeError, ValueError):
            files_total = 0
        has_more = _parse_has_more(info)
        from_ssr = bool(info.get("_from_ssr"))

        needs_more = (
            (not items)
            or (has_more is True)
            or (files_total > len(items))
            or (from_ssr and len(items) >= 10)
            or (not from_ssr and has_more is None and len(items) >= 15)
        )

        if not needs_more:
            info["file_list"] = items
            return info

        # /share/list keys on the owner uk.  Without it the request can only
        # come back errno=105 ("share not found"), so don't waste the round
        # trips — preserve any existing items and return.
        if not _is_valid_id(self._share_uk):
            print(
                "[TB] _complete_share_info → owner uk is missing/placeholder; "
                "skipping /share/list"
            )
            info["file_list"] = items
            return info

        print(
            f"[TB] _complete_share_info → completing root list "
            f"(have={len(items)}, files_total={files_total}, has_more={has_more}, from_ssr={from_ssr})"
        )

        # If we came from SSR without randsk, hit /api/shorturlinfo first with
        # the warmed jar to acquire randsk/sign/timestamp and any page-1 items.
        fetched_su_page1 = False
        if not self._randsk:
            fetched_su_page1 = True
            su_resp = await self._fetch_shorturlinfo_with_jar(
                surl, share_host, page=1, num=100
            )
            if su_resp and su_resp.get("errno") == 0:
                su_items = su_resp.get("list") or su_resp.get("file_list") or []
                if su_items:
                    items = _merge_file_items(items, su_items)
                    print(
                        f"[TB] _complete_share_info → after shorturlinfo page 1: "
                        f"{len(items)} item(s)"
                    )

        # Primary paginated listing via /share/list
        listing = await self.short_url_list_all(surl, "", share_host=share_host)
        share_list_ok = bool(listing and listing.get("errno") == 0)
        if share_list_ok:
            listed_items = listing.get("list") or listing.get("file_list") or []
            if listed_items:
                items = _merge_file_items(items, listed_items)
                print(
                    f"[TB] _complete_share_info → after short_url_list_all: "
                    f"{len(items)} root item(s)"
                )

        # Fallback: if /share/list failed and we still suspect truncation,
        # paginate /api/shorturlinfo directly.
        if (not share_list_ok) and (
            files_total > len(items) or has_more is True or len(items) >= 15
        ):
            start_page = 2 if fetched_su_page1 else 1
            for page in range(start_page, 201):
                su_page = await self._fetch_shorturlinfo_with_jar(
                    surl, share_host, page=page, num=100
                )
                if not su_page or su_page.get("errno") != 0:
                    break
                page_items = su_page.get("list") or su_page.get("file_list") or []
                if not page_items:
                    break
                before = len(items)
                items = _merge_file_items(items, page_items)
                if len(items) == before:
                    break
                if _parse_has_more(su_page) is False:
                    break
            print(
                f"[TB] _complete_share_info → after shorturlinfo pagination fallback: "
                f"{len(items)} root item(s)"
            )

        info["list"] = items
        info["file_list"] = items
        if not items:
            print("[TB] _complete_share_info → share/list returned no items")
        return info

    def reset_share_state(self) -> None:
        """
        Forget everything learned about the *previous* share.

        ``TeraBoxClient`` is a module-level singleton, so share tokens would
        otherwise leak from one link to the next — and the placeholder
        ``"0"`` written by a failed scrape could never be overwritten because
        ``_apply_randsk`` used to skip non-empty attributes.
        """
        self._share_uk = ""
        self._share_id = ""
        self._share_sign = ""
        self._share_timestamp = ""
        self._randsk = ""
        self._share_jar = None
        self._share_domain = ""
        self._scrape_seen_domains = []
        self._share_list_working = None

    def _apply_randsk(self, data: Dict[str, Any]) -> None:
        """Extract share auth tokens from an API response and store them."""
        randsk = data.get("randsk", "")
        if randsk:
            self._randsk = randsk
            print(f"[TB] _apply_share_tokens → stored randsk (len={len(randsk)})")
            if self._share_jar and self._share_domain:
                # Do NOT overwrite TSID — the server-set value from page
                # visits is the correct share verification token.
                # Only add 'randsk' as a separate cookie.
                existing_tsid = None
                for c in self._share_jar:
                    if c.key == "TSID":
                        existing_tsid = c.value
                        break
                decoded_randsk = urllib.parse.unquote(randsk)
                self._share_jar.update_cookies(
                    {"randsk": decoded_randsk},
                    yarl.URL(self._share_domain),
                )
                print(
                    f"[TB] _apply_share_tokens → jar: existing TSID={existing_tsid!r} "
                    f"| added randsk for {self._share_domain}"
                )

        # Store share identifiers needed for share/list.
        # Real values always overwrite older ones (a placeholder "0" written
        # by an earlier failed scrape must never stick) and placeholders are
        # rejected outright.
        for src, attr in [
            ("uk", "_share_uk"), ("uk_str", "_share_uk"),
            ("shareid", "_share_id"),
            ("sign", "_share_sign"),
            ("timestamp", "_share_timestamp"),
        ]:
            val = data.get(src)
            if not val:
                continue
            if attr in ("_share_uk", "_share_id") and not _is_valid_id(val):
                print(f"[TB] _apply_share_tokens → ignoring placeholder {attr}={val!r}")
                continue
            if str(val) != getattr(self, attr, ""):
                setattr(self, attr, str(val))

        print(
            f"[TB] _apply_share_tokens → uk={self._share_uk} "
            f"shareid={self._share_id} sign={self._share_sign[:8] if self._share_sign else '?'}... "
            f"ts={self._share_timestamp}"
        )

    async def _scrape_share_page(
        self, base_url: str, surl: str
    ) -> Optional[Dict[str, Any]]:
        """
        Multi-strategy scrape of TeraBox share pages.

        Uses browser-like sessions with cookie accumulation to avoid
        triggering anti-bot protections.  Tries multiple endpoints
        (WAP, sharing/link, /s/) across multiple domains.
        """
        browser_ua = (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        )
        mobile_ua = (
            "Mozilla/5.0 (Linux; Android 13; SM-S918B) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Mobile Safari/537.36"
        )

        # Build list of domains to try
        domains = [base_url]
        for alt in ("https://www.terabox.com", "https://1024terabox.com"):
            if alt.rstrip("/") != base_url.rstrip("/"):
                domains.append(alt)

        for domain in domains:
            print(f"[TB] _scrape → domain {domain}")
            result = await self._scrape_one_domain(domain, surl, browser_ua, mobile_ua)
            if result and _is_valid_id(result.get("shareid")):
                return result

        print(f"[TB] _scrape → all domains/endpoints failed")
        return None

    async def _scrape_one_domain(
        self, domain: str, surl: str,
        browser_ua: str, mobile_ua: str,
    ) -> Optional[Dict[str, Any]]:
        """
        Try multiple share-page endpoints on *one* TeraBox domain,
        all sharing the same ``CookieJar`` so that session cookies
        accumulate naturally (like a real browser).
        """
        # Cookie jar pre-seeded with NDUS
        jar = aiohttp.CookieJar(unsafe=True)
        jar.update_cookies(
            {"lang": "en", "ndus": self.ndus_token},
            yarl.URL(domain),
        )

        connector = aiohttp.TCPConnector(ssl=None)
        base_headers = {
            "Accept": (
                "text/html,application/xhtml+xml,application/xml;"
                "q=0.9,image/avif,image/webp,*/*;q=0.8"
            ),
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "identity",
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "none",
            "Sec-Fetch-User": "?1",
            "Upgrade-Insecure-Requests": "1",
        }

        try:
            async with aiohttp.ClientSession(
                connector=connector,
                cookie_jar=jar,
                headers=base_headers,
            ) as session:
                # ------ Step 1: Warm up — visit domain root for session cookies ------
                print(f"[TB]   warmup → GET {domain}/")
                try:
                    async with session.get(
                        f"{domain}/",
                        headers={"User-Agent": browser_ua},
                        allow_redirects=True,
                        timeout=aiohttp.ClientTimeout(total=15),
                    ) as resp:
                        warmup_html = await resp.text(errors="replace")
                        real_domain = f"{resp.url.scheme}://{resp.url.host}"
                        cookie_count = sum(1 for _ in jar)
                        print(
                            f"[TB]   warmup ← HTTP {resp.status} | len={len(warmup_html)} "
                            f"| final={real_domain} | cookies={cookie_count}"
                        )
                        # Harvest jsToken from warmup page
                        js = self._extract_js_token(warmup_html)
                        if js:
                            self.js_token = js
                            print(f"[TB]   warmup → got jsToken")
                except Exception as e:
                    print(f"[TB]   warmup error: {e}")

                # ------ Step 2: Try share-page endpoints ------
                # Build surl variants for page scraping
                surl_no_prefix = surl[1:] if surl.startswith("1") and len(surl) > 1 else surl
                surl_with_prefix = surl if surl.startswith("1") else ("1" + surl)

                endpoints = [
                    # WAP mobile endpoint — usually server-side rendered
                    (f"{domain}/wap/share/filelist?surl={surl}", mobile_ua, "WAP"),
                    # sharing/link desktop page (uses surl without type prefix)
                    (f"{domain}/sharing/link?surl={surl_no_prefix}&root=1&path=%2F", browser_ua, "sharing"),
                    # Original /s/ page (always has type prefix, usually '1')
                    (f"{domain}/s/{surl_with_prefix}", browser_ua, "/s/"),
                ]

                # Collect redirect-target domains seen during page visits
                seen_domains: list[str] = []
                # Also store on the client for later use by share_transfer
                self._scrape_seen_domains = []

                for url, ua, desc in endpoints:
                    print(f"[TB]   try {desc} → GET {url}")
                    try:
                        async with session.get(
                            url,
                            headers={"User-Agent": ua},
                            allow_redirects=True,
                            timeout=aiohttp.ClientTimeout(total=25),
                        ) as resp:
                            html = await resp.text(errors="replace")
                            resp_domain = f"{resp.url.scheme}://{resp.url.host}"
                            if resp_domain not in seen_domains:
                                seen_domains.append(resp_domain)
                                self._scrape_seen_domains.append(resp_domain)
                            print(
                                f"[TB]   {desc} ← HTTP {resp.status} | len={len(html)} "
                                f"| final={resp.url}"
                            )
                            if len(html) < 500:
                                print(f"[TB]   {desc} → too short, skipping")
                                continue
                    except Exception as e:
                        print(f"[TB]   {desc} error: {e}")
                        continue

                    # Always extract jsToken from every fetched page
                    js = self._extract_js_token(html)
                    if js:
                        self.js_token = js
                        print(f"[TB]   {desc} → got jsToken")

                    result = self._parse_share_html(html)
                    if result and _is_valid_id(result.get("shareid")):
                        print(
                            f"[TB]   {desc} → SUCCESS shareid={result['shareid']} "
                            f"uk={result.get('uk')} "
                            f"files={len(result.get('file_list') or [])}"
                        )
                        self._share_jar = jar
                        self._share_domain = resp_domain
                        return result
                    if result:
                        print(
                            f"[TB]   {desc} → parsed placeholder shareid="
                            f"{result.get('shareid')!r}, ignoring"
                        )

                # ------ Step 3: Try REST API on redirect-target domains ------
                # Pages redirected to different domains (e.g. 1024terabox.com →
                # www.1024tera.com).  Cookies in the jar are keyed by the domain
                # that *set* them, so we must hit the same domain for the API call.
                api_domains = list(dict.fromkeys(seen_domains + [domain]))
                print(f"[TB]   API domains to try: {api_domains}")

                # Also build an explicit Cookie header from the jar as fallback
                all_cookies = {c.key: c.value for c in jar}
                cookie_str = "; ".join(f"{k}={v}" for k, v in all_cookies.items())
                print(f"[TB]   jar cookies: {list(all_cookies.keys())}")

                # Try API with both surl variants (with/without '1' prefix)
                surl_api_variants = [surl]
                if surl.startswith("1") and len(surl) > 1:
                    surl_api_variants.append(surl[1:])
                else:
                    surl_api_variants.append("1" + surl)

                for try_surl in surl_api_variants:
                    api_params: Dict[str, str] = {
                        "app_id": "250528",
                        "shorturl": try_surl,
                        "root": "1",
                    }
                    if self.js_token:
                        api_params["jsToken"] = self.js_token

                    for api_domain in api_domains:
                        api_url = f"{api_domain}/api/shorturlinfo"
                        print(f"[TB]   try API → {api_url} (surl={try_surl!r})")
                        try:
                            async with session.get(
                                api_url,
                                params=api_params,
                                headers={
                                    "User-Agent": browser_ua,
                                    "Cookie": cookie_str,
                                    "Referer": f"{api_domain}/",
                                },
                                timeout=aiohttp.ClientTimeout(total=20),
                            ) as resp:
                                data = await resp.json(content_type=None)
                                errno = data.get("errno", -1)
                                final_domain = f"{resp.url.scheme}://{resp.url.host}"
                                print(f"[TB]   API ← HTTP {resp.status} | errno={errno} | final={final_domain}")
                                if errno == 0:
                                    self._share_jar = jar
                                    self._share_domain = final_domain
                                    self._apply_randsk(data)
                                    return data
                        except Exception as e:
                            print(f"[TB]   API error ({api_domain}): {e}")

        except Exception as e:
            print(f"[TB] _scrape_one_domain session error: {e}")

        return None

    # ----------------------------------------------------- _parse_share_html

    @staticmethod
    def _parse_share_html(html: str) -> Optional[Dict[str, Any]]:
        """
        Extract share data (shareid, uk, file_list) from TeraBox HTML.

        Tries multiple known patterns, and only accepts a result that carries
        a *real* (non-zero) shareid **and** owner uk — TeraBox SPA shells
        embed placeholder ``"shareid":0`` / ``"uk":0`` values (with an empty
        ``fileList``) that must never be mistaken for a readable share.  The
        payload is searched recursively because the current pages nest it at
        ``__INITIAL_STATE__.pinia.share.shareInfo``.
        """
        result: Dict[str, Any] = {}

        def _accept(payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            """Return *payload* only when it has a real shareid and owner uk."""
            if _is_valid_id(payload.get("shareid")) and _is_valid_id(payload.get("uk")):
                payload["_meta_only"] = not payload.get("file_list")
                payload["_from_ssr"] = True
                return payload
            return None

        # Pattern 1: window.__INITIAL_STATE__ = {...}
        # Brace-match the blob instead of using a non-greedy regex, so nested
        # objects and "};" sequences inside strings can never truncate it.
        state_m = re.search(r'window\.__INITIAL_STATE__\s*=\s*', html)
        state_blob = _find_json_object(html, state_m.end()) if state_m else None
        if state_blob:
            try:
                state = json.loads(state_blob)
                print(f"[TB]   found __INITIAL_STATE__ keys={list(state.keys())[:12]}")

                found = _find_share_info_node(state)
                if found:
                    share, parent = found
                    file_list: List[Dict[str, Any]] = []
                    # The root listing normally sits next to shareInfo
                    # (pinia.share.shareFiles); fall back to a deep search.
                    if parent:
                        for key in ("shareFiles", "fileList", "file_list", "list"):
                            value = parent.get(key)
                            if isinstance(value, list) and value:
                                file_list = value
                                break
                    if not file_list:
                        file_list = _find_file_list_node(state)
                    if not file_list:
                        # Deep links carry a single file in shareInfo.fileInfo.
                        file_info = share.get("fileInfo")
                        if isinstance(file_info, dict) and file_info.get("fs_id"):
                            file_list = [file_info]

                    result["shareid"] = str(
                        share.get("shareid") or share.get("share_id") or ""
                    )
                    result["uk"] = str(share.get("uk") or share.get("owner_id") or "")
                    result["sign"] = str(share.get("sign") or "")
                    result["timestamp"] = str(share.get("timestamp") or "")
                    result["file_list"] = file_list

                    randsk = (
                        share.get("randsk")
                        or (parent or {}).get("randsk")
                        or share.get("sekey")
                        or ""
                    )
                    if randsk:
                        result["randsk"] = str(randsk)

                    hm = _parse_has_more(parent or {})
                    if hm is None:
                        hm = _parse_has_more(share)
                    if hm is not None:
                        result["has_more"] = hm

                    print(
                        f"[TB]   shareInfo → shareid={result['shareid']} "
                        f"uk={result['uk']} files={len(file_list)}"
                    )
                    total = share.get("filesTotal")
                    if total is None and parent:
                        total = parent.get("filesTotal")
                    if total is not None and _is_valid_id(total):
                        result["files_total"] = int(total)
                        if file_list and int(total) != len(file_list):
                            print(
                                f"[TB]   WARNING: shareInfo.filesTotal={total} but "
                                f"SSR listed {len(file_list)} entry/entries — "
                                f"the listing may be paginated"
                            )

                    ok = _accept(result)
                    if ok:
                        return ok
                    print(
                        f"[TB]   __INITIAL_STATE__ rejected shareid="
                        f"{result['shareid']!r} uk={result['uk']!r} → discarded"
                    )
                else:
                    print(
                        "[TB]   __INITIAL_STATE__ → no node with shareid+uk found"
                    )
            except json.JSONDecodeError as e:
                print(f"[TB]   __INITIAL_STATE__ JSON error: {e}")

        # Pattern 2: locals.init({...})
        if not _is_valid_id(result.get("shareid")):
            m = re.search(r'locals\.init\((\{.+?\})\)', html, re.DOTALL)
            if m:
                try:
                    data = json.loads(m.group(1))
                    print(f"[TB]   found locals.init keys={list(data.keys())[:12]}")
                    result["shareid"] = str(data.get("shareid", ""))
                    result["uk"] = str(data.get("uk", ""))
                    result["file_list"] = data.get("file_list", [])
                    ok = _accept(result)
                    if ok:
                        return ok
                except json.JSONDecodeError:
                    pass

        # Pattern 3: window.jsData = {...}
        if not _is_valid_id(result.get("shareid")):
            m = re.search(r'window\.jsData\s*=\s*(\{.+?\})\s*;', html, re.DOTALL)
            if m:
                try:
                    data = json.loads(m.group(1))
                    print(f"[TB]   found jsData keys={list(data.keys())[:12]}")
                    result["shareid"] = str(data.get("shareid") or data.get("share_id", ""))
                    result["uk"] = str(data.get("uk") or data.get("owner_id", ""))
                    fl = data.get("file_list") or data.get("list", [])
                    if isinstance(fl, dict):
                        fl = fl.get("list", [])
                    result["file_list"] = fl
                    ok = _accept(result)
                    if ok:
                        return ok
                except json.JSONDecodeError:
                    pass

        # Pattern 4: Any large JSON object in <script> with shareid
        if not _is_valid_id(result.get("shareid")):
            for script_m in re.finditer(
                r'<script[^>]*>([^<]{200,})</script>', html, re.DOTALL
            ):
                content = script_m.group(1)
                for json_m in re.finditer(r'=\s*(\{.+?\})\s*;', content, re.DOTALL):
                    try:
                        obj = json.loads(json_m.group(1))
                        if isinstance(obj, dict) and (
                            "shareid" in obj or "share_id" in obj
                        ):
                            print(f"[TB]   found shareid in script JSON")
                            result["shareid"] = str(
                                obj.get("shareid") or obj.get("share_id", "")
                            )
                            result["uk"] = str(
                                obj.get("uk") or obj.get("owner_id", "")
                            )
                            fl = obj.get("file_list") or obj.get("list", [])
                            if isinstance(fl, dict):
                                fl = fl.get("list", [])
                            result["file_list"] = fl
                            ok = _accept(result)
                            if ok:
                                return ok
                    except (json.JSONDecodeError, ValueError):
                        continue

        # Pattern 5: Regex extraction (last resort).
        # TeraBox SPA shells always ship "shareid":0 / "uk":0 in their
        # bootstrapping state, so a match that is not a positive id means
        # "page not readable" — never a valid share.  Crucially, both ids must
        # come from the SAME object: current pages also carry unrelated
        # "uk":0 entries (logged-out user store), and pairing the real
        # shareid with such a placeholder is what produced the misleading
        # errno=105 on /share/list.
        if not _is_valid_id(result.get("shareid")):
            share_info: Optional[Dict[str, Any]] = None
            info_m = re.search(r'"shareInfo"\s*:\s*(\{)', html)
            if info_m:
                blob = _find_json_object(html, info_m.start(1))
                if blob:
                    try:
                        candidate = json.loads(blob)
                    except json.JSONDecodeError:
                        candidate = None
                    if (
                        isinstance(candidate, dict)
                        and _is_valid_id(candidate.get("shareid"))
                        and _is_valid_id(candidate.get("uk"))
                    ):
                        share_info = candidate

            if share_info:
                result["shareid"] = str(
                    share_info.get("shareid") or share_info.get("share_id") or ""
                )
                result["uk"] = str(
                    share_info.get("uk") or share_info.get("owner_id") or ""
                )
                result["sign"] = str(share_info.get("sign") or "")
                result["timestamp"] = str(share_info.get("timestamp") or "")
                result["file_list"] = result.get("file_list") or []
                print(
                    f"[TB]   regex fallback (shareInfo JSON): shareid="
                    f"{result['shareid']} uk={result['uk']}"
                )
                return _accept(result)

            pair = re.search(
                r'"shareid"\s*:\s*"?(\d+)"?\s*,\s*"uk"\s*:\s*"?(\d+)"?', html
            )
            if pair and _is_valid_id(pair.group(1)) and _is_valid_id(pair.group(2)):
                result["shareid"] = pair.group(1)
                result["uk"] = pair.group(2)
                result["file_list"] = result.get("file_list") or []
                print(
                    f"[TB]   regex fallback (paired ids): shareid={result['shareid']} "
                    f"uk={result['uk']}"
                )
                return _accept(result)

            print("[TB]   regex fallback → no real shareid+uk pair found")

        # Debug: log script tags
        scripts = re.findall(r'<script[^>]*>(.*?)</script>', html, re.DOTALL)
        print(
            f"[TB]   parse FAILED — {len(scripts)} scripts | "
            f"html[:200]={html[:200]!r}"
        )
        for i, s in enumerate(scripts[:5]):
            preview = s.strip()[:120].replace("\n", " ")
            print(f"[TB]     script[{i}] len={len(s)} {preview!r}")
        return None

    async def _fetch_js_token_from(self, base_url: str) -> None:
        """
        Fetch jsToken from a specific TeraBox domain (e.g. 1024terabox.com).
        Only updates jsToken (and bdstoken if found); does NOT change self.domain.
        """
        for path in ("main", "disk/home", ""):
            try:
                url = f"{base_url}/{path}" if path else base_url
                print(f"[TB] _fetch_js_token_from → GET {url}")
                async with self._session_for() as session:
                    # Override cookie domain for this request
                    custom_headers = {
                        "User-Agent": self.USER_AGENT,
                        "Cookie": f"lang=en; ndus={self.ndus_token}",
                        "Referer": base_url + "/",
                        "Accept-Encoding": "identity",
                    }
                    async with session.get(
                        url,
                        headers=custom_headers,
                        allow_redirects=True,
                        timeout=aiohttp.ClientTimeout(total=20),
                    ) as resp:
                        html = await resp.text(errors="replace")
                        print(f"[TB] _fetch_js_token_from ← HTTP {resp.status} | html_len={len(html)}")

                js_match = self._extract_js_token(html)
                if js_match:
                    self.js_token = js_match
                    print(f"[TB] _fetch_js_token_from → jsToken OK (from {path or 'root'})")

                bds_match = re.search(r'"bdstoken"\s*:\s*"([^"]+)"', html)
                if bds_match and not self.bds_token:
                    self.bds_token = bds_match.group(1)

                if self.js_token:
                    return  # Got what we need
            except Exception as e:
                print(f"[TB] _fetch_js_token_from error ({path}): {e}")

    # -------------------------------------------------------- short_url_list

    async def short_url_list(
        self, surl: str, remote_dir: str = "", page: int = 1,
        num: int = 100, share_host: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        List a single page of files in a TeraBox share.

        In the browser, JavaScript sets  TSID = decodeURIComponent(randsk)
        and then share/list is called with  sekey = <same decoded randsk>.
        The server checks that TSID cookie == sekey param.
        """
        base = f"https://{share_host}" if share_host else self.domain

        browser_ua = (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        )

        # Decode randsk → this becomes both the TSID cookie AND the sekey param
        decoded_randsk = urllib.parse.unquote(self._randsk) if self._randsk else ""

        # Build cookie string from ALL jar cookies, then OVERRIDE TSID
        cookie_map: Dict[str, str] = {}
        if self._share_jar:
            for c in self._share_jar:
                cookie_map[c.key] = c.value
        cookie_map.setdefault("lang", "en")
        cookie_map["ndus"] = self.ndus_token
        if decoded_randsk:
            # This is the critical step — TSID must equal decoded randsk
            cookie_map["TSID"] = decoded_randsk
        cookie_str = "; ".join(f"{k}={v}" for k, v in cookie_map.items())

        # Build candidate (domain, shorturl) pairs; try cached working pair first
        domains_to_try: List[str] = []
        for candidate in (
            self._share_domain,
            base,
            *getattr(self, "_scrape_seen_domains", []),
        ):
            if candidate and candidate not in domains_to_try:
                domains_to_try.append(candidate)

        surl_variants = _surl_variants(surl, prefer_no_prefix=True)
        surl_no_prefix = surl_variants[0] if surl_variants else surl

        candidates: List[Tuple[str, str]] = []
        if self._share_list_working:
            candidates.append(self._share_list_working)
        for try_base in domains_to_try:
            for try_surl in surl_variants:
                pair = (try_base, try_surl)
                if pair not in candidates:
                    candidates.append(pair)

        last_data: Optional[Dict[str, Any]] = None

        for try_base, try_surl in candidates:
            params: Dict[str, str] = {
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "shorturl": try_surl,
                "by": "name",
                "order": "asc",
                "num": str(num),
                "dir": remote_dir,
                "page": str(page),
            }
            if self.js_token:
                params["jsToken"] = self.js_token
            if not remote_dir:
                params["root"] = "1"
            if self._share_uk:
                params["uk"] = self._share_uk
            if self._share_id:
                params["shareid"] = self._share_id
            if self._share_sign:
                params["sign"] = self._share_sign
            if self._share_timestamp:
                params["timestamp"] = self._share_timestamp
            if decoded_randsk:
                params["sekey"] = decoded_randsk

            print(
                f"[TB] short_url_list → params: uk={params.get('uk','?')} "
                f"shareid={params.get('shareid','?')} sign={params.get('sign','?')[:8]}... "
                f"ts={params.get('timestamp','?')} sekey_len={len(decoded_randsk)} "
                f"surl={try_surl!r} dir={remote_dir!r} page={page} num={num} "
                f"| TSID=sekey={'match' if cookie_map.get('TSID') == decoded_randsk else 'MISMATCH!'}"
            )

            url = f"{try_base}/share/list?" + urllib.parse.urlencode(params)
            print(f"[TB] short_url_list → GET {try_base}/share/list (dir={remote_dir!r} page={page})")
            try:
                connector = aiohttp.TCPConnector(ssl=None)
                jar = self._share_jar or aiohttp.CookieJar(unsafe=True)
                async with aiohttp.ClientSession(
                    connector=connector,
                    cookie_jar=jar,
                ) as session:
                    async with session.get(
                        url,
                        headers={
                            "User-Agent": browser_ua,
                            "Accept-Encoding": "identity",
                            "Cookie": cookie_str,
                            "Referer": f"{try_base}/sharing/link?surl={surl_no_prefix}",
                        },
                        allow_redirects=True,
                        timeout=aiohttp.ClientTimeout(total=20),
                    ) as resp:
                        data = await resp.json(content_type=None)
                        last_data = data
                        errno = data.get("errno", -1)
                        file_count = len(data.get("list", []))
                        final = f"{resp.url.scheme}://{resp.url.host}"
                        print(
                            f"[TB] short_url_list ← HTTP {resp.status} | errno={errno} "
                            f"| files={file_count} | page={page} | has_more={data.get('has_more')} "
                            f"| final={final}"
                        )
                        if errno == 0:
                            self._share_list_working = (try_base, try_surl)
                            return data
                        print(f"[TB] short_url_list → errno={errno} body={data}")
            except Exception as e:
                print(f"[TB] short_url_list error ({try_base}, surl={try_surl!r}): {e}")

        print("[TB] short_url_list → all domain/surl candidates failed")
        return last_data

    async def short_url_list_all(
        self,
        surl: str,
        remote_dir: str = "",
        num: int = 100,
        share_host: Optional[str] = None,
        max_pages: int = 200,
    ) -> Optional[Dict[str, Any]]:
        """
        Paginate through ALL pages of ``/share/list`` for a share directory.

        Never stops early solely because ``len(page_items) < num`` when
        ``has_more`` is omitted — TeraBox can silently cap per-page items
        (e.g. to 17 or 20).  Terminates cleanly on an empty page, zero new
        deduplicated entries, or an explicit ``has_more == False``.
        """
        all_items: List[Dict[str, Any]] = []
        seen_keys: set[str] = set()
        last_resp: Optional[Dict[str, Any]] = None

        for page in range(1, max_pages + 1):
            resp = await self.short_url_list(
                surl,
                remote_dir=remote_dir,
                page=page,
                num=num,
                share_host=share_host,
            )
            if not resp or resp.get("errno", -1) != 0:
                if page == 1:
                    return resp
                break

            last_resp = resp
            page_items = resp.get("list") or resp.get("file_list") or []
            if not page_items:
                break

            new_count = 0
            for item in page_items:
                key = _entry_dedup_key(item)
                if key is not None:
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                all_items.append(item)
                new_count += 1

            # Guard against endpoints that ignore `page` and repeat page 1
            if new_count == 0:
                break

            if _parse_has_more(resp) is False:
                break

        if last_resp is None:
            return None
        return {**last_resp, "errno": 0, "list": all_items, "file_list": all_items}

    # -------------------------------------------------------- share_transfer

    # --- Layer 2: Client-type profiles for transfer requests ---
    _TRANSFER_PROFILES = [
        # (clienttype, user_agent, description)
        (
            "0",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36",
            "web_browser",
        ),
        (
            "12",
            "terabox;1.40.0.132;PC;PC-Windows;10.0.26100;WindowsTeraBox",
            "desktop_pc",
        ),
        (
            "5",
            "Mozilla/5.0 (Linux; Android 13; SM-S918B) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Mobile Safari/537.36",
            "mobile",
        ),
    ]

    # -------------------------------------------------------- _warmup_session

    async def _warmup_session(self, domain: str) -> None:
        """
        Layer 1: Visit the main page on *domain* to establish a natural
        browsing fingerprint before making a transfer request.

        This primes cookies (browserid, csrfToken, PANWEB, etc.) and makes
        the subsequent POST look like part of a real browsing session.
        """
        warmup_urls = [
            f"{domain}/main",
            f"{domain}/disk/home",
        ]
        for wu_url in warmup_urls:
            try:
                print(f"[TB] _warmup_session → GET {wu_url}")
                async with self._session_for() as session:
                    async with session.get(
                        wu_url,
                        headers={
                            "User-Agent": self.BROWSER_UA,
                            "Cookie": self._cookie_str,
                            "Referer": domain + "/",
                            "Accept-Encoding": "identity",
                        },
                        allow_redirects=True,
                        timeout=aiohttp.ClientTimeout(total=15),
                    ) as resp:
                        html = await resp.text(errors="replace")
                        print(
                            f"[TB] _warmup_session ← HTTP {resp.status} "
                            f"| len={len(html)} | final={resp.url.host}"
                        )
                        # Harvest fresh tokens from the warm-up page
                        js = self._extract_js_token(html)
                        if js:
                            self.js_token = js
                        bds_match = re.search(
                            r'"bdstoken"\s*:\s*"([^"]+)"', html
                        )
                        if bds_match:
                            self.bds_token = bds_match.group(1)
            except Exception as e:
                print(f"[TB] _warmup_session error ({wu_url}): {e}")

    # -------------------------------------------------------- share_transfer

    async def share_transfer(
        self,
        share_id: str,
        from_uk: str,
        fs_ids: List[int],
        dest_path: str = "/",
    ) -> Optional[Dict[str, Any]]:
        """
        Copy shared files into *your* TeraBox account at dest_path.

        Strategy: try the **share domain** first (where share cookies/session
        are valid), then the account domain, then any other domains seen
        during scraping.  Always merge share-session cookies into the request.
        """
        decoded_sekey = urllib.parse.unquote(self._randsk) if self._randsk else ""

        # Use only the currently verified logged-in domain (self.domain)
        domains_to_try: List[str] = [self.domain]

        print(f"[TB] share_transfer → domains_to_try: {domains_to_try}")

        for domain_idx, transfer_domain in enumerate(domains_to_try):
            for attempt in range(2):
                # Fetch jsToken/bdsToken for the TRANSFER domain specifically
                if transfer_domain != self.domain or not self.js_token or not self.bds_token or attempt > 0:
                    saved_domain = self.domain
                    self.domain = transfer_domain
                    await self.update_app_data()
                    transfer_js_token = self.js_token
                    transfer_bds_token = self.bds_token
                    self.domain = saved_domain
                else:
                    transfer_js_token = self.js_token
                    transfer_bds_token = self.bds_token

                # Generate a fresh logid for session tracking
                logid = self._generate_logid()

                params = urllib.parse.urlencode(
                    {
                        "app_id": "250528",
                        "web": "1",
                        "channel": "dubox",
                        "clienttype": "0",
                        "jsToken": transfer_js_token,
                        "shareid": share_id,
                        "from": from_uk,
                        "sekey": decoded_sekey,
                        "ondup": "newcopy",
                        "async": "1",
                        "bdstoken": transfer_bds_token,
                        "logid": logid,
                    }
                )
                url = f"{transfer_domain}/share/transfer?{params}"
                body = urllib.parse.urlencode(
                    {
                        "fsidlist": json.dumps(fs_ids),
                        "path": dest_path,
                    }
                )

                # Build cookie header: ALWAYS merge share-session jar cookies
                # so that browserid, csrfToken, PANWEB, etc. are present.
                cookie_parts: Dict[str, str] = {
                    "lang": "en",
                    "ndus": self.ndus_token,
                }
                if self._share_jar:
                    for c in self._share_jar:
                        cookie_parts[c.key] = c.value
                # Ensure ndus is never overwritten by share jar
                cookie_parts["ndus"] = self.ndus_token
                if decoded_sekey:
                    cookie_parts["TSID"] = decoded_sekey
                cookie_header = "; ".join(f"{k}={v}" for k, v in cookie_parts.items())

                headers = {
                    "User-Agent": self.BROWSER_UA,
                    "Cookie": cookie_header,
                    "Referer": transfer_domain + "/",
                    "Content-Type": "application/x-www-form-urlencoded",
                    "Accept-Encoding": "identity",
                    "Origin": transfer_domain,
                    "Accept": "application/json, text/plain, */*",
                }
                print(f"[TB] share_transfer → POST {transfer_domain}/share/transfer")
                print(f"[TB] share_transfer   domain={transfer_domain}  domain_idx={domain_idx}  attempt={attempt+1}")
                print(f"[TB] share_transfer   fs_ids={fs_ids}  dest={dest_path}  sekey_len={len(decoded_sekey)}")
                print(f"[TB] share_transfer   cookies={list(cookie_parts.keys())}")
                print(f"[TB] share_transfer   jsToken={'OK' if transfer_js_token else 'MISSING'}  bdstoken={'OK' if transfer_bds_token else 'MISSING'}  logid={logid[:12]}...")
                try:
                    connector = _default_connector()
                    async with aiohttp.ClientSession(connector=connector) as session:
                        async with session.post(
                            url,
                            data=body,
                            headers=headers,
                            timeout=aiohttp.ClientTimeout(total=60),
                        ) as resp:
                            result = await resp.json(content_type=None)
                            print(f"[TB] share_transfer ← HTTP {resp.status} | {result}")
                            errno = result.get("errno", -1)

                            if errno == 0 or errno == 12:
                                return result  # success or already-exists

                            if errno == 400810 and attempt == 0:
                                print("[TB] share_transfer: errno=400810 → refreshing tokens")
                                self.js_token = ""
                                self.bds_token = ""
                                continue

                            if errno == 400141:
                                print(f"[TB] share_transfer: errno=400141 'need verify' on {transfer_domain} (attempt {attempt+1})")
                                if domain_idx < len(domains_to_try) - 1:
                                    # Try next domain
                                    print(f"[TB] share_transfer: trying next domain...")
                                    break
                                # Last domain — return with split hint
                                if len(fs_ids) > 1:
                                    result["_retry_split"] = True
                                return result

                            if errno in (-6, -1) and domain_idx < len(domains_to_try) - 1:
                                print(f"[TB] share_transfer: errno={errno} on {transfer_domain} → trying next domain")
                                break  # break inner loop, try next domain

                            return result
                except Exception as e:
                    print(f"[TB] share_transfer error (attempt={attempt+1}): {e}")
                    if attempt == 1:
                        break  # try next domain
            else:
                # inner loop completed without break → got a result already
                continue
            # inner loop broke → try next domain
            continue
        return None

    # ------------------------------------------------- share_transfer_robust

    async def share_transfer_robust(
        self,
        share_id: str,
        from_uk: str,
        fs_ids: List[int],
        dest_path: str = "/",
        on_status: Any = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Robust wrapper around share_transfer that implements a multi-layer
        bypass strategy for errno=400141 ("verification required").

        Layers
        ------
        1. Session warm-up (prime cookies with a page visit)
        2. Desktop client impersonation (clienttype=12, then mobile=5)
        3. Exponential backoff with jitter between retries
        4. Multi-domain failover (account domain, share domain, fallbacks)
        5. Copy-then-delete fallback via filemanager endpoint
        6. Aggressive token re-authentication on every retry

        Parameters
        ----------
        on_status : callable(str), optional
            Async callback to report progress (e.g. update Telegram status msg).
        """
        decoded_sekey = urllib.parse.unquote(self._randsk) if self._randsk else ""

        # --- Build domain list (Layer 4: Multi-domain failover) ---
        domains_to_try: List[str] = []
        # Primary: currently verified logged-in domain
        domains_to_try.append(self.domain)
        # Share domain (where share page was scraped)
        if self._share_domain and self._share_domain not in domains_to_try:
            domains_to_try.append(self._share_domain)
        # Domains seen during scraping (redirect targets)
        for d in getattr(self, "_scrape_seen_domains", []):
            if d and d not in domains_to_try:
                domains_to_try.append(d)
        # Hardcoded fallbacks
        for fallback in ("https://www.terabox.com", "https://dm.terabox.com", "https://www.1024tera.com"):
            if fallback not in domains_to_try:
                domains_to_try.append(fallback)

        print(f"[TB] share_transfer_robust → domains_to_try: {domains_to_try}")
        print(f"[TB] share_transfer_robust → fs_ids={fs_ids} dest={dest_path}")

        last_result: Optional[Dict[str, Any]] = None
        global_attempt = 0  # tracks total attempts across all layers

        for domain_idx, transfer_domain in enumerate(domains_to_try):
            # --- Layer 1: Session warm-up ---
            if global_attempt > 0:
                # Only warm up on retries (first attempt uses existing session)
                if on_status:
                    await on_status(f"🔄 Memanaskan sesi untuk {transfer_domain.split('//')[1]}…")
                await self._warmup_session(transfer_domain)

            # --- Layer 2 & 3: Try multiple client profiles with backoff ---
            for profile_idx, (clienttype, ua, profile_desc) in enumerate(self._TRANSFER_PROFILES):
                global_attempt += 1

                # --- Layer 6: Aggressive token re-auth ---
                # Clear and re-fetch tokens for this specific domain
                if global_attempt > 1 or not self.js_token or not self.bds_token:
                    print(f"[TB] share_transfer_robust: refreshing tokens for {transfer_domain} (attempt #{global_attempt})")
                    self.js_token = ""
                    self.bds_token = ""
                    saved_domain = self.domain
                    self.domain = transfer_domain
                    await self.update_app_data()
                    transfer_js_token = self.js_token
                    transfer_bds_token = self.bds_token
                    self.domain = saved_domain
                else:
                    transfer_js_token = self.js_token
                    transfer_bds_token = self.bds_token

                # Generate a fresh logid
                logid = self._generate_logid()

                params = urllib.parse.urlencode(
                    {
                        "app_id": "250528",
                        "web": "1" if clienttype == "0" else "0",
                        "channel": "dubox",
                        "clienttype": clienttype,
                        "jsToken": transfer_js_token,
                        "shareid": share_id,
                        "from": from_uk,
                        "sekey": decoded_sekey,
                        "ondup": "newcopy",
                        "async": "2",  # Full async mode for better reliability
                        "bdstoken": transfer_bds_token,
                        "logid": logid,
                    }
                )
                url = f"{transfer_domain}/share/transfer?{params}"
                body = urllib.parse.urlencode(
                    {
                        "fsidlist": json.dumps(fs_ids),
                        "path": dest_path,
                    }
                )

                # Build cookie header with share-session cookies
                cookie_parts: Dict[str, str] = {
                    "lang": "en",
                    "ndus": self.ndus_token,
                }
                if self._share_jar:
                    for c in self._share_jar:
                        cookie_parts[c.key] = c.value
                cookie_parts["ndus"] = self.ndus_token
                if decoded_sekey:
                    cookie_parts["TSID"] = decoded_sekey
                cookie_header = "; ".join(f"{k}={v}" for k, v in cookie_parts.items())

                headers = {
                    "User-Agent": ua,
                    "Cookie": cookie_header,
                    "Referer": transfer_domain + "/",
                    "Content-Type": "application/x-www-form-urlencoded",
                    "Accept-Encoding": "identity",
                    "Origin": transfer_domain,
                    "Accept": "application/json, text/plain, */*",
                }

                print(
                    f"[TB] share_transfer_robust → POST {transfer_domain}/share/transfer"
                    f"  [#{global_attempt} domain={domain_idx} profile={profile_desc}]"
                )
                print(
                    f"[TB]   clienttype={clienttype}  fs_ids={fs_ids}  dest={dest_path}"
                    f"  sekey_len={len(decoded_sekey)}"
                )
                print(
                    f"[TB]   cookies={list(cookie_parts.keys())}"
                    f"  jsToken={'OK' if transfer_js_token else 'MISSING'}"
                    f"  bdstoken={'OK' if transfer_bds_token else 'MISSING'}"
                )

                try:
                    connector = _default_connector()
                    async with aiohttp.ClientSession(connector=connector) as session:
                        async with session.post(
                            url,
                            data=body,
                            headers=headers,
                            timeout=aiohttp.ClientTimeout(total=60),
                        ) as resp:
                            result = await resp.json(content_type=None)
                            print(f"[TB] share_transfer_robust ← HTTP {resp.status} | {result}")
                            errno = result.get("errno", -1)

                            if errno == 0 or errno == 12:
                                print(f"[TB] share_transfer_robust: SUCCESS on attempt #{global_attempt} ({profile_desc}@{transfer_domain})")
                                return result

                            last_result = result

                            if errno == 400810:
                                # Token issue — will be refreshed on next iteration
                                print(f"[TB] share_transfer_robust: errno=400810 → will refresh tokens")
                                continue

                            if errno == 400141:
                                print(
                                    f"[TB] share_transfer_robust: errno=400141 on "
                                    f"{profile_desc}@{transfer_domain} (attempt #{global_attempt})"
                                )
                                # --- Layer 3: Exponential backoff with jitter ---
                                # Don't backoff if we're about to try a new profile/domain
                                if profile_idx < len(self._TRANSFER_PROFILES) - 1:
                                    # Quick pause before trying next client profile
                                    wait = 3 + random.uniform(0, 3)
                                    print(f"[TB] share_transfer_robust: quick pause {wait:.1f}s before next profile")
                                    if on_status:
                                        await on_status(f"⏳ Menunggu {wait:.0f}s sebelum cuba semula…")
                                    await asyncio.sleep(wait)
                                    continue
                                elif domain_idx < len(domains_to_try) - 1:
                                    # Longer pause before trying next domain
                                    base_wait = 5 * (2 ** min(domain_idx, 3))
                                    wait = base_wait + random.uniform(0, base_wait * 0.5)
                                    print(f"[TB] share_transfer_robust: domain backoff {wait:.1f}s before next domain")
                                    if on_status:
                                        await on_status(f"⏳ Menunggu {wait:.0f}s sebelum cuba domain lain…")
                                    await asyncio.sleep(wait)
                                    break  # break profile loop, try next domain
                                else:
                                    # Last domain, last profile — add split hint
                                    if len(fs_ids) > 1:
                                        result["_retry_split"] = True
                                    return result

                            if errno in (-6, -1):
                                if domain_idx < len(domains_to_try) - 1:
                                    print(f"[TB] share_transfer_robust: errno={errno} → trying next domain")
                                    break  # try next domain
                                return result

                            # Unknown errno — return immediately
                            return result

                except Exception as e:
                    print(f"[TB] share_transfer_robust error (attempt #{global_attempt}): {e}")
                    last_result = {"errno": -1, "errmsg": str(e)}
                    if profile_idx < len(self._TRANSFER_PROFILES) - 1:
                        await asyncio.sleep(2)
                        continue
                    if domain_idx < len(domains_to_try) - 1:
                        break  # try next domain

            else:
                # Profile loop completed without break — all profiles tried
                # for this domain; move to next domain automatically
                continue
            # Profile loop broke — move to next domain
            continue

        # All domains and profiles exhausted
        print(f"[TB] share_transfer_robust: ALL {global_attempt} attempts FAILED")
        return last_result

    # -------------------------------------------------------- query_share_task

    async def query_share_task(self, task_id: str) -> Optional[Dict[str, Any]]:
        """
        Poll the status of an async share_transfer task.

        Returns the raw JSON.  Typical fields:
          - ``status``: 0 = pending, 1 = running, 2 = completed, 3 = failed
          - ``errno``: 0 on success
          - ``progress``: percentage (0-100) for some tasks
        """
        if not self.js_token or not self.bds_token:
            await self.update_app_data()

        params = urllib.parse.urlencode(
            {
                "taskid": task_id,
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "jsToken": self.js_token,
                "bdstoken": self.bds_token,
            }
        )
        url = f"{self.domain}/share/taskquery?{params}"
        print(f"[TB] query_share_task → GET {url}")
        try:
            async with self._session_for() as session:
                async with session.get(
                    url, timeout=aiohttp.ClientTimeout(total=15)
                ) as resp:
                    data = await resp.json(content_type=None)
                    print(f"[TB] query_share_task ← HTTP {resp.status} | {data}")
                    return data
        except Exception as e:
            print(f"[TB] query_share_task error: {e}")
            return None

    # --------------------------------------------------------------- create_dir

    async def create_dir(self, remote_dir: str) -> Optional[Dict[str, Any]]:
        """
        Create a directory in your TeraBox account.
        Mirrors TeraBoxApp#createDir (lines 1698–1729 of api.js).
        """
        body = urllib.parse.urlencode(
            {
                "path": remote_dir,
                "isdir": "1",
                "block_list": "[]",
            }
        )

        for attempt in range(2):
            if not self.js_token or not self.bds_token or attempt > 0:
                await self.update_app_data()

            params = urllib.parse.urlencode(
                {
                    "a": "commit",
                    "app_id": "250528",
                    "web": "1",
                    "channel": "dubox",
                    "clienttype": "0",
                    "jsToken": self.js_token,
                    "bdstoken": self.bds_token,
                }
            )
            url = f"{self.domain}/api/create?{params}"
            print(f"[TB] create_dir → POST {url}  (path={remote_dir})")
            try:
                async with self._session_for() as session:
                    async with session.post(
                        url,
                        data=body,
                        headers={"Content-Type": "application/x-www-form-urlencoded"},
                        timeout=aiohttp.ClientTimeout(total=20),
                    ) as resp:
                        data = await resp.json(content_type=None)
                        print(f"[TB] create_dir ← HTTP {resp.status} | {data}")
                        if data.get("errno") == -6 and attempt == 0:
                            print("[TB] create_dir: errno=-6, re-checking login/domain and retrying once")
                            await self.check_login()
                            continue
                        return data
            except Exception as e:
                print(f"[TB] create_dir error (attempt={attempt+1}): {e}")
                if attempt == 1:
                    return None

        return None

    # -------------------------------------------------------------- get_remote_dir

    async def get_remote_dir(
        self, remote_dir: str, page: int = 1, num: int = 100
    ) -> Optional[Dict[str, Any]]:
        """
        List a single page of files inside one of your own TeraBox directories.
        Mirrors TeraBoxApp#getRemoteDir (lines 1230–1263 of api.js).
        """
        body = urllib.parse.urlencode(
            {
                "order": "name",
                "desc": "0",
                "dir": remote_dir,
                "num": str(num),
                "page": str(page),
                "showempty": "0",
                "thumb": "1",
            }
        )

        for attempt in range(2):
            if not self.js_token or not self.bds_token or attempt > 0:
                await self.update_app_data()

            params = urllib.parse.urlencode(
                {
                    "app_id": "250528",
                    "web": "1",
                    "channel": "dubox",
                    "clienttype": "0",
                    "jsToken": self.js_token,
                    "bdstoken": self.bds_token,
                }
            )
            url = f"{self.domain}/api/list?{params}"
            print(f"[TB] get_remote_dir → POST {url}  (dir={remote_dir} page={page} num={num})")
            try:
                async with self._session_for() as session:
                    async with session.post(
                        url,
                        data=body,
                        headers={"Content-Type": "application/x-www-form-urlencoded"},
                        timeout=aiohttp.ClientTimeout(total=20),
                    ) as resp:
                        data = await resp.json(content_type=None)
                        errno = data.get("errno", -1)
                        file_count = len(data.get("list", []))
                        print(
                            f"[TB] get_remote_dir ← HTTP {resp.status} | errno={errno} "
                            f"| files={file_count} | page={page} | num={num} "
                            f"| has_more={data.get('has_more')}"
                        )
                        if errno in (-6, 400810) and attempt == 0:
                            print(f"[TB] get_remote_dir: errno={errno}, refreshing tokens and retrying once")
                            self.js_token = ""
                            self.bds_token = ""
                            continue
                        return data
            except Exception as e:
                print(f"[TB] get_remote_dir error (attempt={attempt+1}): {e}")
                if attempt == 1:
                    return None
        return None

    async def get_remote_dir_all(
        self, remote_dir: str, num: int = 100, max_pages: int = 500
    ) -> Optional[Dict[str, Any]]:
        """
        List ALL entries inside one of your own TeraBox directories across all pages.

        TeraBox ``/api/list`` frequently omits ``has_more`` and may silently cap
        the per-page count below ``num``.  This method keeps fetching subsequent
        pages until an empty list, zero new deduplicated entries, or an explicit
        ``has_more == False`` is returned.
        """
        all_entries: List[Dict[str, Any]] = []
        seen_keys: set[str] = set()
        last_resp: Optional[Dict[str, Any]] = None

        for page in range(1, max_pages + 1):
            result = await self.get_remote_dir(remote_dir, page=page, num=num)
            if not result or result.get("errno", -1) != 0:
                if page == 1:
                    return result
                break

            last_resp = result
            entries = result.get("list") or []
            if not entries:
                break

            new_count = 0
            for entry in entries:
                key = _entry_dedup_key(entry)
                if key is not None:
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                all_entries.append(entry)
                new_count += 1

            # Guard against endpoints that ignore `page` and repeat page 1
            if new_count == 0:
                break

            if _parse_has_more(result) is False:
                break

        if last_resp is None:
            return None
        return {**last_resp, "errno": 0, "list": all_entries}

    # ----------------------------------------------------------- get_home_info

    async def get_home_info(self) -> Optional[Dict[str, Any]]:
        """
        Fetch sign data needed for download link generation.
        Mirrors TeraBoxApp#getHomeInfo (lines 2223–2248 of api.js).
        """
        if not self.js_token or not self.bds_token:
            await self.update_app_data()

        params = urllib.parse.urlencode(
            {
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "jsToken": self.js_token,
                "bdstoken": self.bds_token,
                "logid": self.logid,
            }
        )
        url = f"{self.domain}/api/home/info?{params}"
        print(f"[TB] get_home_info → GET {url}")
        try:
            async with self._session_for() as session:
                async with session.get(
                    url, timeout=aiohttp.ClientTimeout(total=15)
                ) as resp:
                    data = await resp.json(content_type=None)
                    # sign data may be nested inside "data"
                    inner = data.get("data", data) if isinstance(data.get("data"), dict) else data
                    s1 = inner.get("sign1", "")
                    s3 = inner.get("sign3", "")
                    ts = inner.get("timestamp", "")
                    print(
                        f"[TB] get_home_info ← HTTP {resp.status} | errno={data.get('errno')}"
                        f" | sign1={s1[:8] if s1 else 'EMPTY'}..."
                        f" | sign3={s3[:8] if s3 else 'EMPTY'}..."
                        f" | timestamp={ts}"
                    )
                    return data
        except Exception as e:
            print(f"[TB] get_home_info error: {e}")
            return None

    # --------------------------------------------------------- sign_download

    @staticmethod
    def sign_download(s1: str, s2: str) -> str:
        """
        RC4-like signing algorithm.
        Python port of TeraBoxApp.signDownload (lines 108–141 of api.js).

        Parameters
        ----------
        s1 : str   Input data string (sign1 from home/info).
        s2 : str   Key string (sign3 from home/info).

        Returns
        -------
        str        Base64-encoded signed bytes.
        """
        # Key-scheduling algorithm (KSA)
        d = bytearray(range(256))
        b = bytearray(ord(s2[i % len(s2)]) for i in range(256))

        j = 0
        for i in range(256):
            j = (j + d[i] + b[i]) % 256
            d[i], d[j] = d[j], d[i]

        # Pseudo-random generation algorithm (PRGA) XOR with s1
        f = bytearray()
        k = 0
        ll = 0
        for i in range(len(s1)):
            ll = (ll + 1) % 256
            k = (k + d[ll]) % 256
            d[ll], d[k] = d[k], d[ll]
            f.append(ord(s1[i]) ^ d[(d[ll] + d[k]) % 256])

        return base64.b64encode(bytes(f)).decode()

    # -------------------------------------------------------------- download

    async def download(self, fs_ids: List[int]) -> Optional[Dict[str, Any]]:
        """
        Get direct download links (dlink) for a list of your own fs_ids.
        Mirrors TeraBoxApp#download (lines 2258–2297 of api.js).
        """
        home_info = await self.get_home_info()
        if not home_info:
            return None

        # sign data may be at top level or nested inside "data"
        hi = home_info.get("data", home_info) if isinstance(home_info.get("data"), dict) else home_info
        sign1 = hi.get("sign1", "")
        sign3 = hi.get("sign3", "")
        timestamp = hi.get("timestamp", "")

        if not sign1 or not sign3:
            print(f"[TB] download: home/info missing sign data (sign1={sign1!r}, sign3={sign3!r})")
            print(f"[TB] download: full home_info response: {home_info}")
            return {"errno": -1, "errmsg": "home/info returned no sign data", "dlink": []}

        # JS sign2 function: s(j=sign3, r=sign1) where j=KEY, r=DATA
        # sign_download(s1=data, s2=key) → s1=sign1, s2=sign3
        sign_b = self.sign_download(sign1, sign3)

        params = urllib.parse.urlencode(
            {
                "app_id": "250528",
                "web": "1",
                "channel": "dubox",
                "clienttype": "0",
                "jsToken": self.js_token,
                "bdstoken": self.bds_token,
            }
        )
        url = f"{self.domain}/api/download?{params}"
        body = urllib.parse.urlencode(
            {
                "fidlist": json.dumps(fs_ids),
                "type": "dlink",
                "vip": "2",
                "sign": sign_b,
                "timestamp": str(timestamp),
                "need_speed": "1",
            }
        )
        print(f"[TB] download → POST {url}  (fs_ids={fs_ids})")
        try:
            async with self._session_for() as session:
                async with session.post(
                    url,
                    data=body,
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                    timeout=aiohttp.ClientTimeout(total=20),
                ) as resp:
                    data = await resp.json(content_type=None)
                    dlinks = data.get("dlink", data.get("info", []))
                    link_count = len(dlinks) if isinstance(dlinks, list) else 0
                    print(f"[TB] download ← HTTP {resp.status} | errno={data.get('errno')} | dlinks={link_count}")
                    if data.get("errno", -1) != 0:
                        print(f"[TB] download full response: {data}")
                    return data
        except Exception as e:
            print(f"[TB] download error: {e}")
            return None

    # -------------------------------------------------------------- filemanager

    async def filemanager(
        self, operation: str, fm_params: List[Any]
    ) -> Optional[Dict[str, Any]]:
        """
        Perform a file-manager operation (e.g. delete) on your account.
        Mirrors TeraBoxApp#filemanager (lines 1824–1884 of api.js).

        Examples
        --------
        Delete a folder::

            await client.filemanager("delete", ["/terabox_temp_abc123"])
        """
        for fm_attempt in range(2):
            if not self.js_token or not self.bds_token or fm_attempt > 0:
                await self.update_app_data()

            logid = self._generate_logid()
            params = urllib.parse.urlencode(
                {
                    "app_id": "250528",
                    "web": "1",
                    "channel": "dubox",
                    "clienttype": "0",
                    "opera": operation,
                    "jsToken": self.js_token,
                    "bdstoken": self.bds_token,
                    "logid": logid,
                }
            )
            url = f"{self.domain}/api/filemanager?{params}"
            body = urllib.parse.urlencode({"filelist": json.dumps(fm_params)})
            print(f"[TB] filemanager → POST {url}  (opera={operation}, params={fm_params}, attempt={fm_attempt+1})")
            try:
                async with self._session_for() as session:
                    async with session.post(
                        url,
                        data=body,
                        headers={"Content-Type": "application/x-www-form-urlencoded"},
                        timeout=aiohttp.ClientTimeout(total=20),
                    ) as resp:
                        data = await resp.json(content_type=None)
                        print(f"[TB] filemanager ← HTTP {resp.status} | {data}")
                        errno = data.get("errno", -1)
                        if errno in (450016, -6) and fm_attempt == 0:
                            print(f"[TB] filemanager: errno={errno} → refreshing tokens and retrying")
                            self.js_token = ""
                            self.bds_token = ""
                            continue
                        return data
            except Exception as e:
                print(f"[TB] filemanager error (attempt={fm_attempt+1}): {e}")
                if fm_attempt == 1:
                    return None
        return None

    # -------------------------------------------------- download_file_stream

    async def download_file_stream(
        self, dlink: str, chunk_size: int = 2 * 1024 * 1024
    ):
        """
        Async generator that yields raw bytes chunks from a TeraBox dlink URL.

        Default chunk_size is 2 MB — large reads reduce per-chunk overhead
        and saturate fast (premium) connections better.

        Usage::

            async for chunk in client.download_file_stream(dlink):
                process(chunk)
        """
        headers = {
            "User-Agent": self.USER_AGENT,
            "Cookie": self._cookie_str,
            "Referer": self.domain + "/",
            "Accept-Encoding": "identity",  # raw bytes, no gzip
        }
        async with self._session_for() as session:
            async with session.get(
                dlink,
                headers=headers,
                allow_redirects=True,
                timeout=aiohttp.ClientTimeout(total=None, connect=30, sock_read=120),
            ) as resp:
                resp.raise_for_status()
                async for chunk in resp.content.iter_chunked(chunk_size):
                    if chunk:
                        yield chunk
