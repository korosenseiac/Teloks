#!/bin/bash

# =============================================================================
# Telegram Forwarder Bot - Update Script
# =============================================================================
# Pulls the latest version from GitHub and restarts the bot
# Usage: sudo bash update-bot.sh
# =============================================================================

set -e

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

BOT_DIR="/opt/telegram-forwarder-bot"
SERVICE_NAME="telegram-forwarder"
REPO_URL="https://github.com/korosenseiac/Teloks.git"
BACKUP_DIR="${BACKUP_DIR:-/opt/telegram-forwarder-bot-backup-$(date +%Y%m%d_%H%M%S)}"

# Is Chromium usable as the bot user? ($1 = bot user, default botuser)
#
# This is a real headless launch. Neither `ls chromium-*` nor Playwright's
# executable_path is enough: the former passes on a stale build from an older
# Playwright, the latter names full Chromium while headless runs use the separate
# chromium_headless_shell build. Launching covers both, plus the system libraries
# and the cache path itself.
browser_ready() {
    local cache_dir="${BROWSER_CACHE:-${PLAYWRIGHT_BROWSERS_PATH:-$BOT_DIR/ms-playwright}}"
    sudo -H -u "${1:-botuser}" env PLAYWRIGHT_BROWSERS_PATH="$cache_dir" \
        "$BOT_DIR/venv/bin/python" -c 'from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    p.chromium.launch(headless=True).close()' 2>/dev/null
}

active_chromium_revisions() {
    "$BOT_DIR/venv/bin/python" -c '
import json, pathlib, re
import playwright
revs = set()
bj = pathlib.Path(playwright.__file__).resolve().parent / "driver" / "package" / "browsers.json"
if bj.is_file():
    try:
        for b in json.loads(bj.read_text(encoding="utf-8")).get("browsers", []):
            if b.get("name") in ("chromium", "chromium-headless-shell") and b.get("revision"):
                revs.add(str(b["revision"]))
    except Exception:
        pass
if not revs:
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        m = re.search(r"chromium(?:_headless_shell)?-(\d+)", p.chromium.executable_path or "")
        if m:
            revs.add(m.group(1))
print(" ".join(sorted(revs)))
' 2>/dev/null || true
}

prune_stale_chromium_builds() {
    local cache_dir="$1"
    [ -n "$cache_dir" ] && [ -d "$cache_dir" ] || return 0
    local active_revs
    active_revs="$(active_chromium_revisions)"
    [ -n "$active_revs" ] || return 0
    local build base rev keep active
    for build in "$cache_dir"/chromium-* "$cache_dir"/chromium_headless_shell-*; do
        [ -d "$build" ] || continue
        base="$(basename "$build")"
        rev="${base#chromium_headless_shell-}"
        rev="${rev#chromium-}"
        case "$rev" in
            ""|*[!0-9]*) continue ;;
        esac
        keep=0
        for active in $active_revs; do
            if [ "$rev" = "$active" ]; then
                keep=1
                break
            fi
        done
        if [ "$keep" = "0" ]; then
            echo "Pruning stale Chromium build: $base"
            rm -rf "$build" || true
        fi
    done
}

# Make the SERVICE able to see that browser. The unit is hardened with
# ProtectHome=true, which empties /home for the bot, while Playwright defaults to
# $HOME/.cache/ms-playwright - so a browser in the bot user's home can never be
# used and the bot reports "Chromium is not downloaded" forever. A drop-in is used
# instead of editing the unit, so it survives future rewrites of the unit file.
ensure_service_browser_path() {
    [ -f "/etc/systemd/system/$SERVICE_NAME.service" ] || return 0
    if systemctl show -p Environment "$SERVICE_NAME" 2>/dev/null \
        | grep -qF "PLAYWRIGHT_BROWSERS_PATH=$BROWSER_CACHE" \
      || grep -qF "PLAYWRIGHT_BROWSERS_PATH=$BROWSER_CACHE" \
           "/etc/systemd/system/$SERVICE_NAME.service.d/browser-cache.conf" 2>/dev/null; then
        return 0
    fi
    echo "Pointing the service at $BROWSER_CACHE (it cannot see /home)..."
    mkdir -p "/etc/systemd/system/$SERVICE_NAME.service.d" || return 0
    printf '[Service]\n# Written by the updater: ProtectHome=true hides /home from the service,\n# so the Chromium cache must live where the service can read it.\nEnvironment=PLAYWRIGHT_BROWSERS_PATH=%s\n' \
        "$BROWSER_CACHE" > "/etc/systemd/system/$SERVICE_NAME.service.d/browser-cache.conf" || return 0
    systemctl daemon-reload || true
    echo "Service environment updated (the restart below applies it)."
}

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}  Telegram Forwarder Bot - Updater${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""

if [ "$EUID" -ne 0 ]; then
    echo -e "${RED}Error: Please run as root (use sudo)${NC}"
    exit 1
fi

if [ "${SKIP_BACKUP_AND_PULL:-0}" != "1" ]; then
    # Step 1: Create backup
    echo -e "${BLUE}[1/5] Creating backup...${NC}"
    mkdir -p "$BACKUP_DIR"
    cp -r "$BOT_DIR"/* "$BACKUP_DIR"/ 2>/dev/null || true
    echo -e "${GREEN}[✓]${NC} Backup created at $BACKUP_DIR"

    # Step 2: Stop bot
    echo -e "${BLUE}[2/5] Stopping bot...${NC}"
    systemctl stop "$SERVICE_NAME"
    echo -e "${GREEN}[✓]${NC} Bot stopped"

    # Step 3: Pull latest code from GitHub
    echo -e "${BLUE}[3/5] Pulling latest code from GitHub...${NC}"
    cd "$BOT_DIR"

    # Initialize git if not already a repo
    if [ ! -d "$BOT_DIR/.git" ]; then
        sudo -u botuser git init
        sudo -u botuser git remote add origin "$REPO_URL"
    fi

    # Fetch and reset to latest
    chown -R botuser:botuser "$BOT_DIR/.git"
    sudo -u botuser git fetch origin
    sudo -u botuser git reset --hard origin/main 2>/dev/null || sudo -u botuser git reset --hard origin/master

    # Restore .env and session files from backup
    cp "$BACKUP_DIR/.env" "$BOT_DIR/.env" 2>/dev/null || true
    cp "$BACKUP_DIR"/*.session "$BOT_DIR"/ 2>/dev/null || true
    cp -r "$BACKUP_DIR/sessions" "$BOT_DIR"/ 2>/dev/null || true

    chown -R botuser:botuser "$BOT_DIR"
    echo -e "${GREEN}[✓]${NC} Code updated to latest version"
fi

# Step 4: Update dependencies
echo -e "${BLUE}[4/5] Updating dependencies...${NC}"

# Ensure system dependencies for RAR extraction and video thumbnails
apt-get install -y unrar ffmpeg aria2 >/dev/null 2>&1 || true

cd $BOT_DIR
sudo -u botuser $BOT_DIR/venv/bin/pip install -r requirements.txt --upgrade
echo -e "${GREEN}[✓]${NC} Dependencies updated"

# Step 4.6: Optional headless browser for JS-only player pages
# (see app/hls/browser.py). Idempotent and never fatal: the HLS pipeline works
# without it. Set SKIP_BROWSER=1 to skip the ~170 MB download.
if [ "${SKIP_BROWSER:-0}" != "1" ] && $BOT_DIR/venv/bin/python -c "import playwright" 2>/dev/null; then
    BROWSER_CACHE="${PLAYWRIGHT_BROWSERS_PATH:-$BOT_DIR/ms-playwright}"
    mkdir -p "$BROWSER_CACHE"
    chown -R botuser:botuser "$BROWSER_CACHE"
    ensure_service_browser_path
    if browser_ready botuser; then
        echo -e "${GREEN}[✓]${NC} Headless browser already installed"
        prune_stale_chromium_builds "$BROWSER_CACHE"
    else
        echo "Installing headless Chromium (~170 MB) for JS-only player pages..."
        # Libraries first (as root), then the browser into the BOT user's cache.
        # -H and an explicit PLAYWRIGHT_BROWSERS_PATH matter: plain "sudo -u"
        # keeps the invoking user's HOME, which would put Chromium in the wrong
        # cache while the bot reports "Chromium is not downloaded".
        $BOT_DIR/venv/bin/python -m playwright install-deps chromium \
            || echo -e "${YELLOW}[!]${NC} install-deps failed - continuing"
        sudo -H -u botuser env PLAYWRIGHT_BROWSERS_PATH="$BROWSER_CACHE" \
            $BOT_DIR/venv/bin/python -m playwright install chromium \
            || echo -e "${YELLOW}[!]${NC} Chromium install failed (disk/RAM?) - continuing without it; retry later with: bot browser"
        if browser_ready botuser; then
            prune_stale_chromium_builds "$BROWSER_CACHE"
        fi
    fi
fi

# Step 4.5: Update management script
echo -e "${BLUE}[4.5/5] Updating management script...${NC}"
cat > /usr/local/bin/bot << 'EOF'
#!/bin/bash

SERVICE_NAME="telegram-forwarder"
BOT_DIR="/opt/telegram-forwarder-bot"

# Is Chromium usable? A real headless launch, because neither `ls chromium-*` (a
# stale build passes) nor executable_path (full Chromium, while headless uses
# chromium_headless_shell) proves the bot can start anything.
browser_ready() {
    local cache_dir="${BROWSER_CACHE:-${PLAYWRIGHT_BROWSERS_PATH:-$BOT_DIR/ms-playwright}}"
    sudo -H -u botuser env PLAYWRIGHT_BROWSERS_PATH="$cache_dir" \
        "$BOT_DIR/venv/bin/python" -c 'from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    p.chromium.launch(headless=True).close()' 2>/dev/null
}

active_chromium_revisions() {
    "$BOT_DIR/venv/bin/python" -c '
import json, pathlib, re
import playwright
revs = set()
bj = pathlib.Path(playwright.__file__).resolve().parent / "driver" / "package" / "browsers.json"
if bj.is_file():
    try:
        for b in json.loads(bj.read_text(encoding="utf-8")).get("browsers", []):
            if b.get("name") in ("chromium", "chromium-headless-shell") and b.get("revision"):
                revs.add(str(b["revision"]))
    except Exception:
        pass
if not revs:
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        m = re.search(r"chromium(?:_headless_shell)?-(\d+)", p.chromium.executable_path or "")
        if m:
            revs.add(m.group(1))
print(" ".join(sorted(revs)))
' 2>/dev/null || true
}

prune_stale_chromium_builds() {
    local cache_dir="$1"
    [ -n "$cache_dir" ] && [ -d "$cache_dir" ] || return 0
    local active_revs
    active_revs="$(active_chromium_revisions)"
    [ -n "$active_revs" ] || return 0
    local build base rev keep active
    for build in "$cache_dir"/chromium-* "$cache_dir"/chromium_headless_shell-*; do
        [ -d "$build" ] || continue
        base="$(basename "$build")"
        rev="${base#chromium_headless_shell-}"
        rev="${rev#chromium-}"
        case "$rev" in
            ""|*[!0-9]*) continue ;;
        esac
        keep=0
        for active in $active_revs; do
            if [ "$rev" = "$active" ]; then
                keep=1
                break
            fi
        done
        if [ "$keep" = "0" ]; then
            echo "Pruning stale Chromium build: $base"
            sudo rm -rf "$build" || true
        fi
    done
}

# The unit is hardened with ProtectHome=true, which empties /home for the bot and
# makes a browser under /home unusable (Playwright defaults to
# $HOME/.cache/ms-playwright). A drop-in, so it survives unit rewrites.
ensure_service_browser_path() {
    local cache_dir="${BROWSER_CACHE:-${PLAYWRIGHT_BROWSERS_PATH:-$BOT_DIR/ms-playwright}}"
    [ -f "/etc/systemd/system/$SERVICE_NAME.service" ] || return 0
    if systemctl show -p Environment "$SERVICE_NAME" 2>/dev/null \
        | grep -qF "PLAYWRIGHT_BROWSERS_PATH=$cache_dir" \
      || grep -qF "PLAYWRIGHT_BROWSERS_PATH=$cache_dir" \
           "/etc/systemd/system/$SERVICE_NAME.service.d/browser-cache.conf" 2>/dev/null; then
        return 0
    fi
    echo "Pointing the service at $cache_dir (it cannot see /home)..."
    sudo mkdir -p "/etc/systemd/system/$SERVICE_NAME.service.d" || return 0
    printf '[Service]\n# Written by the updater: ProtectHome=true hides /home from the service,\n# so the Chromium cache must live where the service can read it.\nEnvironment=PLAYWRIGHT_BROWSERS_PATH=%s\n' \
        "$cache_dir" \
        | sudo tee "/etc/systemd/system/$SERVICE_NAME.service.d/browser-cache.conf" >/dev/null || return 0
    sudo systemctl daemon-reload || true
}

case "$1" in
    start)
        sudo systemctl start $SERVICE_NAME
        echo "Bot started"
        ;;
    stop)
        sudo systemctl stop $SERVICE_NAME
        echo "Bot stopped"
        ;;
    restart)
        sudo systemctl restart $SERVICE_NAME
        echo "Bot restarted"
        ;;
    status)
        sudo systemctl status $SERVICE_NAME
        ;;
    logs)
        sudo journalctl -u $SERVICE_NAME -f --no-pager
        ;;
    logs-tail)
        sudo journalctl -u $SERVICE_NAME -n ${2:-100} --no-pager
        ;;
    edit-env)
        sudo nano $BOT_DIR/.env
        ;;
    edit-proxy)
        sudo nano $BOT_DIR/proxy.txt
        ;;
    update)
        echo "========================================="
        echo "  Updating Bot from GitHub..."
        echo "========================================="
        echo ""
        echo "[1/5] Stopping bot..."
        sudo systemctl stop $SERVICE_NAME
        echo "Bot stopped."
        echo ""
        echo "[2/5] Creating backup..."
        BACKUP_DIR="/opt/telegram-forwarder-bot-backup-$(date +%Y%m%d_%H%M%S)"
        sudo mkdir -p $BACKUP_DIR
        sudo cp -r $BOT_DIR/* $BACKUP_DIR/ 2>/dev/null || true
        echo "Backup saved at: $BACKUP_DIR"
        echo ""
        echo "[3/5] Pulling latest code from GitHub..."
        cd $BOT_DIR
        # Initialize git if not already a repo
        if [ ! -d "$BOT_DIR/.git" ]; then
            sudo -u botuser git init
            sudo -u botuser git remote add origin https://github.com/korosenseiac/Teloks.git
        fi
        # Stash any local changes, pull latest, then restore .env and sessions
        sudo chown -R botuser:botuser $BOT_DIR/.git
        sudo -u botuser git fetch origin
        sudo -u botuser git reset --hard origin/main 2>/dev/null || sudo -u botuser git reset --hard origin/master
        # Restore preserved files from backup
        sudo cp $BACKUP_DIR/.env $BOT_DIR/.env 2>/dev/null || true
        sudo cp $BACKUP_DIR/*.session $BOT_DIR/ 2>/dev/null || true
        sudo cp -r $BACKUP_DIR/sessions $BOT_DIR/ 2>/dev/null || true
        sudo chown -R botuser:botuser $BOT_DIR
        echo "Code updated to latest version."
        echo ""
        if [ -f "$BOT_DIR/deploy/update-bot.sh" ]; then
            sudo SKIP_BACKUP_AND_PULL=1 SKIP_BROWSER="${SKIP_BROWSER:-0}" BACKUP_DIR="$BACKUP_DIR" bash "$BOT_DIR/deploy/update-bot.sh"
            exit $?
        fi
        echo "[4/5] Updating dependencies..."
        sudo -u botuser $BOT_DIR/venv/bin/pip install -r requirements.txt --upgrade
        echo "Dependencies updated."
        echo ""
        # Optional headless browser for JS-only player pages (idempotent,
        # never fatal). Set SKIP_BROWSER=1 to skip the ~170 MB download.
        if [ "${SKIP_BROWSER:-0}" != "1" ] && $BOT_DIR/venv/bin/python -c "import playwright" 2>/dev/null; then
            BROWSER_CACHE="${PLAYWRIGHT_BROWSERS_PATH:-$BOT_DIR/ms-playwright}"
            sudo mkdir -p "$BROWSER_CACHE"
            sudo chown -R botuser:botuser "$BROWSER_CACHE"
            ensure_service_browser_path
            if browser_ready; then
                echo "Headless browser already installed."
                prune_stale_chromium_builds "$BROWSER_CACHE"
            else
                echo "Installing headless Chromium (~170 MB) for JS-only player pages..."
                # Libraries as root, browser as the bot user with -H (a plain
                # "sudo -u" keeps the caller's HOME and downloads to the wrong
                # cache, which the bot then cannot find).
                sudo $BOT_DIR/venv/bin/python -m playwright install-deps chromium \
                    || echo "WARN: install-deps failed - continuing."
                sudo -H -u botuser env PLAYWRIGHT_BROWSERS_PATH="$BROWSER_CACHE" \
                    $BOT_DIR/venv/bin/python -m playwright install chromium \
                    || echo "WARN: Chromium install failed (disk/RAM?) - continuing without it. Retry with: bot browser"
                if browser_ready; then
                    prune_stale_chromium_builds "$BROWSER_CACHE"
                fi
            fi
        fi
        echo ""
        echo "[5/5] Starting bot..."
        sudo systemctl start $SERVICE_NAME
        echo "Bot started."
        echo ""
        echo "========================================="
        echo "  Update Complete!"
        echo "========================================="
        echo "Backup: $BACKUP_DIR"
        echo "Check status: bot status"
        echo "View logs: bot logs"
        ;;
    browser)
        echo "========================================="
        echo "  Optional Headless Browser (HLS)"
        echo "========================================="
        echo ""
        sudo bash $BOT_DIR/deploy/install-browser.sh
        ;;
    *)
        echo "Telegram Forwarder Bot Management"
        echo ""
        echo "Usage: bot <command>"
        echo ""
        echo "Commands:"
        echo "  start       - Start the bot"
        echo "  stop        - Stop the bot"
        echo "  restart     - Restart the bot"
        echo "  status      - Show bot status"
        echo "  logs        - Show live logs (Ctrl+C to exit)"
        echo "  logs-tail   - Show last N logs (default 100)"
        echo "  edit-env    - Edit environment variables"
        echo "  edit-proxy  - Edit HTTP proxy configuration"
        echo "  browser     - Install/verify the optional headless browser"
        echo "  update      - Pull latest version from GitHub and restart"
        ;;
esac
EOF
chmod +x /usr/local/bin/bot
echo -e "${GREEN}[✓]${NC} Management script updated"

# Step 5: Start bot
echo -e "${BLUE}[5/5] Starting bot...${NC}"
systemctl start $SERVICE_NAME
echo -e "${GREEN}[✓]${NC} Bot started"

echo ""
echo -e "${GREEN}========================================${NC}"
echo -e "${GREEN}  Update Complete!${NC}"
echo -e "${GREEN}========================================${NC}"
echo ""
echo "Backup saved at: $BACKUP_DIR"
echo "Check status: bot status"
echo "View logs: bot logs"
echo ""
