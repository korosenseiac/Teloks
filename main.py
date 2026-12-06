import sys
import asyncio
from pyrogram import idle

# Force unbuffered stdout so all print() calls appear immediately in server logs
sys.stdout.reconfigure(line_buffering=True)
sys.stderr.reconfigure(line_buffering=True)

from app.bot.main import app as bot_app, register_bot_commands
from app.torrent import cleanup_orphaned_torrent_dirs, shutdown_aria2_client
from app.utils.video_compressor import cleanup_orphaned_convert_dirs
from app.hls.downloader import cleanup_orphaned_hls_dirs
from app.warp import init_warp, shutdown_warp

# Clean up any leftover torrent temp dirs from previous crashes
cleanup_orphaned_torrent_dirs()

# Clean up any leftover MKV→MP4 conversion scratch from previous crashes
cleanup_orphaned_convert_dirs()

# Clean up any leftover HLS download/remux scratch from previous crashes
cleanup_orphaned_hls_dirs()

async def start_services():
    # Start the Bot
    print("Starting Bot...")
    await bot_app.start()

    try:
        # Register Telegram native BotCommand menu (best-effort)
        try:
            await register_bot_commands(bot_app)
        except Exception as e:
            print(f"⚠️ Could not register bot commands: {e}")

        # Initialize persisted WARP proxy state & auto-start managed wireproxy if ON
        try:
            warp_enabled = await init_warp()
            print(f"🛡️ WARP proxy initialized (routing={'ON' if warp_enabled else 'OFF'})")
        except Exception as e:
            print(f"⚠️ Could not initialize WARP proxy: {e}")

        print("Bot is running...")
        await idle()
    finally:
        # Cleanly stop any running aria2c daemon and bot-managed wireproxy on exit
        try:
            await shutdown_aria2_client()
        except Exception as e:
            print(f"⚠️ Error during aria2 shutdown: {e}")

        try:
            await shutdown_warp()
        except Exception as e:
            print(f"⚠️ Error during WARP shutdown: {e}")

        # Stop Bot when idle ends
        await bot_app.stop()

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    loop.run_until_complete(start_services())
