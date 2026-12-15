# ⚡ StudyBee Turbo v5.1 — Multi-Platform Telegram Extractor

Ultra-fast, modular Telegram bot for extracting & organizing educational courses (Lectures + Notes + DPPs) from **RWA**, **Vidyagram**, **Next Toppers**, and **PhysicsWallah**.

## ✨ Key Features
- **All 4 Platforms Supported:** RWA, Vidyagram, Next Toppers, and PhysicsWallah (all 19,292+ batches via `batcha.json` + AryaVidya XOR proxy + server-side stream signing).
- **40-Thread HTTP/2 HLS Engine:** Parallel segment downloading with strict sequence-locked (`01, 02, 03...`) channel posting.
- **480p Default Lock & Fake-MP4 Protection:** Rejects broken `00:00` playlists automatically via `ffprobe` & file-size validation.
- **Auto Subject Forum Topics:** Automatically creates subject-wise forum topics via Telegram Bot API (`createForumTopic`) and keeps a clean Pinned Index in General.
- **Non-Interrupting Auto-Watch:** Periodically checks watched batches for new classes without interrupting active manual jobs.
- **Zero-Database Cloud Sync:** Stores all progress, topic mappings, and bindings inside a pinned `studybee_db.json` in your private Telegram DB channel.

## 🚀 Environment Variables
Set these 5 required variables on your hosting dashboard (Northflank, ClawCloud, Koyeb, Railway, or VPS):
- `BOT_TOKEN` — From `@BotFather`
- `API_ID` — From `my.telegram.org`
- `API_HASH` — From `my.telegram.org`
- `OWNER_ID` — Your Telegram numeric user ID
- `DB_CHANNEL_ID` — Private channel ID (`-100...`) where the bot is Admin
