import asyncio
import json
import os
import time
from pyrogram import Client
from pyrogram.types import InputMediaDocument

DB_FILE = "studybee_db.json"

DEFAULT_DB = {
    "settings": {
        "default_chat": 0,
        "footer": "",
        "mode": "all",  # all | video | pdf
        "watch_hours": 4,
        "global_topics": False,
    },
    "done": {},          # "rwa:720:-100xxx": ["lesson_id1", ...]
    "batch_chats": {},   # "rwa:720": -100xxx
    "batch_topics": {},  # "rwa:720": True/False
    "watched": {},       # "rwa:720": {"platform": "rwa", "course_id": "720", "title": "..."}
    "topics": {},        # "-100xxx:rwa:720:154": thread_id
    "indexes": {},       # "-100xxx:rwa:720": {"msg_id": 123, "entries": [...]}
    "failed": [],        # [{"platform": ..., "course_id": ..., "lesson_id": ..., ...}]
}


class TelegramDB:
    def __init__(self, db_channel_id: int | None, owner_id: int):
        self.db_channel_id = db_channel_id
        self.owner_id = owner_id
        self.pinned_msg_id: int | None = None
        self.lock = asyncio.Lock()
        self.data = self._fresh_copy()

    def _fresh_copy(self) -> dict:
        copy = json.loads(json.dumps(DEFAULT_DB))
        copy["settings"]["default_chat"] = self.owner_id
        return copy

    def _merge_defaults(self, loaded: dict) -> dict:
        base = self._fresh_copy()
        if not isinstance(loaded, dict):
            return base
        for k, v in base.items():
            if k in loaded and isinstance(loaded[k], type(v)):
                if isinstance(v, dict):
                    merged = dict(v)
                    merged.update(loaded[k])
                    base[k] = merged
                else:
                    base[k] = loaded[k]
        return base

    async def load(self, client: Client):
        async with self.lock:
            if self.db_channel_id:
                try:
                    chat = await client.get_chat(self.db_channel_id)
                    pinned = chat.pinned_message
                    if pinned and pinned.document:
                        self.pinned_msg_id = pinned.id
                        path = await client.download_media(pinned, file_name=DB_FILE)
                        if path and os.path.exists(path):
                            with open(path, "r", encoding="utf-8") as f:
                                self.data = self._merge_defaults(json.load(f))
                            print(f"[DB] Loaded from Telegram DB Channel (msg {pinned.id})")
                            return
                except Exception as e:
                    print(f"[DB] Could not load from DB channel: {e}")

            if os.path.exists(DB_FILE):
                try:
                    with open(DB_FILE, "r", encoding="utf-8") as f:
                        self.data = self._merge_defaults(json.load(f))
                    print("[DB] Loaded from local file.")
                except Exception:
                    self.data = self._fresh_copy()

    async def save(self, client: Client):
        async with self.lock:
            with open(DB_FILE, "w", encoding="utf-8") as f:
                json.dump(self.data, f, ensure_ascii=False, indent=2)

            if not self.db_channel_id:
                return

            done_count = sum(len(v) for v in self.data["done"].values())
            caption = (
                f"🗄 **StudyBee Bot DB Backup**\n"
                f"✅ Uploaded Lessons: `{done_count}`\n"
                f"👀 Watched Batches: `{len(self.data['watched'])}`\n"
                f"⚠️ Failed Pending: `{len(self.data['failed'])}`\n"
                f"🕒 Updated: `{time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}`"
            )

            try:
                if self.pinned_msg_id:
                    await client.edit_message_media(
                        chat_id=self.db_channel_id,
                        message_id=self.pinned_msg_id,
                        media=InputMediaDocument(DB_FILE, caption=caption),
                    )
                    return
            except Exception:
                self.pinned_msg_id = None

            try:
                msg = await client.send_document(
                    chat_id=self.db_channel_id,
                    document=DB_FILE,
                    caption=caption,
                    disable_notification=True,
                )
                self.pinned_msg_id = msg.id
                await client.pin_chat_message(
                    chat_id=self.db_channel_id,
                    message_id=msg.id,
                    disable_notification=True,
                )
            except Exception as e:
                print(f"[DB] Save to Telegram DB Channel failed: {e}")

    # ----- Convenience Methods -----
    def done_key(self, platform: str, course_id: str, chat_id: int) -> str:
        return f"{platform}:{course_id}:{chat_id}"

    def is_done(self, platform: str, course_id: str, chat_id: int, lesson_id: str) -> bool:
        key = self.done_key(platform, course_id, chat_id)
        return str(lesson_id) in self.data["done"].get(key, [])

    def mark_done(self, platform: str, course_id: str, chat_id: int, lesson_id: str):
        key = self.done_key(platform, course_id, chat_id)
        arr = self.data["done"].setdefault(key, [])
        lid = str(lesson_id)
        if lid not in arr:
            arr.append(lid)

    def get_batch_chat(self, platform: str, course_id: str) -> int:
        bkey = f"{platform}:{course_id}"
        return int(self.data["batch_chats"].get(bkey, self.data["settings"]["default_chat"]))

    def set_batch_chat(self, platform: str, course_id: str, chat_id: int):
        self.data["batch_chats"][f"{platform}:{course_id}"] = int(chat_id)

    def get_batch_topics(self, platform: str, course_id: str) -> bool:
        bkey = f"{platform}:{course_id}"
        if bkey in self.data["batch_topics"]:
            return bool(self.data["batch_topics"][bkey])
        return bool(self.data["settings"].get("global_topics", False))

    def toggle_batch_topics(self, platform: str, course_id: str) -> bool:
        bkey = f"{platform}:{course_id}"
        new_val = not self.get_batch_topics(platform, course_id)
        self.data["batch_topics"][bkey] = new_val
        return new_val

    def add_failed(self, item: dict):
        for existing in self.data["failed"]:
            if (
                existing.get("platform") == item.get("platform")
                and existing.get("course_id") == item.get("course_id")
                and existing.get("lesson_id") == item.get("lesson_id")
                and existing.get("chat_id") == item.get("chat_id")
            ):
                existing.update(item)
                return
        self.data["failed"].append(item)

    def remove_failed(self, platform: str, course_id: str, lesson_id: str, chat_id: int):
        self.data["failed"] = [
            f
            for f in self.data["failed"]
            if not (
                f.get("platform") == platform
                and f.get("course_id") == course_id
                and f.get("lesson_id") == lesson_id
                and f.get("chat_id") == chat_id
            )
        ]
