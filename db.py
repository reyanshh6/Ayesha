import copy
import io
import json
import os
import time

from pyrogram import Client
from pyrogram.errors import FloodWait
from pyrogram.types import InputMediaDocument

DEFAULT_STATE = {
    "settings": {
        "default_chat": 0,
        "mode": "all",
        "quality": "480p",
        "workers": 4,
        "footer": "",
        "global_topics": False,
        "watch_hours": 4,
        "paused": False,
    },
    "done": {},
    "failed": [],
    "watched": {},
    "topics": {},
    "indexes": {},
    "batch_chats": {},
    "batch_topics": {},
    "stats": {
        "total_videos": 0,
        "total_pdfs": 0,
        "total_bytes": 0,
    },
}


class TelegramDB:
    def __init__(self, db_channel_id: int | None, owner_id: int):
        self.db_channel_id = db_channel_id
        self.owner_id = owner_id
        self.data = copy.deepcopy(DEFAULT_STATE)
        self.data["settings"]["default_chat"] = owner_id
        self.state_msg_id: int | None = None
        self._unsaved_count: int = 0
        self._last_save_ts: float = 0.0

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
            self._unsaved_count += 1

    def reset_batch_progress(self, platform: str, course_id: str, chat_id: int) -> int:
        key = self.done_key(platform, course_id, chat_id)
        removed = len(self.data["done"].pop(key, []))
        self._unsaved_count += 1
        return removed

    def add_stat(self, videos: int = 0, pdfs: int = 0, size_bytes: int = 0):
        st = self.data.setdefault("stats", {"total_videos": 0, "total_pdfs": 0, "total_bytes": 0})
        st["total_videos"] = int(st.get("total_videos", 0)) + videos
        st["total_pdfs"] = int(st.get("total_pdfs", 0)) + pdfs
        st["total_bytes"] = int(st.get("total_bytes", 0)) + size_bytes

    def add_failed(self, item: dict):
        for existing in self.data["failed"]:
            if (
                existing.get("platform") == item.get("platform")
                and str(existing.get("course_id")) == str(item.get("course_id"))
                and str(existing.get("lesson_id")) == str(item.get("lesson_id"))
                and int(existing.get("chat_id", 0)) == int(item.get("chat_id", 0))
            ):
                existing.update(item)
                self._unsaved_count += 1
                return
        self.data["failed"].append(item)
        self._unsaved_count += 1

    def remove_failed(self, platform: str, course_id: str, lesson_id: str, chat_id: int):
        before = len(self.data["failed"])
        self.data["failed"] = [
            f
            for f in self.data["failed"]
            if not (
                f.get("platform") == platform
                and str(f.get("course_id")) == str(course_id)
                and str(f.get("lesson_id")) == str(lesson_id)
                and int(f.get("chat_id", 0)) == int(chat_id)
            )
        ]
        if len(self.data["failed"]) != before:
            self._unsaved_count += 1

    def get_batch_chat(self, platform: str, course_id: str) -> int:
        bkey = f"{platform}:{course_id}"
        val = self.data["batch_chats"].get(bkey)
        return int(val) if val else int(self.data["settings"]["default_chat"] or self.owner_id)

    def set_batch_chat(self, platform: str, course_id: str, chat_id: int):
        self.data["batch_chats"][f"{platform}:{course_id}"] = int(chat_id)
        self._unsaved_count += 1

    def get_batch_topics(self, platform: str, course_id: str) -> bool:
        bkey = f"{platform}:{course_id}"
        if bkey in self.data["batch_topics"]:
            return bool(self.data["batch_topics"][bkey])
        return bool(self.data["settings"].get("global_topics", False))

    def toggle_batch_topics(self, platform: str, course_id: str) -> bool:
        bkey = f"{platform}:{course_id}"
        new_val = not self.get_batch_topics(platform, course_id)
        self.data["batch_topics"][bkey] = new_val
        self._unsaved_count += 1
        return new_val

    async def load(self, client: Client):
        if not self.db_channel_id:
            return
        try:
            chat = await client.get_chat(self.db_channel_id)
            pinned = getattr(chat, "pinned_message", None)
            target_msg = None

            if pinned and pinned.document and pinned.document.file_name == "studybee_db.json":
                target_msg = pinned
            else:
                async for m in client.get_chat_history(self.db_channel_id, limit=15):
                    if m.document and m.document.file_name == "studybee_db.json":
                        target_msg = m
                        break

            if target_msg:
                path = await client.download_media(target_msg, file_name="studybee_db.json")
                if path and os.path.exists(path):
                    with open(path, "r", encoding="utf-8") as f:
                        loaded = json.load(f)
                    os.remove(path)
                    for k, v in DEFAULT_STATE.items():
                        if k not in loaded:
                            loaded[k] = copy.deepcopy(v)
                    for sk, sv in DEFAULT_STATE["settings"].items():
                        loaded["settings"].setdefault(sk, sv)
                    if not loaded["settings"].get("default_chat"):
                        loaded["settings"]["default_chat"] = self.owner_id
                    if not loaded["settings"].get("quality"):
                        loaded["settings"]["quality"] = "480p"
                    self.data = loaded
                    self.state_msg_id = target_msg.id
                    print(f"[DB] Loaded state from message {target_msg.id}")
        except Exception as e:
            print(f"[DB] Load skipped/failed: {e}")

    async def save(self, client: Client, force: bool = False):
        if not self.db_channel_id:
            return
        now = time.time()
        if not force:
            if self._unsaved_count < 8 and (now - self._last_save_ts) < 35.0:
                return
        if self._unsaved_count == 0 and not force:
            return

        raw = json.dumps(self.data, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        buf = io.BytesIO(raw)
        buf.name = "studybee_db.json"

        try:
            if self.state_msg_id:
                await client.edit_message_media(
                    chat_id=self.db_channel_id,
                    message_id=self.state_msg_id,
                    media=InputMediaDocument(
                        buf,
                        caption=(
                            f"StudyBee Turbo v5.1 DB | Batches: {len(self.data['done'])} "
                            f"| Videos: {self.data.get('stats', {}).get('total_videos', 0)} "
                            f"| Failed: {len(self.data['failed'])}"
                        ),
                    ),
                )
            else:
                sent = await client.send_document(
                    chat_id=self.db_channel_id,
                    document=buf,
                    caption="StudyBee Turbo v5.1 DB Sync",
                )
                self.state_msg_id = sent.id
                try:
                    await client.pin_chat_message(
                        chat_id=self.db_channel_id,
                        message_id=sent.id,
                        disable_notification=True,
                    )
                except Exception:
                    pass

            self._unsaved_count = 0
            self._last_save_ts = now
        except FloodWait:
            pass
        except Exception as e:
            print(f"[DB] Save error: {e}")
            self.state_msg_id = None
