import asyncio
import io
import json
import os
import re
import shutil
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urljoin

import httpx
from pyrogram import Client, filters, idle
from pyrogram.errors import FloodWait, MessageNotModified
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

from db import TelegramDB
from extractors import PLATFORMS, get_client

BOT_TOKEN = os.environ["BOT_TOKEN"]
API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
OWNER_ID = int(os.environ["OWNER_ID"])

_db_env = os.environ.get("DB_CHANNEL_ID", "").strip()
DB_CHANNEL_ID = int(_db_env) if _db_env.lstrip("-").isdigit() else None

DOWNLOAD_ROOT = "downloads"
os.makedirs(DOWNLOAD_ROOT, exist_ok=True)

db = TelegramDB(DB_CHANNEL_ID, OWNER_ID)

job_queue: asyncio.Queue = asyncio.Queue()
queued_jobs_view: list[dict] = []
current_job_info: dict | None = None
stop_current_event = asyncio.Event()

batches_cache: dict[str, list[dict]] = {}
batches_by_id: dict[str, dict[str, dict]] = {}
subjects_cache: dict[str, list[dict]] = {}
chapters_cache: dict[str, list[dict]] = {}

media_http: httpx.AsyncClient | None = None


def get_media_http() -> httpx.AsyncClient:
    global media_http
    if media_http is None or media_http.is_closed:
        media_http = httpx.AsyncClient(
            timeout=180.0,
            follow_redirects=True,
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
    return media_http


# ---------- Render Keep-Alive Server ----------
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"StudyBee Bot v3.1 (RWA + Vidyagram + NextToppers) Running!")

    def log_message(self, format, *args):
        return


def start_health_server():
    port = int(os.environ.get("PORT", 10000))
    HTTPServer(("0.0.0.0", port), HealthHandler).serve_forever()


# ---------- Utilities ----------
def sanitize_filename(name: str, max_len: int = 75) -> str:
    cleaned = re.sub(r'[\\/*?:"<>|\n\r\t]+', " ", name or "file")
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned[:max_len].strip() or "file"


def fmt_size(num_bytes: float) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if num_bytes < 1024.0:
            return f"{num_bytes:.1f} {unit}"
        num_bytes /= 1024.0
    return f"{num_bytes:.1f} TB"


def fmt_eta(seconds: float) -> str:
    if seconds <= 0 or seconds > 86400:
        return "--:--"
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    return f"{h:02d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


def progress_bar(pct: float, length: int = 10) -> str:
    filled = int(round(length * min(max(pct, 0.0), 100.0) / 100.0))
    return "█" * filled + "░" * (length - filled)


def apply_footer(text: str) -> str:
    footer = (db.data["settings"].get("footer") or "").strip()
    full = f"{text}\n\n{footer}" if footer else text
    return full[:1020]


def platform_tag(platform: str) -> str:
    if platform == "vidyagram":
        return "VG"
    if platform == "nt":
        return "NT"
    return platform.upper()


async def safe_call(fn, *args, **kwargs):
    while True:
        try:
            return await fn(*args, **kwargs)
        except FloodWait as e:
            await asyncio.sleep(e.value + 2)


async def safe_edit(msg: Message | None, text: str, **kwargs):
    if not msg:
        return
    try:
        await msg.edit_text(text, **kwargs)
    except MessageNotModified:
        pass
    except FloodWait as e:
        await asyncio.sleep(e.value + 1)
    except Exception:
        pass


async def run_cmd(cmd: list[str]) -> tuple[int, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    comm_task = asyncio.create_task(proc.communicate())
    stop_task = asyncio.create_task(stop_current_event.wait())
    done, _ = await asyncio.wait(
        [comm_task, stop_task], return_when=asyncio.FIRST_COMPLETED
    )

    if stop_task in done and not comm_task.done():
        try:
            proc.kill()
        except Exception:
            pass
        await comm_task
        return -1, "Stopped by user"

    stop_task.cancel()
    _, stderr = comm_task.result()
    return proc.returncode, stderr.decode("utf-8", errors="ignore")


async def stream_download(url: str, dest_path: str, progress_cb=None) -> bool:
    try:
        client = get_media_http()
        async with client.stream("GET", url) as resp:
            if resp.status_code != 200:
                return False
            total = int(resp.headers.get("content-length") or 0)
            downloaded = 0
            with open(dest_path, "wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=524288):
                    if stop_current_event.is_set():
                        return False
                    f.write(chunk)
                    downloaded += len(chunk)
                    if progress_cb and total > 0:
                        await progress_cb(downloaded, total)
        return os.path.exists(dest_path) and os.path.getsize(dest_path) > 0
    except Exception:
        return False


async def download_video(
    video_info: dict, out_path: str, dl_progress_cb=None
) -> tuple[bool, str]:
    provider = (video_info.get("provider") or "").lower()

    if provider == "youtube" and video_info.get("youtubeId"):
        yt_id = video_info["youtubeId"]
        yt_url = f"https://www.youtube.com/watch?v={yt_id}"
        cmd = [
            "yt-dlp",
            "-q",
            "--no-warnings",
            "-N",
            "4",
            "-f",
            "bestvideo[height<=720][ext=mp4]+bestaudio[ext=m4a]/best[height<=720][ext=mp4]/best",
            "--merge-output-format",
            "mp4",
            "-o",
            out_path,
            yt_url,
        ]
        code, err = await run_cmd(cmd)
        if code == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
            return True, ""
        return False, err[:200] or "YouTube download failed"

    url = video_info.get("url") or ""
    if not url:
        return False, "No video URL"

    lower_url = url.lower()

    if ".m3u8" in lower_url or ".mpd" in lower_url or "hlsproxy.php" in lower_url:
        ff_cmd = [
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-protocol_whitelist",
            "file,http,https,tcp,tls,crypto",
            "-reconnect",
            "1",
            "-reconnect_streamed",
            "1",
            "-reconnect_delay_max",
            "5",
            "-i",
            url,
            "-c",
            "copy",
            "-bsf:a",
            "aac_adtstoasc",
            "-movflags",
            "+faststart",
            out_path,
        ]
        code, ff_err = await run_cmd(ff_cmd)
        if code == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
            return True, ""

        if stop_current_event.is_set():
            return False, "Stopped"

        yt_cmd = [
            "yt-dlp",
            "-q",
            "--no-warnings",
            "-N",
            "4",
            "--retries",
            "4",
            "--fragment-retries",
            "4",
            "--merge-output-format",
            "mp4",
            "-o",
            out_path,
            url,
        ]
        code, yt_err = await run_cmd(yt_cmd)
        if code == 0 and os.path.exists(out_path) and os.path.getsize(out_path) > 0:
            return True, ""

        return False, (yt_err or ff_err)[:200] or "HLS stream failed"

    ok = await stream_download(url, out_path, progress_cb=dl_progress_cb)
    return (True, "") if ok else (False, "Direct download failed")


async def prepare_thumb(thumb_url: str | None, work_dir: str) -> str | None:
    if not thumb_url:
        return None
    raw_path = os.path.join(work_dir, "thumb_raw")
    jpg_path = os.path.join(work_dir, "thumb.jpg")
    if not await stream_download(thumb_url, raw_path):
        return None
    code, _ = await run_cmd(
        [
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-i",
            raw_path,
            "-vf",
            "scale='min(320,iw)':-1",
            "-q:v",
            "4",
            jpg_path,
        ]
    )
    if code == 0 and os.path.exists(jpg_path) and os.path.getsize(jpg_path) > 0:
        return jpg_path
    return None


async def get_video_meta(video_path: str) -> tuple[int, int, int]:
    proc = await asyncio.create_subprocess_exec(
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-show_entries",
        "stream=width,height:format=duration",
        "-of",
        "json",
        video_path,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, _ = await proc.communicate()
    try:
        info = json.loads(stdout.decode("utf-8", errors="ignore"))
        streams = info.get("streams") or [{}]
        w = int(streams[0].get("width") or 0)
        h = int(streams[0].get("height") or 0)
        dur = int(float((info.get("format") or {}).get("duration") or 0))
        return dur, w, h
    except Exception:
        return 0, 0, 0


def make_progress_updater(status_msg: Message | None, header: str, action_label: str):
    state = {"start": time.time(), "last_edit": 0.0}

    async def callback(current: int, total: int):
        if not status_msg or total <= 0:
            return
        now = time.time()
        if now - state["last_edit"] < 6.0 and current < total:
            return
        state["last_edit"] = now
        elapsed = max(now - state["start"], 0.1)
        speed = current / elapsed
        pct = (current / total) * 100
        eta = (total - current) / speed if speed > 0 else 0
        text = (
            f"{header}\n\n"
            f"{action_label}\n"
            f"`[{progress_bar(pct)}]` **{pct:.1f}%**\n"
            f"📦 `{fmt_size(current)} / {fmt_size(total)}` | ⚡ `{fmt_size(speed)}/s` | ⏱ `{fmt_eta(eta)}`\n"
            f"🛑 Rokne ke liye `/stop` bhejo."
        )
        await safe_edit(status_msg, text)

    return callback


# ---------- Topics & Silent Pinned Index ----------
async def get_or_create_topic(
    client: Client,
    dest_chat: int,
    platform: str,
    course_id: str,
    subject_id: str,
    subject_title: str,
    topics_enabled: bool,
) -> int | None:
    if not topics_enabled or not str(dest_chat).startswith("-100"):
        return None
    tkey = f"{dest_chat}:{platform}:{course_id}:{subject_id}"
    if tkey in db.data["topics"]:
        return int(db.data["topics"][tkey])

    try:
        topic = await safe_call(
            client.create_forum_topic,
            chat_id=dest_chat,
            title=subject_title[:120] or f"Subject {subject_id}",
        )
        thread_id = int(topic.id)
        db.data["topics"][tkey] = thread_id
        await db.save(client, force=True)
        return thread_id
    except Exception as e:
        print(f"[Topics] Failed in {dest_chat}: {e}")
        return None


def build_jump_link(dest_chat: int, msg_id: int, thread_id: int | None) -> str | None:
    s = str(dest_chat)
    if not s.startswith("-100"):
        return None
    internal = s[4:]
    if thread_id:
        return f"https://t.me/c/{internal}/{thread_id}/{msg_id}"
    return f"https://t.me/c/{internal}/{msg_id}"


async def update_pinned_index(
    client: Client,
    dest_chat: int,
    platform: str,
    course_id: str,
    batch_title: str,
    subject_title: str,
    chapter_title: str,
    jump_link: str | None,
):
    if not jump_link:
        return
    ikey = f"{dest_chat}:{platform}:{course_id}"
    idx_data = db.data["indexes"].setdefault(ikey, {"msg_id": None, "entries": []})

    for entry in idx_data["entries"]:
        if entry["subject"] == subject_title and entry["chapter"] == chapter_title:
            return

    idx_data["entries"].append(
        {"subject": subject_title, "chapter": chapter_title, "link": jump_link}
    )

    lines = [f"📑 **INDEX — {batch_title}**\n"]
    last_subj = None
    for e in idx_data["entries"]:
        if e["subject"] != last_subj:
            lines.append(f"\n📖 **{e['subject']}**")
            last_subj = e["subject"]
        lines.append(f"• [{e['chapter'][:55]}]({e['link']})")

    index_text = "\n".join(lines)
    if len(index_text) > 3950:
        index_text = index_text[:3900] + "\n\n...(Index full)"

    try:
        if idx_data.get("msg_id"):
            await safe_call(
                client.edit_message_text,
                chat_id=dest_chat,
                message_id=idx_data["msg_id"],
                text=index_text,
                disable_web_page_preview=True,
            )
            return
    except MessageNotModified:
        return
    except Exception:
        idx_data["msg_id"] = None

    try:
        sent = await safe_call(
            client.send_message,
            chat_id=dest_chat,
            text=index_text,
            disable_web_page_preview=True,
        )
        idx_data["msg_id"] = sent.id
        await safe_call(
            client.pin_chat_message,
            chat_id=dest_chat,
            message_id=sent.id,
            disable_notification=True,
        )
    except Exception as e:
        print(f"[Index] Failed: {e}")


# ---------- 3-Step Fresh-Link Fetch & Download ----------
async def prepare_lesson_bundle(
    api,
    course_id: str,
    subject_id: str,
    chapter_id: str,
    lesson: dict,
    idx: int,
    mode: str,
) -> dict:
    lesson_id = str(lesson.get("id", ""))
    lesson_title = lesson.get("title") or f"Lesson {idx}"
    safe_lid = sanitize_filename(lesson_id, max_len=28)
    job_dir = os.path.join(DOWNLOAD_ROOT, f"job_{course_id}_{safe_lid}")
    last_reason = "Unknown error"

    for attempt in range(1, 4):
        if stop_current_event.is_set():
            shutil.rmtree(job_dir, ignore_errors=True)
            return {"status": "stopped"}

        shutil.rmtree(job_dir, ignore_errors=True)
        os.makedirs(job_dir, exist_ok=True)

        try:
            raw_play = await api.get_lesson_play(
                course_id, lesson_id, subject_id=subject_id, chapter_id=chapter_id
            )
        except TypeError:
            raw_play = await api.get_lesson_play(course_id, lesson_id)

        play_data = raw_play
        if (
            isinstance(raw_play, dict)
            and isinstance(raw_play.get("data"), dict)
            and not raw_play.get("video")
        ):
            play_data = raw_play["data"]

        if not isinstance(play_data, dict) or raw_play.get("_error"):
            last_reason = str(raw_play.get("_error") if isinstance(raw_play, dict) else "Empty play API")
            if attempt < 3:
                await asyncio.sleep(3 * attempt)
                continue
            break

        video_info = play_data.get("video") or {}
        pdfs = play_data.get("pdfs") or []

        has_video = bool(video_info.get("url") or video_info.get("youtubeId"))
        has_pdf = any(p.get("url") for p in pdfs if isinstance(p, dict))

        if not has_video and not has_pdf:
            last_reason = "No video/pdf links in response"
            if attempt < 3:
                await asyncio.sleep(3 * attempt)
                continue
            break

        want_video = mode in ("all", "video") and has_video
        want_pdf = mode in ("all", "pdf") and has_pdf
        if not want_video and not want_pdf:
            shutil.rmtree(job_dir, ignore_errors=True)
            return {"status": "filtered"}

        vid_path = None
        vid_name = ""
        dur, w, h = 0, 0, 0
        thumb_path = None
        attempt_ok = True

        if want_video:
            vid_name = f"{idx:02d}_{sanitize_filename(lesson_title)}.mp4"
            vid_path = os.path.join(job_dir, vid_name)
            ok, err_msg = await download_video(video_info, vid_path)
            if not ok:
                attempt_ok = False
                last_reason = f"Video failed: {err_msg}"
            else:
                thumb_url = play_data.get("thumbnailUrl") or lesson.get("thumbnailUrl")
                thumb_path = await prepare_thumb(thumb_url, job_dir)
                dur, w, h = await get_video_meta(vid_path)
                if dur == 0:
                    dur = int(
                        play_data.get("durationSeconds")
                        or lesson.get("durationSeconds")
                        or 0
                    )

        downloaded_pdfs = []
        if attempt_ok and want_pdf:
            for p_idx, pdf in enumerate(pdfs, start=1):
                if stop_current_event.is_set():
                    attempt_ok = False
                    break
                pdf_url = pdf.get("url")
                if not pdf_url:
                    continue
                pdf_title = pdf.get("title") or lesson_title
                suffix = f"_part{p_idx}" if len(pdfs) > 1 else ""
                pdf_filename = f"{idx:02d}_{sanitize_filename(pdf_title)}{suffix}.pdf"
                pdf_path = os.path.join(job_dir, pdf_filename)

                ok_pdf = await stream_download(pdf_url, pdf_path)
                if not ok_pdf:
                    attempt_ok = False
                    last_reason = f"PDF failed: {pdf_title}"
                    break
                downloaded_pdfs.append(
                    {
                        "path": pdf_path,
                        "filename": pdf_filename,
                        "title": pdf_title,
                    }
                )

        if attempt_ok:
            return {
                "status": "ready",
                "job_dir": job_dir,
                "vid_path": vid_path,
                "vid_name": vid_name,
                "vid_raw_url": video_info.get("url") or "",
                "dur": dur,
                "w": w,
                "h": h,
                "thumb_path": thumb_path,
                "pdfs": downloaded_pdfs,
            }

        shutil.rmtree(job_dir, ignore_errors=True)
        if attempt < 3 and not stop_current_event.is_set():
            await asyncio.sleep(4 * attempt)

    shutil.rmtree(job_dir, ignore_errors=True)
    return {"status": "failed", "reason": last_reason}


# ---------- Clean Channel Uploader ----------
async def upload_prepared_bundle(
    client: Client,
    status_msg: Message | None,
    dest_chat: int,
    platform: str,
    course_id: str,
    batch_title: str,
    subject_id: str,
    subject_title: str,
    chapter_id: str,
    chapter_title: str,
    lesson: dict,
    idx: int,
    total: int,
    thread_id: int | None,
    bundle: dict,
    ensure_header_cb=None,
) -> bool:
    lesson_id = str(lesson.get("id", ""))
    lesson_title = lesson.get("title") or f"Lesson {idx}"
    job_dir = bundle.get("job_dir")
    thread_kw = {"message_thread_id": thread_id} if thread_id else {}

    header = (
        f"⚡ **Pipeline Active ({idx}/{total})**\n"
        f"📚 {batch_title[:42]}\n"
        f"📖 {subject_title[:40]} → 📂 {chapter_title[:36]}\n"
        f"🎬 `{idx:02d}. {lesson_title[:65]}`"
    )

    try:
        if ensure_header_cb:
            await ensure_header_cb()

        vid_path = bundle.get("vid_path")
        if vid_path and os.path.exists(vid_path):
            size_mb = os.path.getsize(vid_path) / (1024 * 1024)
            clean_caption = apply_footer(
                f"🎬 **{idx:02d}. {lesson_title}**\n\n"
                f"📂 {chapter_title}  •  📖 {subject_title}\n"
                f"📚 {batch_title}"
            )
            if size_mb > 1990:
                await safe_call(
                    client.send_message,
                    OWNER_ID,
                    f"⚠️ **2GB Limit Skip:** `{lesson_title}` ({size_mb:.0f} MB)\n🔗 {bundle.get('vid_raw_url', '')}",
                )
            else:
                up_cb = make_progress_updater(status_msg, header, "⬆️ **Uploading Video (Next lecture downloading in background)...**")
                await safe_call(
                    client.send_video,
                    chat_id=dest_chat,
                    video=vid_path,
                    caption=clean_caption,
                    duration=bundle.get("dur", 0),
                    width=bundle.get("w", 0),
                    height=bundle.get("h", 0),
                    thumb=bundle.get("thumb_path"),
                    file_name=bundle.get("vid_name") or "lecture.mp4",
                    supports_streaming=True,
                    progress=up_cb,
                    **thread_kw,
                )

        for pitem in bundle.get("pdfs") or []:
            if stop_current_event.is_set():
                return False
            ppath = pitem["path"]
            if os.path.exists(ppath):
                pdf_caption = apply_footer(
                    f"📄 **{idx:02d}. {pitem['title']}**\n"
                    f"📂 {chapter_title}  •  📖 {subject_title}"
                )
                await safe_call(
                    client.send_document,
                    chat_id=dest_chat,
                    document=ppath,
                    caption=pdf_caption,
                    file_name=pitem["filename"],
                    **thread_kw,
                )

        db.mark_done(platform, course_id, dest_chat, lesson_id)
        db.remove_failed(platform, course_id, lesson_id, dest_chat)
        await db.save(client, force=False)
        return True
    finally:
        if job_dir:
            shutil.rmtree(job_dir, ignore_errors=True)


# ---------- Producer-Consumer Chapter Pipeline ----------
async def process_chapter(
    client: Client,
    api,
    status_msg: Message | None,
    dest_chat: int,
    platform: str,
    course_id: str,
    batch_title: str,
    subject_id: str,
    subject_title: str,
    chapter_id: str,
    chapter_title: str,
    topics_enabled: bool,
    job_failures: list[str],
) -> int:
    lessons = await api.get_lessons(course_id, subject_id, chapter_id)
    if not lessons:
        return 0

    pending = [
        (i, l)
        for i, l in enumerate(lessons, start=1)
        if not db.is_done(platform, course_id, dest_chat, str(l.get("id", "")))
    ]
    if not pending:
        return 0

    thread_id = await get_or_create_topic(
        client, dest_chat, platform, course_id, subject_id, subject_title, topics_enabled
    )
    thread_kw = {"message_thread_id": thread_id} if thread_id else {}
    header_sent = {"done": False}
    total = len(lessons)
    mode = db.data["settings"].get("mode", "all")

    async def ensure_chapter_header():
        if header_sent["done"]:
            return
        header_sent["done"] = True
        header_msg = await safe_call(
            client.send_message,
            dest_chat,
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"📂 **Chapter: {chapter_title}**\n"
            f"📖 {subject_title}  •  🎬 {total} Lectures\n"
            f"━━━━━━━━━━━━━━━━━━━━",
            **thread_kw,
        )
        jump_link = build_jump_link(dest_chat, header_msg.id, thread_id)
        await update_pinned_index(
            client, dest_chat, platform, course_id, batch_title, subject_title, chapter_title, jump_link
        )

    prefetch_q: asyncio.Queue = asyncio.Queue(maxsize=2)
    uploaded = 0

    async def producer():
        try:
            for idx, lesson in pending:
                if stop_current_event.is_set():
                    break
                if prefetch_q.empty():
                    await safe_edit(
                        status_msg,
                        f"⬇️ **Fetching & Downloading ({idx}/{total})...**\n"
                        f"📂 {chapter_title[:45]}\n"
                        f"🎬 `{idx:02d}. {(lesson.get('title') or '')[:65]}`",
                    )
                bundle = await prepare_lesson_bundle(
                    api, course_id, subject_id, chapter_id, lesson, idx, mode
                )
                await prefetch_q.put((idx, lesson, bundle))
        finally:
            await prefetch_q.put(None)

    prod_task = asyncio.create_task(producer())

    try:
        while True:
            item = await prefetch_q.get()
            if item is None:
                break

            idx, lesson, bundle = item
            status = bundle.get("status")

            if stop_current_event.is_set() or status == "stopped":
                if bundle.get("job_dir"):
                    shutil.rmtree(bundle["job_dir"], ignore_errors=True)
                continue

            if status == "filtered":
                continue

            if status == "failed":
                reason = bundle.get("reason") or "Failed after 3 retries"
                l_title = lesson.get("title") or f"Lesson {idx}"
                db.add_failed(
                    {
                        "platform": platform,
                        "course_id": course_id,
                        "batch_title": batch_title,
                        "subject_id": subject_id,
                        "subject_title": subject_title,
                        "chapter_id": chapter_id,
                        "chapter_title": chapter_title,
                        "lesson_id": str(lesson.get("id", "")),
                        "lesson_title": l_title,
                        "chat_id": dest_chat,
                        "reason": reason,
                    }
                )
                job_failures.append(f"• `{idx:02d}. {l_title[:45]}` ({reason[:45]})")
                continue

            ok = await upload_prepared_bundle(
                client,
                status_msg,
                dest_chat,
                platform,
                course_id,
                batch_title,
                subject_id,
                subject_title,
                chapter_id,
                chapter_title,
                lesson,
                idx,
                total,
                thread_id,
                bundle,
                ensure_header_cb=ensure_chapter_header,
            )
            if ok:
                uploaded += 1
    finally:
        if not prod_task.done():
            prod_task.cancel()
        while not prefetch_q.empty():
            leftover = prefetch_q.get_nowait()
            if leftover and isinstance(leftover[2], dict) and leftover[2].get("job_dir"):
                shutil.rmtree(leftover[2]["job_dir"], ignore_errors=True)

    await db.save(client, force=True)
    return uploaded


async def process_subject(
    client: Client,
    api,
    status_msg: Message | None,
    dest_chat: int,
    platform: str,
    course_id: str,
    batch_title: str,
    subject: dict,
    topics_enabled: bool,
    job_failures: list[str],
) -> int:
    subject_id = str(subject["id"])
    subject_title = subject.get("title") or f"Subject {subject_id}"
    chapters = await api.get_chapters(course_id, subject_id)

    if not chapters and subject.get("_is_combo"):
        sub_subjects = await api.get_subjects(subject_id)
        count = 0
        for sub in sub_subjects:
            if stop_current_event.is_set():
                break
            count += await process_subject(
                client,
                api,
                status_msg,
                dest_chat,
                platform,
                subject_id,
                subject_title,
                sub,
                topics_enabled,
                job_failures,
            )
        return count

    count = 0
    for ch in chapters:
        if stop_current_event.is_set():
            break
        count += await process_chapter(
            client,
            api,
            status_msg,
            dest_chat,
            platform,
            course_id,
            batch_title,
            subject_id,
            subject_title,
            str(ch["id"]),
            ch.get("title") or f"Chapter {ch['id']}",
            topics_enabled,
            job_failures,
        )
    return count


# ---------- Queue Worker & Auto-Watch ----------
async def enqueue_job(job: dict) -> int:
    queued_jobs_view.append(job)
    await job_queue.put(job)
    return len(queued_jobs_view)


async def queue_worker(client: Client):
    global current_job_info
    while True:
        job = await job_queue.get()
        if job in queued_jobs_view:
            queued_jobs_view.remove(job)
        current_job_info = job
        stop_current_event.clear()

        status_msg: Message | None = None
        notify_chat = job.get("notify_chat", OWNER_ID)
        is_auto = job.get("is_auto", False)
        job_failures: list[str] = []

        try:
            if not is_auto:
                status_msg = await safe_call(
                    client.send_message,
                    notify_chat,
                    f"🚀 **Pipeline Started:** {job['label']}\n🎯 Target Chat: `{job.get('chat_id', '')}`",
                )

            jtype = job["type"]
            uploaded = 0

            if jtype == "retry":
                failed_list = list(db.data["failed"])
                total = len(failed_list)
                mode = db.data["settings"].get("mode", "all")

                for i, fitem in enumerate(failed_list, start=1):
                    if stop_current_event.is_set():
                        break
                    api = get_client(fitem["platform"])
                    if not api:
                        continue

                    await safe_edit(
                        status_msg,
                        f"🔁 **Retrying ({i}/{total})...**\n🎬 `{fitem['lesson_title'][:60]}`",
                    )
                    lesson_dict = {"id": fitem["lesson_id"], "title": fitem["lesson_title"]}
                    bundle = await prepare_lesson_bundle(
                        api,
                        fitem["course_id"],
                        fitem["subject_id"],
                        fitem["chapter_id"],
                        lesson_dict,
                        i,
                        mode,
                    )
                    if bundle.get("status") != "ready":
                        job_failures.append(
                            f"• `{fitem['lesson_title'][:45]}` ({bundle.get('reason', 'Failed')[:40]})"
                        )
                        continue

                    t_en = db.get_batch_topics(fitem["platform"], fitem["course_id"])
                    thread_id = await get_or_create_topic(
                        client,
                        int(fitem["chat_id"]),
                        fitem["platform"],
                        fitem["course_id"],
                        fitem["subject_id"],
                        fitem["subject_title"],
                        t_en,
                    )
                    ok = await upload_prepared_bundle(
                        client,
                        status_msg,
                        int(fitem["chat_id"]),
                        fitem["platform"],
                        fitem["course_id"],
                        fitem["batch_title"],
                        fitem["subject_id"],
                        fitem["subject_title"],
                        fitem["chapter_id"],
                        fitem["chapter_title"],
                        lesson_dict,
                        i,
                        total,
                        thread_id,
                        bundle,
                    )
                    if ok:
                        uploaded += 1
            else:
                platform = job["platform"]
                api = get_client(platform)
                course_id = job["course_id"]
                batch_title = job["batch_title"]
                dest_chat = job["chat_id"]
                topics_enabled = db.get_batch_topics(platform, course_id)

                if jtype == "batch":
                    subjects = await api.get_subjects(course_id)
                    for subj in subjects:
                        if stop_current_event.is_set():
                            break
                        uploaded += await process_subject(
                            client,
                            api,
                            status_msg,
                            dest_chat,
                            platform,
                            course_id,
                            batch_title,
                            subj,
                            topics_enabled,
                            job_failures,
                        )
                elif jtype == "subject":
                    uploaded += await process_subject(
                        client,
                        api,
                        status_msg,
                        dest_chat,
                        platform,
                        course_id,
                        batch_title,
                        job["subject"],
                        topics_enabled,
                        job_failures,
                    )
                elif jtype == "chapter":
                    uploaded += await process_chapter(
                        client,
                        api,
                        status_msg,
                        dest_chat,
                        platform,
                        course_id,
                        batch_title,
                        job["subject_id"],
                        job["subject_title"],
                        job["chapter_id"],
                        job["chapter_title"],
                        topics_enabled,
                        job_failures,
                    )

            await db.save(client, force=True)

            if stop_current_event.is_set():
                await safe_edit(status_msg, f"🛑 **Stopped:** {job['label']}\n✅ Uploaded: `{uploaded}`")
            elif is_auto:
                if uploaded > 0:
                    await safe_call(
                        client.send_message,
                        OWNER_ID,
                        f"🔔 **Auto-Watch Update!**\n📚 {job['batch_title']}\n✅ `{uploaded}` naye lessons upload ho gaye (`{job['chat_id']}`).",
                    )
            else:
                await safe_edit(
                    status_msg,
                    f"✅ **Complete:** {job['label']}\n📦 Uploaded cleanly: `{uploaded}`\n⚠️ Pending Failed: `{len(db.data['failed'])}`",
                )

            if job_failures:
                preview = "\n".join(job_failures[:15])
                more = f"\n...aur {len(job_failures) - 15} aur items" if len(job_failures) > 15 else ""
                await safe_call(
                    client.send_message,
                    OWNER_ID,
                    f"⚠️ **Owner DM Error Report — {job['label']}**\n"
                    f"(Channel me koi error spam nahi bheja gaya hai)\n\n"
                    f"{preview}{more}\n\n"
                    f"Dobara try karne ke liye `/retry` bhejo.",
                )

        except Exception as e:
            err_text = f"❌ **Error in {job['label']}:**\n`{e}`"
            if status_msg:
                await safe_edit(status_msg, err_text)
            else:
                await safe_call(client.send_message, OWNER_ID, err_text)
        finally:
            current_job_info = None
            job_queue.task_done()


async def trigger_auto_watch_scan(is_manual: bool = False) -> int:
    count = 0
    for _, info in list(db.data["watched"].items()):
        platform = info["platform"]
        course_id = info["course_id"]
        dest_chat = db.get_batch_chat(platform, course_id)
        await enqueue_job(
            {
                "type": "batch",
                "platform": platform,
                "course_id": course_id,
                "batch_title": info["title"],
                "chat_id": dest_chat,
                "label": f"Auto-Watch: {info['title'][:40]}",
                "is_auto": not is_manual,
                "notify_chat": OWNER_ID,
            }
        )
        count += 1
    return count


async def auto_watch_loop():
    await asyncio.sleep(60)
    while True:
        hours = max(1, int(db.data["settings"].get("watch_hours", 4)))
        if db.data["watched"]:
            await trigger_auto_watch_scan(is_manual=False)
        await asyncio.sleep(hours * 3600)


# ---------- Browse Cache ----------
async def ensure_batches(platform: str, force: bool = False) -> list[dict]:
    if force or platform not in batches_cache:
        api = get_client(platform)
        items = await api.get_batches() if api else []
        batches_cache[platform] = items
        batches_by_id[platform] = {str(b["id"]): b for b in items if b.get("id")}
    return batches_cache[platform]


async def ensure_subjects(platform: str, course_id: str) -> list[dict]:
    key = f"{platform}:{course_id}"
    if key not in subjects_cache:
        api = get_client(platform)
        subjects_cache[key] = await api.get_subjects(course_id) if api else []
    return subjects_cache[key]


async def ensure_chapters(platform: str, course_id: str, subject_id: str) -> list[dict]:
    key = f"{platform}:{course_id}:{subject_id}"
    if key not in chapters_cache:
        api = get_client(platform)
        chapters_cache[key] = await api.get_chapters(course_id, subject_id) if api else []
    return chapters_cache[key]


# ---------- Bot Init & Commands ----------
app = Client(
    "studybee_pro_v3",
    api_id=API_ID,
    api_hash=API_HASH,
    bot_token=BOT_TOKEN,
    in_memory=True,
    workers=8,
)


def owner_only():
    return filters.user(OWNER_ID)


@app.on_message(filters.command("start") & ~owner_only())
async def deny_others(_, message: Message):
    await message.reply_text("Access Denied. Ye private bot hai.")


def platforms_keyboard():
    rows = []
    for key, info in PLATFORMS.items():
        icon = "🟢" if info["active"] else "🔒"
        rows.append([InlineKeyboardButton(f"{icon} {info['name']}", callback_data=f"pf:{key}")])
    return InlineKeyboardMarkup(rows)


@app.on_message(filters.command("start") & owner_only())
async def cmd_start(_, message: Message):
    s = db.data["settings"]
    await message.reply_text(
        "⚡ **StudyBee Pro Uploader v3.1 (RWA + Vidyagram + Next Toppers)**\n\n"
        f"🎯 **Default Chat:** `{s['default_chat']}`\n"
        f"🎬 **Mode:** `{s['mode'].upper()}` | 📂 **Global Topics:** `{'ON' if s['global_topics'] else 'OFF'}`\n"
        f"👀 **Watched Batches:** `{len(db.data['watched'])}` (Every `{s['watch_hours']}h`)\n"
        f"⚠️ **Failed Pending:** `{len(db.data['failed'])}`\n\n"
        "**Commands:**\n"
        "• `/search <naam>` — Sabhi active platforms me batch dhoondho\n"
        "• `/search nt abhay` | `/search vg aditya` | `/search rwa ssc`\n"
        "• `/testnt` | `/testvg` — Platform chain test\n"
        "• `/setchat <id>` / `/resetchat` — Upload chat set karo\n"
        "• `/mode all|video|pdf` — Media filter\n"
        "• `/setfooter <text|off>` — Caption footer\n"
        "• `/topics on|off` — Supergroup Topics mode\n"
        "• `/watched` / `/checknow` / `/watchinterval <h>`\n"
        "• `/queue` / `/clearqueue` / `/retry`\n"
        "• `/stop` / `/stopall` — Upload roko\n\n"
        "Neeche se Platform chuno:",
        reply_markup=platforms_keyboard(),
    )


@app.on_message(filters.command("search") & owner_only())
async def cmd_search(_, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text(
            "Use:\n• `/search abhay` (Sabhi platforms)\n• `/search nt nirbhay`\n• `/search vg railway`\n• `/search rwa ssc`"
        )
        return

    raw_q = parts[1].strip()
    tokens = raw_q.split(maxsplit=1)
    prefix = tokens[0].lower() if len(tokens) == 2 else ""

    if prefix in ("rwa", "vidyagram", "vg", "nt", "nexttoppers"):
        mapped = "vidyagram" if prefix == "vg" else ("nt" if prefix == "nexttoppers" else prefix)
        target_platforms = [mapped]
        q = tokens[1].strip().lower()
    else:
        target_platforms = [k for k, v in PLATFORMS.items() if v["active"]]
        q = raw_q.lower()

    status = await message.reply_text(f"🔍 Searching `{q}` ...")
    rows = []
    total_found = 0

    for pf in target_platforms:
        items = await ensure_batches(pf)
        matches = [b for b in items if q in (b.get("title") or "").lower()]
        total_found += len(matches)
        limit = 15 if len(target_platforms) == 1 else 6
        tag = platform_tag(pf)
        for b in matches[:limit]:
            bid = b.get("id", "")
            btitle = (b.get("title") or f"Batch {bid}")[:48]
            rows.append(
                [
                    InlineKeyboardButton(
                        f"[{tag}] {btitle}",
                        callback_data=f"b:{pf}:{bid}:0",
                    )
                ]
            )

    if not rows:
        await status.edit_text(f"❌ `{q}` ke liye koi batch nahi mila.")
        return

    await status.edit_text(
        f"🔍 **`{q}` ke {total_found} results (top {len(rows)}):**",
        reply_markup=InlineKeyboardMarkup(rows),
    )


@app.on_message(filters.command("testnt") & owner_only())
async def cmd_testnt(_, message: Message):
    msg = await message.reply_text("🧪 Testing Next Toppers full chain...")
    nt = get_client("nt")
    out = []
    try:
        batches = await nt.get_batches()
        out.append(f"Batches: {len(batches)}")
        for b in batches[:5]:
            subjs = await nt.get_subjects(b["id"])
            if subjs:
                out.append(f"Active Batch: {b}")
                out.append(f"Subjects ({len(subjs)}): {subjs[:3]}")
                chaps = await nt.get_chapters(b["id"], subjs[0]["id"])
                out.append(f"Chapters ({len(chaps)}): {chaps[:3]}")
                if chaps:
                    lessons = await nt.get_lessons(b["id"], subjs[0]["id"], chaps[0]["id"])
                    out.append(f"Lessons ({len(lessons)}): {lessons[:2]}")
                    if lessons:
                        play = await nt.get_lesson_play(
                            b["id"], lessons[0]["id"], subject_id=subjs[0]["id"], chapter_id=chaps[0]["id"]
                        )
                        out.append(f"Play Result:\n{json.dumps(play, ensure_ascii=False, indent=2)}")
                break
    except Exception as e:
        out.append(f"Error: {e}")

    buf = io.BytesIO("\n\n".join(out).encode("utf-8"))
    buf.name = "nt_test.txt"
    await msg.delete()
    await message.reply_document(buf, caption="Next Toppers full test report")


@app.on_message(filters.command("testvg") & owner_only())
async def cmd_testvg(_, message: Message):
    msg = await message.reply_text("🧪 Testing Vidyagram full chain...")
    vg = get_client("vidyagram")
    out = []
    try:
        batches = await vg.get_batches()
        out.append(f"Batches: {len(batches)}")
        if batches:
            b = batches[0]
            out.append(f"Sample Batch: {b}")
            subjs = await vg.get_subjects(b["id"])
            out.append(f"Subjects ({len(subjs)}): {subjs[:3]}")
            if subjs:
                chaps = await vg.get_chapters(b["id"], subjs[0]["id"])
                out.append(f"Chapters ({len(chaps)}): {chaps[:3]}")
                if chaps:
                    lessons = await vg.get_lessons(b["id"], subjs[0]["id"], chaps[0]["id"])
                    out.append(f"Lessons ({len(lessons)}): {lessons[:2]}")
                    if lessons:
                        play = await vg.get_lesson_play(
                            b["id"], lessons[0]["id"], subject_id=subjs[0]["id"], chapter_id=chaps[0]["id"]
                        )
                        out.append(f"Play Result:\n{json.dumps(play, ensure_ascii=False, indent=2)}")
    except Exception as e:
        out.append(f"Error: {e}")

    buf = io.BytesIO("\n\n".join(out).encode("utf-8"))
    buf.name = "vg_test.txt"
    await msg.delete()
    await message.reply_document(buf, caption="Vidyagram full test report")


@app.on_message(filters.command("scan") & owner_only())
async def cmd_scan(_, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text("Use: `/scan https://example.com/`")
        return
    url = parts[1].strip()
    msg = await message.reply_text(f"🔍 Scanning `{url}` ...")
    lines = [f"URL: {url}"]
    try:
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            )
        }
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=25.0) as c:
            r = await c.get(url)
            lines.append(f"Status: {r.status_code}")
            lines.append(f"Final URL: {r.url}")
            html = r.text
            scripts = [urljoin(str(r.url), s) for s in re.findall(r'<script[^>]+src=["\']([^"\']+)["\']', html)]
            pat = re.compile(r'https?://[^\s"\'<>`]+|/[a-zA-Z0-9_\-/]*?(?:api|batch|course|pw|study|stream|video)[^\s"\'<>`]*')
            found = set(pat.findall(html))
            for sc in scripts[:8]:
                try:
                    sr = await c.get(sc)
                    if sr.status_code == 200:
                        found.update(pat.findall(sr.text))
                except Exception:
                    pass
            lines.append("\n--- DETECTED ENDPOINTS ---")
            lines.extend(sorted(found)[:120])
            lines.append("\n--- HTML PREVIEW ---")
            lines.append(html[:1500])
    except Exception as e:
        lines.append(f"Error: {e}")

    buf = io.BytesIO("\n".join(lines).encode("utf-8"))
    buf.name = "scan_report.txt"
    await msg.delete()
    await message.reply_document(buf, caption="Scan report")


@app.on_message(filters.command("setchat") & owner_only())
async def cmd_setchat(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().lstrip("-").isdigit():
        await message.reply_text("Format: `/setchat -1001234567890`")
        return
    db.data["settings"]["default_chat"] = int(parts[1].strip())
    await db.save(client, force=True)
    await message.reply_text(f"✅ Default upload chat set: `{db.data['settings']['default_chat']}`")


@app.on_message(filters.command("resetchat") & owner_only())
async def cmd_resetchat(client: Client, message: Message):
    db.data["settings"]["default_chat"] = OWNER_ID
    await db.save(client, force=True)
    await message.reply_text(f"✅ Default chat wapas DM (`{OWNER_ID}`) set ho gaya.")


@app.on_message(filters.command("mode") & owner_only())
async def cmd_mode(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or parts[1].strip().lower() not in ("all", "video", "pdf"):
        await message.reply_text("Use: `/mode all`, `/mode video`, ya `/mode pdf`")
        return
    db.data["settings"]["mode"] = parts[1].strip().lower()
    await db.save(client, force=True)
    await message.reply_text(f"✅ Upload mode set: `{db.data['settings']['mode'].upper()}`")


@app.on_message(filters.command("setfooter") & owner_only())
async def cmd_footer(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text("Use: `/setfooter Powered by StudyBee` ya `/setfooter off`")
        return
    val = parts[1].strip()
    db.data["settings"]["footer"] = "" if val.lower() == "off" else val
    await db.save(client, force=True)
    await message.reply_text(
        "✅ Footer hata diya gaya." if not db.data["settings"]["footer"]
        else f"✅ Footer set:\n{db.data['settings']['footer']}"
    )


@app.on_message(filters.command("topics") & owner_only())
async def cmd_topics(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or parts[1].strip().lower() not in ("on", "off"):
        await message.reply_text("Use: `/topics on` ya `/topics off`")
        return
    db.data["settings"]["global_topics"] = parts[1].strip().lower() == "on"
    await db.save(client, force=True)
    await message.reply_text(f"✅ Global Topics: `{'ON' if db.data['settings']['global_topics'] else 'OFF'}`")


@app.on_message(filters.command("watchinterval") & owner_only())
async def cmd_watchinterval(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().isdigit() or int(parts[1].strip()) < 1:
        await message.reply_text("Use: `/watchinterval 4`")
        return
    db.data["settings"]["watch_hours"] = int(parts[1].strip())
    await db.save(client, force=True)
    await message.reply_text(f"✅ Auto-Watch interval: `{db.data['settings']['watch_hours']}h`")


@app.on_message(filters.command("watched") & owner_only())
async def cmd_watched(_, message: Message):
    if not db.data["watched"]:
        await message.reply_text("Abhi koi batch Auto-Watch par nahi hai.")
        return
    lines = ["👀 **Auto-Watched Batches:**\n"]
    for bkey, info in db.data["watched"].items():
        cid = db.get_batch_chat(info["platform"], info["course_id"])
        lines.append(f"• **{info['title'][:50]}** (`{bkey}`) → `{cid}`")
    await message.reply_text("\n".join(lines))


@app.on_message(filters.command("checknow") & owner_only())
async def cmd_checknow(_, message: Message):
    n = await trigger_auto_watch_scan(is_manual=True)
    await message.reply_text(
        "Koi watched batch nahi hai." if n == 0 else f"🔍 `{n}` watched batches queue me add ho gaye."
    )


@app.on_message(filters.command("retry") & owner_only())
async def cmd_retry(_, message: Message):
    if not db.data["failed"]:
        await message.reply_text("🎉 Koi failed item pending nahi hai!")
        return
    pos = await enqueue_job(
        {
            "type": "retry",
            "label": f"Retry {len(db.data['failed'])} Failed Items",
            "chat_id": "Saved Targets",
            "notify_chat": message.chat.id,
        }
    )
    await message.reply_text(f"🔁 `{len(db.data['failed'])}` failed items queued (Position #{pos}).")


@app.on_message(filters.command("queue") & owner_only())
async def cmd_queue(_, message: Message):
    lines = [
        f"▶️ **Running:** {current_job_info['label']}" if current_job_info else "💤 **Running:** Koi job nahi"
    ]
    if queued_jobs_view:
        lines.append(f"\n📋 **Pending Queue ({len(queued_jobs_view)}):**")
        for i, j in enumerate(queued_jobs_view, start=1):
            lines.append(f"{i}. {j['label']}")
    else:
        lines.append("\n📋 **Pending Queue:** Khali hai")
    await message.reply_text("\n".join(lines))


@app.on_message(filters.command("clearqueue") & owner_only())
async def cmd_clearqueue(_, message: Message):
    cleared = 0
    while not job_queue.empty():
        try:
            job_queue.get_nowait()
            job_queue.task_done()
            cleared += 1
        except Exception:
            break
    queued_jobs_view.clear()
    await message.reply_text(f"🧹 `{cleared}` pending jobs clear ho gaye.")


@app.on_message(filters.command("stop") & owner_only())
async def cmd_stop(_, message: Message):
    if current_job_info:
        stop_current_event.set()
        await message.reply_text("🛑 Current job roka ja raha hai...")
    else:
        await message.reply_text("Abhi koi upload nahi chal raha.")


@app.on_message(filters.command("stopall") & owner_only())
async def cmd_stopall(_, message: Message):
    while not job_queue.empty():
        try:
            job_queue.get_nowait()
            job_queue.task_done()
        except Exception:
            break
    queued_jobs_view.clear()
    if current_job_info:
        stop_current_event.set()
    await message.reply_text("🛑 Current job + puri queue rok di gayi.")


# ---------- Callbacks ----------
def build_batches_kb(platform: str, items: list[dict], page: int, per_page: int = 8):
    start, end = page * per_page, (page + 1) * per_page
    rows = [
        [
            InlineKeyboardButton(
                (b.get("title") or f"Batch {b['id']}")[:55],
                callback_data=f"b:{platform}:{b['id']}:0",
            )
        ]
        for b in items[start:end]
    ]
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"bp:{platform}:{page - 1}"))
    if end < len(items):
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"bp:{platform}:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton("🏠 Platforms", callback_data="home")])
    return InlineKeyboardMarkup(rows)


async def render_batch_view(cb: CallbackQuery, platform: str, course_id: str, page: int):
    await ensure_batches(platform)
    batch_title = (batches_by_id.get(platform, {}).get(course_id) or {}).get("title", f"Batch {course_id}")
    subjects = await ensure_subjects(platform, course_id)

    bkey = f"{platform}:{course_id}"
    is_watched = bkey in db.data["watched"]
    topics_on = db.get_batch_topics(platform, course_id)
    assigned_chat = db.get_batch_chat(platform, course_id)
    done_cnt = len(db.data["done"].get(db.done_key(platform, course_id, assigned_chat), []))

    per_page = 10
    start, end = page * per_page, (page + 1) * per_page

    rows = [
        [InlineKeyboardButton("⬇️ Queue FULL BATCH (Kram se)", callback_data=f"qb:{platform}:{course_id}")],
        [
            InlineKeyboardButton(
                f"👀 Auto-Watch: {'ON ✅' if is_watched else 'OFF'}",
                callback_data=f"wb:{platform}:{course_id}:{page}",
            ),
            InlineKeyboardButton(
                f"📂 Topics: {'ON ✅' if topics_on else 'OFF'}",
                callback_data=f"bt:{platform}:{course_id}:{page}",
            ),
        ],
        [
            InlineKeyboardButton(
                "📌 Bind Default Chat to This Batch",
                callback_data=f"bc:{platform}:{course_id}:{page}",
            )
        ],
    ]

    for s in subjects[start:end]:
        cnt = f" ({s['lessonCount']})" if s.get("lessonCount") else ""
        rows.append(
            [
                InlineKeyboardButton(
                    f"📖 {(s.get('title') or 'Subject')[:44]}{cnt}",
                    callback_data=f"s:{platform}:{course_id}:{s['id']}:0",
                )
            ]
        )

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"b:{platform}:{course_id}:{page - 1}"))
    if end < len(subjects):
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"b:{platform}:{course_id}:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton("🔙 All Batches", callback_data=f"bp:{platform}:0")])

    await safe_edit(
        cb.message,
        f"📚 **{batch_title}**\n"
        f"🎯 Target Chat: `{assigned_chat}` | ✅ Done: `{done_cnt}`\n\n"
        f"Subject chuno ya pura batch queue me lagao:",
        reply_markup=InlineKeyboardMarkup(rows),
    )


@app.on_callback_query()
async def handle_callbacks(client: Client, cb: CallbackQuery):
    if cb.from_user.id != OWNER_ID:
        await cb.answer("Access Denied!", show_alert=True)
        return

    parts = (cb.data or "").split(":")
    act = parts[0]

    if act == "home":
        await safe_edit(cb.message, "🏠 **Platform chuno:**", reply_markup=platforms_keyboard())
        await cb.answer()
        return

    if act == "pf":
        platform = parts[1]
        info = PLATFORMS.get(platform)
        if not info or not info["active"]:
            await cb.answer("Ye platform jaldi add hoga!", show_alert=True)
            return
        await cb.answer("Batches load ho rahe hain...")
        items = await ensure_batches(platform, force=True)
        await safe_edit(
            cb.message,
            f"📚 **{info['name']} — {len(items)} Batches (Page 1):**",
            reply_markup=build_batches_kb(platform, items, 0),
        )
        return

    if act == "bp":
        platform, page = parts[1], int(parts[2])
        items = await ensure_batches(platform)
        await safe_edit(
            cb.message,
            f"📚 **{PLATFORMS[platform]['name']} — {len(items)} Batches (Page {page + 1}):**",
            reply_markup=build_batches_kb(platform, items, page),
        )
        await cb.answer()
        return

    if act == "b":
        platform, course_id, page = parts[1], parts[2], int(parts[3])
        await cb.answer("Subjects load ho rahe hain...")
        await render_batch_view(cb, platform, course_id, page)
        return

    if act == "wb":
        platform, course_id, page = parts[1], parts[2], int(parts[3])
        bkey = f"{platform}:{course_id}"
        if bkey in db.data["watched"]:
            del db.data["watched"][bkey]
            await cb.answer("Auto-Watch OFF.")
        else:
            title = (batches_by_id.get(platform, {}).get(course_id) or {}).get("title", f"Batch {course_id}")
            db.data["watched"][bkey] = {"platform": platform, "course_id": course_id, "title": title}
            await cb.answer("Auto-Watch ON!", show_alert=True)
        await db.save(client, force=True)
        await render_batch_view(cb, platform, course_id, page)
        return

    if act == "bt":
        platform, course_id, page = parts[1], parts[2], int(parts[3])
        new_state = db.toggle_batch_topics(platform, course_id)
        await db.save(client, force=True)
        await cb.answer(f"Topics {'ON' if new_state else 'OFF'}.")
        await render_batch_view(cb, platform, course_id, page)
        return

    if act == "bc":
        platform, course_id, page = parts[1], parts[2], int(parts[3])
        default_chat = db.data["settings"]["default_chat"]
        db.set_batch_chat(platform, course_id, default_chat)
        await db.save(client, force=True)
        await cb.answer(f"Bound to {default_chat}!", show_alert=True)
        await render_batch_view(cb, platform, course_id, page)
        return

    if act == "s":
        platform, course_id, subject_id, page = parts[1], parts[2], parts[3], int(parts[4])
        await cb.answer("Chapters load ho rahe hain...")
        subjects = await ensure_subjects(platform, course_id)
        subj = next((x for x in subjects if str(x["id"]) == subject_id), None)
        subj_title = (subj or {}).get("title", f"Subject {subject_id}")

        chapters = await ensure_chapters(platform, course_id, subject_id)
        if not chapters and subj and subj.get("_is_combo"):
            batches_by_id.setdefault(platform, {})[subject_id] = {"id": subject_id, "title": subj_title}
            await render_batch_view(cb, platform, subject_id, 0)
            return

        if not chapters:
            await cb.answer("Is subject me koi chapter nahi mila.", show_alert=True)
            return

        per_page = 12
        start, end = page * per_page, (page + 1) * per_page
        rows = [
            [
                InlineKeyboardButton(
                    "⬇️ Queue FULL SUBJECT (Kram se)",
                    callback_data=f"qs:{platform}:{course_id}:{subject_id}",
                )
            ]
        ]
        for ch in chapters[start:end]:
            cnt = f" ({ch['lessonCount']})" if ch.get("lessonCount") else ""
            rows.append(
                [
                    InlineKeyboardButton(
                        f"📂 {(ch.get('title') or 'Chapter')[:44]}{cnt}",
                        callback_data=f"qc:{platform}:{course_id}:{subject_id}:{ch['id']}",
                    )
                ]
            )
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"s:{platform}:{course_id}:{subject_id}:{page - 1}"))
        if end < len(chapters):
            nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"s:{platform}:{course_id}:{subject_id}:{page + 1}"))
        if nav:
            rows.append(nav)
        rows.append([InlineKeyboardButton("🔙 Subjects", callback_data=f"b:{platform}:{course_id}:0")])

        await safe_edit(
            cb.message,
            f"📖 **{subj_title}**\n\nChapter chuno ya pura subject queue me lagao:",
            reply_markup=InlineKeyboardMarkup(rows),
        )
        return

    if act in ("qb", "qs", "qc"):
        platform, course_id = parts[1], parts[2]
        await ensure_batches(platform)
        batch_title = (batches_by_id.get(platform, {}).get(course_id) or {}).get("title", f"Batch {course_id}")
        dest_chat = db.get_batch_chat(platform, course_id)
        tag = platform_tag(platform)

        if act == "qb":
            pos = await enqueue_job(
                {
                    "type": "batch",
                    "platform": platform,
                    "course_id": course_id,
                    "batch_title": batch_title,
                    "chat_id": dest_chat,
                    "label": f"[{tag}] Batch: {batch_title[:40]}",
                    "notify_chat": cb.message.chat.id,
                }
            )
            await cb.answer(f"Queue me add ho gaya! (#{pos})", show_alert=True)
            return

        if act == "qs":
            subject_id = parts[3]
            subjects = await ensure_subjects(platform, course_id)
            subj = next(
                (x for x in subjects if str(x["id"]) == subject_id),
                {"id": subject_id, "title": f"Subject {subject_id}"},
            )
            pos = await enqueue_job(
                {
                    "type": "subject",
                    "platform": platform,
                    "course_id": course_id,
                    "batch_title": batch_title,
                    "subject": subj,
                    "chat_id": dest_chat,
                    "label": f"[{tag}] Subject: {(subj.get('title') or subject_id)[:40]}",
                    "notify_chat": cb.message.chat.id,
                }
            )
            await cb.answer(f"Subject queued! (#{pos})", show_alert=True)
            return

        if act == "qc":
            subject_id, chapter_id = parts[3], parts[4]
            subjects = await ensure_subjects(platform, course_id)
            subj_title = next(
                (x.get("title") for x in subjects if str(x["id"]) == subject_id),
                f"Subject {subject_id}",
            )
            chapters = await ensure_chapters(platform, course_id, subject_id)
            ch_title = next(
                (c.get("title") for c in chapters if str(c["id"]) == chapter_id),
                f"Chapter {chapter_id}",
            )
            pos = await enqueue_job(
                {
                    "type": "chapter",
                    "platform": platform,
                    "course_id": course_id,
                    "batch_title": batch_title,
                    "subject_id": subject_id,
                    "subject_title": subj_title,
                    "chapter_id": chapter_id,
                    "chapter_title": ch_title,
                    "chat_id": dest_chat,
                    "label": f"[{tag}] Chapter: {ch_title[:40]}",
                    "notify_chat": cb.message.chat.id,
                }
            )
            await cb.answer(f"Chapter queued! (#{pos})", show_alert=True)
            return


async def main():
    await app.start()
    await db.load(app)
    worker = asyncio.create_task(queue_worker(app))
    watcher = asyncio.create_task(auto_watch_loop())
    print("StudyBee Pro Bot v3.1 (RWA + Vidyagram + NextToppers) Started!")
    await idle()
    worker.cancel()
    watcher.cancel()
    await app.stop()


if __name__ == "__main__":
    threading.Thread(target=start_health_server, daemon=True).start()
    app.run(main())
