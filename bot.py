import asyncio
import io
import json
import os
import re
import shutil
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer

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

BOT_TOKEN = os.environ["BOT_TOKEN"].strip()
API_ID = int(os.environ["API_ID"].strip())
API_HASH = os.environ["API_HASH"].strip()
OWNER_ID = int(os.environ["OWNER_ID"].strip())

_db_env = os.environ.get("DB_CHANNEL_ID", "").strip()
DB_CHANNEL_ID = int(_db_env) if _db_env.lstrip("-").isdigit() else None

DOWNLOAD_ROOT = (
    "/dev/shm/studybee_dl"
    if (os.path.isdir("/dev/shm") and shutil.disk_usage("/dev/shm").free > 2 * 1024**3)
    else "downloads"
)
os.makedirs(DOWNLOAD_ROOT, exist_ok=True)
BOT_START_TS = time.time()

db = TelegramDB(DB_CHANNEL_ID, OWNER_ID)

job_queue: asyncio.Queue = asyncio.Queue()
queued_jobs_view: list[dict] = []
current_job_info: dict | None = None
stop_current_event = asyncio.Event()
yield_auto_event = asyncio.Event()

batches_cache: dict[str, list[dict]] = {}
batches_by_id: dict[str, dict[str, dict]] = {}
subjects_cache: dict[str, list[dict]] = {}
chapters_cache: dict[str, list[dict]] = {}

cdn_http: httpx.AsyncClient | None = None


def get_cdn_http() -> httpx.AsyncClient:
    global cdn_http
    if cdn_http is None or cdn_http.is_closed:
        cdn_http = httpx.AsyncClient(
            http2=True,
            timeout=60.0,
            follow_redirects=True,
            limits=httpx.Limits(max_connections=128, max_keepalive_connections=64),
        )
    return cdn_http


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"StudyBee Turbo v5.1 Colab (480p Fast Engine) Running!")

    def log_message(self, format, *args):
        return


def start_health_server():
    port = int(os.environ.get("PORT", 10000))
    HTTPServer(("0.0.0.0", port), HealthHandler).serve_forever()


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


def fmt_uptime(seconds: float) -> str:
    s = int(seconds)
    d, s = divmod(s, 86400)
    h, s = divmod(s, 3600)
    m, s = divmod(s, 60)
    if d:
        return f"{d}d {h}h {m}m"
    if h:
        return f"{h}h {m}m {s}s"
    return f"{m}m {s}s"


def apply_footer(text: str) -> str:
    footer = (db.data["settings"].get("footer") or "").strip()
    full = f"{text}\n\n{footer}" if footer else text
    return full[:1020]


def is_abort_requested() -> bool:
    return stop_current_event.is_set() or yield_auto_event.is_set()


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


async def stream_download(url: str, dest_path: str) -> bool:
    try:
        client = get_cdn_http()
        async with client.stream("GET", url) as resp:
            if resp.status_code != 200:
                return False
            with open(dest_path, "wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=1048576):
                    if stop_current_event.is_set():
                        return False
                    f.write(chunk)
        return os.path.exists(dest_path) and os.path.getsize(dest_path) > 0
    except Exception:
        return False


def _attach_query(url: str, base_query: str) -> str:
    if not base_query:
        return url
    if not any(k in base_query for k in ("Policy=", "Signature=", "Key-Pair-Id=", "token=", "hdnts=")):
        return url
    if any(k in url for k in ("Policy=", "Signature=", "token=", "hdnts=")):
        return url
    sep = "&" if "?" in url else "?"
    return f"{url}{sep}{base_query}"


async def is_valid_video_file(path: str) -> bool:
    if not path or not os.path.exists(path):
        return False
    if os.path.getsize(path) < 30 * 1024:
        return False
    dur, w, h = await get_video_meta(path)
    return dur > 0 or (w > 0 and h > 0)


def _pick_variant_uri(master_text: str, quality: str) -> str | None:
    lines = [ln.strip() for ln in master_text.splitlines() if ln.strip()]
    variants = []
    for i, ln in enumerate(lines):
        if ln.startswith("#EXT-X-STREAM-INF:") and i + 1 < len(lines):
            nxt = lines[i + 1]
            if nxt.startswith("#"):
                continue
            m_res = re.search(r"RESOLUTION=\d+x(\d+)", ln)
            m_bw = re.search(r"BANDWIDTH=(\d+)", ln)
            height = int(m_res.group(1)) if m_res else 0
            bw = int(m_bw.group(1)) if m_bw else 0
            variants.append((height, bw, nxt))

    if not variants:
        return None

    variants.sort(key=lambda x: (x[0], x[1]))
    cap = {"360p": 360, "480p": 480, "720p": 720, "1080p": 1080}.get(quality)
    if cap:
        under = [v for v in variants if 0 < v[0] <= cap]
        if under:
            return under[-1][2]
        return variants[0][2]
    return variants[-1][2]


DEFAULT_STREAM_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
}


async def fast_parallel_hls_download(
    master_url: str,
    out_path: str,
    work_dir: str,
    quality: str,
    headers: dict | None = None,
) -> bool:
    seg_dir = os.path.join(work_dir, "segs")
    os.makedirs(seg_dir, exist_ok=True)
    client = get_cdn_http()
    req_headers = {**DEFAULT_STREAM_HEADERS, **(headers or {})}
    base_query = urllib.parse.urlsplit(master_url).query

    try:
        r_master = await client.get(master_url, headers=req_headers)
        if r_master.status_code != 200:
            return False
        master_text = r_master.text
        if "#EXTM3U" not in master_text:
            return False

        chosen_uri = _pick_variant_uri(master_text, quality)
        if chosen_uri:
            playlist_url = _attach_query(
                urllib.parse.urljoin(master_url, chosen_uri), base_query
            )
            r_pl = await client.get(playlist_url, headers=req_headers)
            if r_pl.status_code != 200:
                return False
            pl_text = r_pl.text
        else:
            playlist_url = master_url
            pl_text = master_text

        if "#EXT-X-KEY" in pl_text:
            return False

        seg_urls = [
            _attach_query(urllib.parse.urljoin(playlist_url, ln.strip()), base_query)
            for ln in pl_text.splitlines()
            if ln.strip() and not ln.strip().startswith("#")
        ]
        if not seg_urls:
            return False

        sem = asyncio.Semaphore(40)
        seg_paths = [os.path.join(seg_dir, f"s_{i:05d}.ts") for i in range(len(seg_urls))]

        async def fetch_seg(idx: int, s_url: str) -> bool:
            dest = seg_paths[idx]
            async with sem:
                for attempt in range(3):
                    if stop_current_event.is_set():
                        return False
                    try:
                        resp = await client.get(s_url, headers=req_headers)
                        if resp.status_code == 200 and resp.content:
                            with open(dest, "wb") as f:
                                f.write(resp.content)
                            return True
                    except Exception:
                        pass
                    await asyncio.sleep(0.35 * (attempt + 1))
            return False

        results = await asyncio.gather(*(fetch_seg(i, u) for i, u in enumerate(seg_urls)))
        if not all(results) or stop_current_event.is_set():
            return False

        joined_ts = os.path.join(seg_dir, "joined.ts")
        with open(joined_ts, "wb") as out_f:
            for sp in seg_paths:
                with open(sp, "rb") as in_f:
                    shutil.copyfileobj(in_f, out_f, length=1048576)

        code, _ = await run_cmd(
            [
                "ffmpeg",
                "-y",
                "-loglevel",
                "error",
                "-i",
                joined_ts,
                "-c",
                "copy",
                "-bsf:a",
                "aac_adtstoasc",
                "-movflags",
                "+faststart",
                out_path,
            ]
        )
        return code == 0 and await is_valid_video_file(out_path)
    except Exception:
        return False
    finally:
        shutil.rmtree(seg_dir, ignore_errors=True)


async def download_video(
    video_info: dict, out_path: str, work_dir: str
) -> tuple[bool, str]:
    provider = (video_info.get("provider") or "").lower()
    quality = db.data["settings"].get("quality", "480p")
    cap_h = {"360p": 360, "480p": 480, "720p": 720, "1080p": 1080}.get(quality, 1080)
    req_headers = {**DEFAULT_STREAM_HEADERS, **(video_info.get("headers") or {})}

    if provider == "youtube" and video_info.get("youtubeId"):
        yt_url = f"https://www.youtube.com/watch?v={video_info['youtubeId']}"
        cmd = [
            "yt-dlp",
            "-q",
            "--no-warnings",
            "-N",
            "8",
            "-f",
            f"bestvideo[height<={cap_h}][ext=mp4]+bestaudio[ext=m4a]/best[height<={cap_h}][ext=mp4]/best",
            "--merge-output-format",
            "mp4",
            "-o",
            out_path,
            yt_url,
        ]
        code, err = await run_cmd(cmd)
        if code == 0 and await is_valid_video_file(out_path):
            return True, ""
        return False, err[:160] or "YouTube download failed"

    direct_q_map = video_info.get("direct_qualities") or {}
    if isinstance(direct_q_map, dict) and quality in direct_q_map:
        raw_mp4 = os.path.join(work_dir, "raw_direct.bin")
        if await stream_download(direct_q_map[quality], raw_mp4):
            code, _ = await run_cmd(
                [
                    "ffmpeg",
                    "-y",
                    "-loglevel",
                    "error",
                    "-i",
                    raw_mp4,
                    "-c",
                    "copy",
                    "-movflags",
                    "+faststart",
                    out_path,
                ]
            )
            if os.path.exists(raw_mp4):
                os.remove(raw_mp4)
            if code == 0 and await is_valid_video_file(out_path):
                return True, ""

    raw_url = video_info.get("url") or ""
    proxy_url = video_info.get("proxy_url") or ""
    if not raw_url:
        return False, "No video URL"

    candidates = [raw_url]
    if proxy_url and proxy_url != raw_url:
        candidates.append(proxy_url)

    last_err = "Stream failed"
    for cand in candidates:
        if stop_current_event.is_set():
            return False, "Stopped"

        if await fast_parallel_hls_download(cand, out_path, work_dir, quality, headers=req_headers):
            return True, ""

        if stop_current_event.is_set():
            return False, "Stopped"

        yt_cmd = [
            "yt-dlp",
            "-q",
            "--no-warnings",
            "--user-agent",
            req_headers["User-Agent"],
        ]
        if req_headers.get("Referer"):
            yt_cmd.extend(["--referer", req_headers["Referer"]])
        if req_headers.get("Origin"):
            yt_cmd.extend(["--add-header", f"Origin:{req_headers['Origin']}"])

        yt_cmd.extend(
            [
                "-N",
                "24",
                "--retries",
                "4",
                "--fragment-retries",
                "4",
                "-f",
                f"bestvideo[height<={cap_h}]+bestaudio/best[height<={cap_h}]/best",
                "--merge-output-format",
                "mp4",
                "-o",
                out_path,
                cand,
            ]
        )
        code, err = await run_cmd(yt_cmd)
        if code == 0 and await is_valid_video_file(out_path):
            return True, ""

        if os.path.exists(out_path):
            os.remove(out_path)
        clean_err = re.sub(r"^ERROR:\s*\[[^\]]+\]\s*[^:]+:\s*", "", err.strip()).strip()
        if clean_err:
            last_err = clean_err[:160]

    if not any(ext in raw_url.lower() for ext in (".m3u8", ".mpd", "download-lecture")):
        if await stream_download(raw_url, out_path) and await is_valid_video_file(out_path):
            return True, ""
        if os.path.exists(out_path):
            os.remove(out_path)
    return False, last_err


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

    clean_title = (subject_title or f"Subject {subject_id}").strip()[:120]
    try:
        http = get_cdn_http()
        resp = await http.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/createForumTopic",
            json={"chat_id": int(dest_chat), "name": clean_title},
        )
        data = resp.json()
        if data.get("ok") and data.get("result", {}).get("message_thread_id"):
            thread_id = int(data["result"]["message_thread_id"])
            db.data["topics"][tkey] = thread_id
            await db.save(client, force=True)
            return thread_id
        err_desc = data.get("description") or str(data)
        print(f"[TOPIC ERROR] {clean_title}: {err_desc}")
        await safe_call(client.send_message, OWNER_ID, f"⚠️ **Topic Create Failed ({clean_title}):** `{err_desc}`")
    except Exception as e:
        print(f"[TOPIC EXCEPTION] {clean_title}: {e}")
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
    except Exception:
        pass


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
        if is_abort_requested():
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
                await asyncio.sleep(2 * attempt)
                continue
            break

        video_info = play_data.get("video") or {}
        pdfs = play_data.get("pdfs") or []

        has_video = bool(video_info.get("url") or video_info.get("youtubeId"))
        has_pdf = any(p.get("url") for p in pdfs if isinstance(p, dict))

        if not has_video and not has_pdf:
            last_reason = "No video/pdf links"
            if attempt < 3:
                await asyncio.sleep(2 * attempt)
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
            ok, err_msg = await download_video(video_info, vid_path, job_dir)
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
                if is_abort_requested():
                    attempt_ok = False
                    break
                pdf_url = pdf.get("url")
                if not pdf_url:
                    continue
                pdf_title = pdf.get("title") or lesson_title
                suffix = f"_part{p_idx}" if len(pdfs) > 1 else ""
                pdf_filename = f"{idx:02d}_{sanitize_filename(pdf_title)}{suffix}.pdf"
                pdf_path = os.path.join(job_dir, pdf_filename)

                if not await stream_download(pdf_url, pdf_path):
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
        if attempt < 3 and not is_abort_requested():
            await asyncio.sleep(3 * attempt)

    shutil.rmtree(job_dir, ignore_errors=True)
    return {"status": "failed", "reason": last_reason}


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
    lesson_range: tuple[int, int] | None = None,
) -> int:
    lessons = await api.get_lessons(course_id, subject_id, chapter_id)
    if not lessons:
        return 0

    total = len(lessons)
    pending = []
    for i, l in enumerate(lessons, start=1):
        if lesson_range and not (lesson_range[0] <= i <= lesson_range[1]):
            continue
        if not db.is_done(platform, course_id, dest_chat, str(l.get("id", ""))):
            pending.append((i, l))

    if not pending:
        return 0

    thread_id = await get_or_create_topic(
        client, dest_chat, platform, course_id, subject_id, subject_title, topics_enabled
    )
    thread_kw = {"message_thread_id": thread_id} if thread_id else {}
    header_sent = {"done": False}
    mode = db.data["settings"].get("mode", "all")
    quality = db.data["settings"].get("quality", "480p")
    worker_count = max(1, min(6, int(db.data["settings"].get("workers", 4))))

    async def ensure_chapter_header():
        if header_sent["done"]:
            return
        header_sent["done"] = True
        header_msg = await safe_call(
            client.send_message,
            dest_chat,
            f"━━━━━━━━━━━━━━━━━━━━\n"
            f"📂 **Chapter: {chapter_title}**\n"
            f"📖 {subject_title}  •  🎬 {total} Lectures ({quality.upper()})\n"
            f"━━━━━━━━━━━━━━━━━━━━",
            **thread_kw,
        )
        jump_link = build_jump_link(dest_chat, header_msg.id, thread_id)
        await update_pinned_index(
            client, dest_chat, platform, course_id, batch_title, subject_title, chapter_title, jump_link
        )

    dl_sem = asyncio.Semaphore(worker_count)
    turn_events = [asyncio.Event() for _ in range(len(pending) + 1)]
    turn_events[0].set()
    stats = {"uploaded": 0, "last_ui": 0.0}

    async def worker_task(pos: int, idx: int, lesson: dict):
        bundle = {"status": "stopped"}
        try:
            while db.data["settings"].get("paused") and not is_abort_requested():
                await asyncio.sleep(2)

            async with dl_sem:
                if not is_abort_requested():
                    now = time.time()
                    if now - stats["last_ui"] > 4.5:
                        stats["last_ui"] = now
                        await safe_edit(
                            status_msg,
                            f"⚡ **Turbo v5.1 Colab ({worker_count}x Parallel | {quality.upper()})**\n"
                            f"📂 {chapter_title[:42]}\n"
                            f"📥 Downloading `{idx}/{total}` | ✅ Uploaded: `{stats['uploaded']}`\n"
                            f"⏸ `/pause` | 🛑 `/stop`",
                        )
                    bundle = await prepare_lesson_bundle(
                        api, course_id, subject_id, chapter_id, lesson, idx, mode
                    )

            await turn_events[pos].wait()

            while db.data["settings"].get("paused") and not is_abort_requested():
                await asyncio.sleep(2)

            if stop_current_event.is_set() or bundle.get("status") in ("stopped", "filtered"):
                return

            lesson_id = str(lesson.get("id", ""))
            lesson_title = lesson.get("title") or f"Lesson {idx}"

            if bundle.get("status") == "failed":
                reason = bundle.get("reason") or "Failed after 3 retries"
                db.add_failed(
                    {
                        "platform": platform,
                        "course_id": course_id,
                        "batch_title": batch_title,
                        "subject_id": subject_id,
                        "subject_title": subject_title,
                        "chapter_id": chapter_id,
                        "chapter_title": chapter_title,
                        "lesson_id": lesson_id,
                        "lesson_title": lesson_title,
                        "chat_id": dest_chat,
                        "reason": reason,
                    }
                )
                job_failures.append(f"• `{idx:02d}. {lesson_title[:45]}` ({reason[:40]})")
                return

            await ensure_chapter_header()

            vid_count = 0
            pdf_count = 0
            total_bytes = 0

            vid_path = bundle.get("vid_path")
            if vid_path and os.path.exists(vid_path):
                fsize = os.path.getsize(vid_path)
                size_mb = fsize / (1024 * 1024)
                caption = apply_footer(
                    f"🎬 **{idx:02d}. {lesson_title}**\n\n"
                    f"📂 {chapter_title}  •  📖 {subject_title}\n"
                    f"📚 {batch_title} ({quality.upper()})"
                )
                if size_mb > 1990:
                    await safe_call(
                        client.send_message,
                        OWNER_ID,
                        f"⚠️ **2GB Limit Skip:** `{lesson_title}` ({size_mb:.0f} MB)",
                    )
                else:
                    await safe_call(
                        client.send_video,
                        chat_id=dest_chat,
                        video=vid_path,
                        caption=caption,
                        duration=bundle.get("dur", 0),
                        width=bundle.get("w", 0),
                        height=bundle.get("h", 0),
                        thumb=bundle.get("thumb_path"),
                        file_name=bundle.get("vid_name") or "lecture.mp4",
                        supports_streaming=True,
                        **thread_kw,
                    )
                    vid_count += 1
                    total_bytes += fsize

            for pitem in bundle.get("pdfs") or []:
                if stop_current_event.is_set():
                    break
                ppath = pitem["path"]
                if os.path.exists(ppath):
                    psize = os.path.getsize(ppath)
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
                    pdf_count += 1
                    total_bytes += psize

            db.mark_done(platform, course_id, dest_chat, lesson_id)
            db.remove_failed(platform, course_id, lesson_id, dest_chat)
            db.add_stat(videos=vid_count, pdfs=pdf_count, size_bytes=total_bytes)
            stats["uploaded"] += 1
            await db.save(client, force=False)
        finally:
            if isinstance(bundle, dict) and bundle.get("job_dir"):
                shutil.rmtree(bundle["job_dir"], ignore_errors=True)
            turn_events[pos + 1].set()

    tasks = [
        asyncio.create_task(worker_task(pos, idx, lesson))
        for pos, (idx, lesson) in enumerate(pending)
    ]
    await asyncio.gather(*tasks)
    await db.save(client, force=True)
    return stats["uploaded"]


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
            if is_abort_requested():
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
        if is_abort_requested():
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


async def enqueue_job(job: dict) -> int:
    is_auto = bool(job.get("is_auto"))
    if not is_auto:
        queued_jobs_view.insert(0, job)
        if current_job_info and current_job_info.get("is_auto"):
            yield_auto_event.set()
    else:
        queued_jobs_view.append(job)
    await job_queue.put(job)
    return len(queued_jobs_view)


async def queue_worker(client: Client):
    global current_job_info
    while True:
        if queued_jobs_view and any(not j.get("is_auto") for j in queued_jobs_view):
            manual_idx = next(i for i, j in enumerate(queued_jobs_view) if not j.get("is_auto"))
            target_job = queued_jobs_view.pop(manual_idx)
            drained = []
            while not job_queue.empty():
                try:
                    item = job_queue.get_nowait()
                    job_queue.task_done()
                    if item is not target_job:
                        drained.append(item)
                except Exception:
                    break
            for item in drained:
                await job_queue.put(item)
            job = target_job
        else:
            job = await job_queue.get()
            if job in queued_jobs_view:
                queued_jobs_view.remove(job)
            job_queue.task_done()

        current_job_info = job
        stop_current_event.clear()
        yield_auto_event.clear()

        status_msg: Message | None = None
        notify_chat = job.get("notify_chat", OWNER_ID)
        is_auto = bool(job.get("is_auto", False))
        job_failures: list[str] = []
        t_start = time.time()

        try:
            if not is_auto:
                q_now = db.data["settings"].get("quality", "480p").upper()
                w_now = db.data["settings"].get("workers", 4)
                status_msg = await safe_call(
                    client.send_message,
                    notify_chat,
                    f"🚀 **Turbo v5.1 Colab Started:** {job['label']}\n"
                    f"🎯 Target: `{job.get('chat_id', '')}` | 🎞 `{q_now}` | ⚙️ `{w_now}x`",
                )

            jtype = job["type"]
            uploaded = 0

            if jtype == "retry":
                failed_list = list(db.data["failed"])
                total = len(failed_list)
                mode = db.data["settings"].get("mode", "all")

                for i, fitem in enumerate(failed_list, start=1):
                    if is_abort_requested():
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
                    thread_kw = {"message_thread_id": thread_id} if thread_id else {}
                    try:
                        vid_path = bundle.get("vid_path")
                        if vid_path and os.path.exists(vid_path):
                            await safe_call(
                                client.send_video,
                                chat_id=int(fitem["chat_id"]),
                                video=vid_path,
                                caption=apply_footer(
                                    f"🎬 **{i:02d}. {fitem['lesson_title']}**\n\n"
                                    f"📂 {fitem['chapter_title']}  •  📖 {fitem['subject_title']}\n"
                                    f"📚 {fitem['batch_title']}"
                                ),
                                duration=bundle.get("dur", 0),
                                width=bundle.get("w", 0),
                                height=bundle.get("h", 0),
                                thumb=bundle.get("thumb_path"),
                                file_name=bundle.get("vid_name") or "lecture.mp4",
                                supports_streaming=True,
                                **thread_kw,
                            )
                        for pitem in bundle.get("pdfs") or []:
                            if os.path.exists(pitem["path"]):
                                await safe_call(
                                    client.send_document,
                                    chat_id=int(fitem["chat_id"]),
                                    document=pitem["path"],
                                    caption=apply_footer(f"📄 **{i:02d}. {pitem['title']}**"),
                                    file_name=pitem["filename"],
                                    **thread_kw,
                                )
                        db.mark_done(
                            fitem["platform"],
                            fitem["course_id"],
                            int(fitem["chat_id"]),
                            fitem["lesson_id"],
                        )
                        db.remove_failed(
                            fitem["platform"],
                            fitem["course_id"],
                            fitem["lesson_id"],
                            int(fitem["chat_id"]),
                        )
                        uploaded += 1
                    finally:
                        if bundle.get("job_dir"):
                            shutil.rmtree(bundle["job_dir"], ignore_errors=True)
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
                        if is_abort_requested():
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
                        lesson_range=job.get("lesson_range"),
                    )

            await db.save(client, force=True)
            elapsed_min = (time.time() - t_start) / 60.0

            if is_auto and yield_auto_event.is_set() and not stop_current_event.is_set():
                queued_jobs_view.append(job)
                await job_queue.put(job)
            elif stop_current_event.is_set():
                await safe_edit(
                    status_msg, f"🛑 **Stopped:** {job['label']}\n✅ Uploaded: `{uploaded}`"
                )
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
                    f"✅ **Complete:** {job['label']}\n"
                    f"📦 Uploaded: `{uploaded}` lessons in `{elapsed_min:.1f} min`\n"
                    f"⚠️ Pending Failed: `{len(db.data['failed'])}`",
                )

            if job_failures:
                preview = "\n".join(job_failures[:15])
                more = f"\n...aur {len(job_failures) - 15} items" if len(job_failures) > 15 else ""
                await safe_call(
                    client.send_message,
                    OWNER_ID,
                    f"⚠️ **Owner DM Error Report — {job['label']}**\n\n{preview}{more}\n\nRetry ke liye `/retry` bhejo.",
                )

        except Exception as e:
            err_text = f"❌ **Error in {job['label']}:**\n`{e}`"
            if status_msg:
                await safe_edit(status_msg, err_text)
            else:
                await safe_call(client.send_message, OWNER_ID, err_text)
        finally:
            current_job_info = None
            yield_auto_event.clear()


async def trigger_auto_watch_scan(is_manual: bool = False) -> int:
    if not is_manual and (current_job_info is not None or bool(queued_jobs_view)):
        return 0
    existing_auto_keys = {
        f"{j.get('platform')}:{j.get('course_id')}"
        for j in queued_jobs_view
        if j.get("is_auto")
    }
    count = 0
    for _, info in list(db.data["watched"].items()):
        platform = info["platform"]
        course_id = info["course_id"]
        if f"{platform}:{course_id}" in existing_auto_keys:
            continue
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
    await asyncio.sleep(180)
    while True:
        hours = max(1, int(db.data["settings"].get("watch_hours", 4)))
        if db.data["watched"] and current_job_info is None and not queued_jobs_view:
            await trigger_auto_watch_scan(is_manual=False)
        await asyncio.sleep(hours * 3600)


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


app = Client(
    "studybee_turbo_v5",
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
    st = db.data.get("stats", {})
    await message.reply_text(
        "⚡ **StudyBee Turbo v5.1 Colab (480p Ultra-Fast)**\n\n"
        f"🎯 **Default Chat:** `{s['default_chat']}`\n"
        f"🎞 **Quality:** `{s.get('quality', '480p').upper()}` | ⚙️ **Workers:** `{s.get('workers', 4)}x`\n"
        f"🎬 **Mode:** `{s['mode'].upper()}` | 📂 **Topics:** `{'ON' if s['global_topics'] else 'OFF'}`\n"
        f"👀 **Watched:** `{len(db.data['watched'])}` | ⚠️ **Failed:** `{len(db.data['failed'])}`\n"
        f"📊 **Uploaded:** `{st.get('total_videos', 0)}` Videos, `{st.get('total_pdfs', 0)}` PDFs\n\n"
        "**Commands:**\n"
        "• `/search <naam>` | `/search pw|vg|nt|rwa <naam>`\n"
        "• `/pw <batch_id>` — Direct PW batch ID open\n"
        "• `/quality 360p|480p|720p|1080p|best` (Default: 480p)\n"
        "• `/workers 1|2|3|4|5|6` — Parallel speed\n"
        "• `/setchat <id>` / `/resetchat` — Upload target\n"
        "• `/mode all|video|pdf` — Media filter\n"
        "• `/topics on|off` / `/setfooter <text|off>`\n"
        "• `/watched` / `/checknow` / `/watchinterval <h>`\n"
        "• `/stats` / `/backup` — Analytics & JSON backup\n"
        "• `/pause` / `/resume` — Pause/Resume queue\n"
        "• `/queue` / `/clearqueue` / `/retry`\n"
        "• `/stop` / `/stopall` — Upload roko\n\n"
        "Neeche se Platform chuno:",
        reply_markup=platforms_keyboard(),
    )


@app.on_message(filters.command("quality") & owner_only())
async def cmd_quality(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    valid = ("360p", "480p", "720p", "1080p", "best")
    if len(parts) < 2 or parts[1].strip().lower() not in valid:
        await message.reply_text("Use: `/quality 360p`, `/quality 480p`, `/quality 720p`, `/quality 1080p`, ya `/quality best`")
        return
    db.data["settings"]["quality"] = parts[1].strip().lower()
    await db.save(client, force=True)
    await message.reply_text(f"✅ Sabhi batches ke liye default quality set: `{db.data['settings']['quality'].upper()}`")


@app.on_message(filters.command("workers") & owner_only())
async def cmd_workers(client: Client, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip().isdigit() or not (1 <= int(parts[1].strip()) <= 6):
        await message.reply_text("Use: `/workers 4` (1 se 6 ke beech — Colab par 4 best hai)")
        return
    db.data["settings"]["workers"] = int(parts[1].strip())
    await db.save(client, force=True)
    await message.reply_text(f"✅ Parallel download workers set: `{db.data['settings']['workers']}x`")


@app.on_message(filters.command("pause") & owner_only())
async def cmd_pause(client: Client, message: Message):
    db.data["settings"]["paused"] = True
    await db.save(client, force=True)
    await message.reply_text("⏸ **Queue Paused!** Current download ruk gaya hai. Wapas chalane ke liye `/resume` bhejo.")


@app.on_message(filters.command("resume") & owner_only())
async def cmd_resume(client: Client, message: Message):
    db.data["settings"]["paused"] = False
    await db.save(client, force=True)
    await message.reply_text("▶️ **Queue Resumed!** Upload phir se shuru ho gaya hai.")


@app.on_message(filters.command("stats") & owner_only())
async def cmd_stats(_, message: Message):
    st = db.data.get("stats", {})
    await message.reply_text(
        "📊 **StudyBee Turbo v5.1 Colab Stats**\n\n"
        f"⏱ **Uptime:** `{fmt_uptime(time.time() - BOT_START_TS)}`\n"
        f"🎬 **Total Videos Uploaded:** `{st.get('total_videos', 0)}`\n"
        f"📄 **Total PDFs Uploaded:** `{st.get('total_pdfs', 0)}`\n"
        f"💾 **Total Data Transferred:** `{fmt_size(st.get('total_bytes', 0))}`\n"
        f"🎞 **Active Quality:** `{db.data['settings'].get('quality', '480p').upper()}`\n"
        f"⚙️ **Parallel Workers:** `{db.data['settings'].get('workers', 4)}x`\n"
        f"👀 **Watched Batches:** `{len(db.data['watched'])}`\n"
        f"⚠️ **Failed Pending:** `{len(db.data['failed'])}`"
    )


@app.on_message(filters.command("backup") & owner_only())
async def cmd_backup(client: Client, message: Message):
    await db.save(client, force=True)
    raw = json.dumps(db.data, ensure_ascii=False, indent=2).encode("utf-8")
    buf = io.BytesIO(raw)
    buf.name = "studybee_backup.json"
    await message.reply_document(buf, caption="✅ Complete StudyBee DB Backup (Bindings, Done list, Auto-Watch)")


@app.on_message(filters.command("pw") & owner_only())
async def cmd_pw_direct(_, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text("Use: `/pw <batch_id>` (jaise `/pw 6a224c5eff91730741c0f4ae`)")
        return
    raw = parts[1].strip()
    m = re.search(r"([a-fA-F0-9]{24})", raw)
    bid = m.group(1) if m else raw.strip("/").split("/")[-1]
    api_obj = get_client("pw")
    info = await api_obj.get_batch_info(bid) if hasattr(api_obj, "get_batch_info") else None
    if not info:
        await message.reply_text(f"❌ PW Batch `{bid}` nahi mila.")
        return
    batches_by_id.setdefault("pw", {})[bid] = info
    await message.reply_text(
        f"📚 **{info['title']}**\n🆔 `{bid}`",
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton("📂 Open Subjects & Chapters", callback_data=f"b:pw:{bid}:0")]]
        ),
    )


@app.on_message(filters.command("search") & owner_only())
async def cmd_search(_, message: Message):
    parts = message.text.split(maxsplit=1)
    if len(parts) < 2:
        await message.reply_text(
            "Use:\n• `/search lakshya` (Sabhi platforms)\n• `/search pw arjuna`\n• `/search nt nirbhay`\n• `/search vg railway`\n• `/search rwa ssc`"
        )
        return

    raw_q = parts[1].strip()
    tokens = raw_q.split(maxsplit=1)
    prefix = tokens[0].lower() if len(tokens) == 2 else ""

    if prefix in ("rwa", "vidyagram", "vg", "nt", "nexttoppers", "pw", "physicswallah"):
        mapped = "vidyagram" if prefix == "vg" else ("nt" if prefix == "nexttoppers" else ("pw" if prefix == "physicswallah" else prefix))
        target_platforms = [mapped]
        q = tokens[1].strip().lower()
    else:
        target_platforms = [k for k, v in PLATFORMS.items() if v["active"]]
        q = raw_q.lower()

    status = await message.reply_text(f"🔍 Searching `{q}` ...")
    rows = []
    total_found = 0

    for pf in target_platforms:
        api_obj = get_client(pf)
        if hasattr(api_obj, "search_batches"):
            matches = await api_obj.search_batches(q)
            for b in matches:
                if b.get("id"):
                    batches_by_id.setdefault(pf, {})[str(b["id"])] = b
        else:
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
        [InlineKeyboardButton("⚡ Queue FULL BATCH (Turbo 480p)", callback_data=f"qb:{platform}:{course_id}")],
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
                "📌 Bind Default Chat",
                callback_data=f"bc:{platform}:{course_id}:{page}",
            ),
            InlineKeyboardButton(
                "🔄 Reset Done",
                callback_data=f"rb:{platform}:{course_id}:{page}",
            ),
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
            if bkey not in db.data["batch_chats"]:
                db.set_batch_chat(platform, course_id, db.data["settings"]["default_chat"])
            await cb.answer("Auto-Watch ON & Chat Auto-Bound!", show_alert=True)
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

    if act == "rb":
        platform, course_id, page = parts[1], parts[2], int(parts[3])
        assigned_chat = db.get_batch_chat(platform, course_id)
        removed = db.reset_batch_progress(platform, course_id, assigned_chat)
        await db.save(client, force=True)
        await cb.answer(f"Reset {removed} done lessons! Ab dubara download kar sakte ho.", show_alert=True)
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
                    "⚡ Queue FULL SUBJECT (Turbo)",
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
    print("⚡ StudyBee Turbo v5.1 Colab (480p Ultra-Fast Engine) Live!")
    await idle()
    worker.cancel()
    watcher.cancel()
    await app.stop()


if __name__ == "__main__":
    threading.Thread(target=start_health_server, daemon=True).start()
    app.run(main())
