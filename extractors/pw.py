import base64
import re
import urllib.parse
import uuid

import httpx

BATCHES_JSON_URL = "https://semfy-gros.github.io/batches/batcha.json"
PROXY_URL = "https://stream.aryavidya.cc/arshya/index.php"
PLAY_PAGE_URL = "https://stream.aryavidya.cc/play.php"
XOR_KEY = "fgsbhv235793853rifjb"


def encode_meta(path: str) -> str:
    xored = "".join(
        chr(ord(c) ^ ord(XOR_KEY[i % len(XOR_KEY)])) for i, c in enumerate(path)
    )
    b64 = base64.b64encode(xored.encode("utf-8")).decode("ascii")
    return urllib.parse.quote(b64, safe="")


def parse_duration(dur_str: str | int | None) -> int:
    if not dur_str:
        return 0
    if isinstance(dur_str, (int, float)):
        return int(dur_str)
    parts = [p for p in str(dur_str).strip().split(":") if p.isdigit()]
    try:
        if len(parts) == 3:
            return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
        if len(parts) == 2:
            return int(parts[0]) * 60 + int(parts[1])
        if len(parts) == 1:
            return int(parts[0])
    except Exception:
        pass
    return 0


def extract_youtube_id(url: str) -> str | None:
    if not url:
        return None
    m = re.search(
        r"(?:youtu\.be/|youtube\.com/(?:watch\?v=|embed/|live/|shorts/))([A-Za-z0-9_-]{11})",
        url,
    )
    if m:
        return m.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", url.strip()):
        return url.strip()
    return None


class PWClient:
    def __init__(self):
        self._client: httpx.AsyncClient | None = None
        self.subject_meta: dict[str, dict] = {}
        self.topic_meta: dict[str, dict] = {}
        self.lesson_ctx: dict[str, dict] = {}

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                timeout=30.0,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            )
        return self._client

    def _proxy_headers(self) -> dict:
        return {
            "accept": "*/*",
            "client-type": "WEB",
            "client-version": "300",
            "content-type": "application/json",
            "randomid": str(uuid.uuid4()),
            "user-agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            ),
        }

    async def _proxy_get(self, upstream_path: str) -> dict:
        encoded = encode_meta(upstream_path)
        url = f"{PROXY_URL}?type=contents&metaData={encoded}"
        client = self._get_client()
        try:
            resp = await client.get(url, headers=self._proxy_headers())
        except Exception as e:
            return {"_error": f"Request failed: {e}"}

        if resp.status_code != 200:
            return {
                "_error": f"HTTP {resp.status_code}",
                "_raw": resp.text[:300],
            }
        try:
            return resp.json()
        except Exception:
            return {"_error": "Invalid JSON (Cloudflare challenge?)", "_raw": resp.text[:300]}

    async def get_batches(self) -> list[dict]:
        client = self._get_client()
        try:
            resp = await client.get(
                BATCHES_JSON_URL,
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=45.0,
            )
            if resp.status_code != 200:
                return []
            raw = resp.json()
        except Exception:
            return []

        combined = (raw.get("batches") or []) + (raw.get("vidyapeeth_batches") or [])
        result = []
        seen = set()
        for b in combined:
            bid = str(b.get("batch_id") or b.get("_id") or "").strip()
            if not bid or bid in seen:
                continue
            seen.add(bid)
            name = (b.get("name") or f"Batch {bid}").strip()
            lang = (b.get("language") or "").strip()
            title = f"{name} [{lang}]" if lang and lang.lower() not in name.lower() else name
            result.append(
                {
                    "id": bid,
                    "title": title,
                    "thumbnail": b.get("photo") or "",
                }
            )
        return result

    async def get_subjects(self, course_id: str) -> list[dict]:
        resp = await self._proxy_get(f"/v3/batches/{course_id}/details")
        data = resp.get("data") if isinstance(resp, dict) else None
        if not isinstance(data, dict):
            return []

        subjects = data.get("subjects") or []
        subjects.sort(key=lambda x: x.get("displayOrder", 999999))

        result = []
        for s in subjects:
            sid = str(s.get("_id") or "").strip()
            if not sid:
                continue
            self.subject_meta[f"{course_id}:{sid}"] = {
                "subjectId": str(s.get("subjectId") or ""),
                "slug": str(s.get("slug") or ""),
            }
            result.append(
                {
                    "id": sid,
                    "title": s.get("subject") or f"Subject {sid}",
                    "lessonCount": s.get("lectureCount") or 0,
                }
            )
        return result

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        all_topics = []
        seen = set()
        for page in range(1, 51):
            resp = await self._proxy_get(
                f"/v1/batches/{course_id}/subject/{subject_id}/topics?page={page}&limit=20"
            )
            items = resp.get("data") if isinstance(resp, dict) else None
            if not isinstance(items, list) or not items:
                break

            added = 0
            for t in items:
                tid = str(t.get("_id") or "").strip()
                if not tid or tid in seen:
                    continue
                seen.add(tid)
                added += 1
                self.topic_meta[f"{course_id}:{subject_id}:{tid}"] = {
                    "slug": str(t.get("slug") or ""),
                }
                all_topics.append(
                    {
                        "id": tid,
                        "title": t.get("name") or f"Chapter {tid}",
                        "lessonCount": t.get("lectureVideos") or t.get("videos") or 0,
                    }
                )
            if len(items) < 20 or added == 0:
                break
        return all_topics

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        lessons = []
        seen = set()

        # 1. Lectures (Videos + Attached Class Notes)
        for page_idx in range(40):
            skip = page_idx * 20
            resp = await self._proxy_get(
                f"/batch-service/v3/batch-subject-schedules/{course_id}/subject/{subject_id}/contents"
                f"?skip={skip}&limit=20&contentType=LECTURES&contentFilter=ALL&tagId={chapter_id}"
            )
            items = resp.get("data") if isinstance(resp, dict) else None
            if not isinstance(items, list) or not items:
                break

            added = 0
            for raw_item in items:
                inner = (
                    raw_item.get("data")
                    if isinstance(raw_item.get("data"), dict)
                    else raw_item
                )
                lid = str(inner.get("_id") or raw_item.get("_id") or "").strip()
                if not lid or lid in seen:
                    continue
                seen.add(lid)
                added += 1

                vdet = inner.get("videoDetails") or {}
                title = inner.get("topic") or vdet.get("name") or f"Lecture {lid}"
                sort_ts = inner.get("startTime") or inner.get("date") or ""
                self.lesson_ctx[f"{course_id}:{lid}"] = {
                    "subject_id": subject_id,
                    "chapter_id": chapter_id,
                    "urlType": inner.get("urlType") or "penpencilvdo",
                    "title": title,
                    "poster": vdet.get("image") or "",
                }
                lessons.append(
                    {
                        "id": lid,
                        "title": title,
                        "durationSeconds": parse_duration(vdet.get("duration")),
                        "thumbnailUrl": vdet.get("image") or "",
                        "_sort": sort_ts,
                    }
                )
            if len(items) < 20 or added == 0:
                break

        # 2. Standalone Notes / DPP PDFs / DPP Videos (jo lectures list me na hon)
        for ctype, prefix in (
            ("notes", "[Notes] "),
            ("DppNotes", "[DPP PDF] "),
            ("DppVideos", "[DPP Video] "),
        ):
            for page in range(1, 15):
                resp = await self._proxy_get(
                    f"/v2/batches/{course_id}/subject/{subject_id}/contents"
                    f"?tag={chapter_id}&contentType={ctype}&page={page}"
                )
                items = resp.get("data") if isinstance(resp, dict) else None
                if not isinstance(items, list) or not items:
                    break

                added = 0
                for item in items:
                    lid = str(item.get("_id") or "").strip()
                    if not lid or lid in seen:
                        continue
                    seen.add(lid)
                    added += 1

                    hws = item.get("homeworkIds") or []
                    hw_title = hws[0].get("topic") if hws and isinstance(hws[0], dict) else ""
                    vdet = item.get("videoDetails") or {}
                    raw_title = item.get("topic") or vdet.get("name") or hw_title or f"{ctype} {lid}"
                    title = f"{prefix}{raw_title}"
                    sort_ts = item.get("startTime") or item.get("date") or ""

                    self.lesson_ctx[f"{course_id}:{lid}"] = {
                        "subject_id": subject_id,
                        "chapter_id": chapter_id,
                        "urlType": item.get("urlType") or "penpencilvdo",
                        "title": title,
                        "poster": vdet.get("image") or "",
                    }
                    lessons.append(
                        {
                            "id": lid,
                            "title": title,
                            "durationSeconds": parse_duration(vdet.get("duration")),
                            "thumbnailUrl": vdet.get("image") or "",
                            "_sort": sort_ts,
                        }
                    )
                if len(items) < 20 or added == 0:
                    break

        # Chronological kram (purane se naya -> Lecture 1, 2, 3...)
        lessons.sort(key=lambda x: x.get("_sort") or "9999")
        return lessons

    def _build_watch_url(
        self,
        course_id: str,
        subject_id: str,
        chapter_id: str,
        lesson_id: str,
        video_url: str,
        title: str,
        poster: str,
        url_type: str,
    ) -> str:
        smeta = self.subject_meta.get(f"{course_id}:{subject_id}") or {}
        tmeta = self.topic_meta.get(f"{course_id}:{subject_id}:{chapter_id}") or {}
        params = {
            "video_url": video_url,
            "title": title,
            "poster": poster,
            "video_id": lesson_id,
            "batch_id": course_id,
            "subject_id": smeta.get("subjectId", ""),
            "video_type": "pw",
            "subject_id_original": subject_id,
            "topic_id": chapter_id,
            "subject_slug": smeta.get("slug", ""),
            "topic_slug": tmeta.get("slug", ""),
            "urlType": url_type or "penpencilvdo",
        }
        return f"{PLAY_PAGE_URL}?{urllib.parse.urlencode(params)}"

    async def get_lesson_play(
        self,
        course_id: str,
        lesson_id: str,
        subject_id: str | None = None,
        chapter_id: str | None = None,
    ) -> dict:
        ctx = self.lesson_ctx.get(f"{course_id}:{lesson_id}") or {}
        sid = subject_id or ctx.get("subject_id") or ""
        cid = chapter_id or ctx.get("chapter_id") or ""
        if not sid:
            return {"_error": "Missing subject_id for PW schedule-details"}

        resp = await self._proxy_get(
            f"/v1/batches/{course_id}/subject/{sid}/schedule/{lesson_id}/schedule-details"
        )
        if not isinstance(resp, dict) or resp.get("_error"):
            return resp if isinstance(resp, dict) else {"_error": "Empty response"}

        d = resp.get("data")
        if not isinstance(d, dict):
            return {"_error": "No data in schedule-details", "_raw": str(resp)[:300]}

        vdet = d.get("videoDetails") or {}
        title = d.get("topic") or vdet.get("name") or ctx.get("title") or f"Lesson {lesson_id}"
        poster = vdet.get("image") or ctx.get("poster") or ""
        url_type = (d.get("urlType") or ctx.get("urlType") or "penpencilvdo").strip()
        video_url = (d.get("url") or vdet.get("videoUrl") or "").strip()

        video_obj = {}
        if video_url:
            yt_id = extract_youtube_id(video_url) if (
                url_type.lower() == "youtube" or "youtu" in video_url.lower()
            ) else None
            watch_url = self._build_watch_url(
                course_id, sid, cid, lesson_id, video_url, title, poster, url_type
            )
            if yt_id:
                video_obj = {
                    "provider": "youtube",
                    "youtubeId": yt_id,
                    "watch_url": watch_url,
                }
            else:
                video_obj = {
                    "provider": "url",
                    "url": video_url,
                    "watch_url": watch_url,
                }

        pdfs = []
        seen_pdf_urls = set()
        for hw in d.get("homeworkIds") or []:
            if not isinstance(hw, dict):
                continue
            hw_topic = hw.get("topic") or title
            for att in hw.get("attachmentIds") or []:
                if not isinstance(att, dict):
                    continue
                base = (att.get("baseUrl") or "").strip()
                key = (att.get("key") or "").strip()
                if base and key:
                    full_pdf = f"{base.rstrip('/')}/{key.lstrip('/')}"
                    if full_pdf not in seen_pdf_urls:
                        seen_pdf_urls.add(full_pdf)
                        pdfs.append(
                            {
                                "title": (att.get("name") or hw_topic).replace(".pdf", ""),
                                "url": full_pdf,
                            }
                        )

        return {
            "id": lesson_id,
            "title": title,
            "video": video_obj,
            "pdfs": pdfs,
            "thumbnailUrl": poster,
            "durationSeconds": parse_duration(vdet.get("duration")),
        }

    async def test_connection(self) -> str:
        batches = await self.get_batches()
        if not batches:
            return "❌ `batcha.json` load nahi hua."
        sample_id = batches[0]["id"]
        resp = await self._proxy_get(f"/v3/batches/{sample_id}/details")
        if resp.get("_error"):
            return (
                f"✅ `batcha.json` OK (`{len(batches)}` batches)\n"
                f"❌ `stream.aryavidya.cc` Proxy Error: `{resp['_error']}`\n"
                f"`{resp.get('_raw', '')[:250]}`"
            )
        subj_cnt = len(((resp.get("data") or {}).get("subjects")) or [])
        return (
            f"✅ **PW Connection 100% Working on Render!**\n"
            f"📚 Total Batches: `{len(batches)}`\n"
            f"🧪 Test Batch `{sample_id}` Subjects: `{subj_cnt}`"
        )
