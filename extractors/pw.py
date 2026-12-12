import asyncio
import base64
import json
import re
import urllib.parse

import httpx

BASE_URL = "https://civicswallah.nextmate.workers.dev"
SHIELD_KEY = b"ns-v4-shield-9f2a"


def shield_encode(raw_str: str) -> str:
    b = raw_str.encode("utf-8")
    x = bytes(b[i] ^ SHIELD_KEY[i % len(SHIELD_KEY)] for i in range(len(b)))
    return base64.urlsafe_b64encode(x).decode("ascii").rstrip("=")


def shield_decode(obj):
    if not isinstance(obj, dict) or not isinstance(obj.get("payload"), str):
        return obj
    p = obj["payload"] + "=" * ((4 - len(obj["payload"]) % 4) % 4)
    try:
        raw = base64.urlsafe_b64decode(p)
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            x = bytes(raw[i] ^ SHIELD_KEY[i % len(SHIELD_KEY)] for i in range(len(raw)))
            return json.loads(x.decode("utf-8"))
    except Exception:
        return obj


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


class PhysicsWallahClient:
    def __init__(self):
        self._client: httpx.AsyncClient | None = None
        self.lesson_ctx: dict[str, dict] = {}

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(
                base_url=BASE_URL,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                    ),
                    "Accept": "application/json, text/plain, */*",
                    "client-type": "WEB",
                    "client-version": "1.0.0",
                    "X-Shield-Encode": "1",
                    "Referer": f"{BASE_URL}/",
                    "Origin": BASE_URL,
                },
                timeout=30.0,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=35, max_keepalive_connections=15),
            )
        return self._client

    async def _get_shield_json(self, endpoint: str, payload_dict: dict):
        encoded = shield_encode(json.dumps(payload_dict, separators=(",", ":")))
        try:
            resp = await self._get_client().get(endpoint, params={"t": encoded})
        except Exception as e:
            return {"_error": f"Request failed: {e}"}

        if resp.status_code != 200:
            return {"_error": f"HTTP {resp.status_code}", "_raw": resp.text[:300]}
        try:
            data = resp.json()
            return shield_decode(data)
        except Exception:
            return {"_error": "Invalid JSON", "_raw": resp.text[:300]}

    def _parse_batch_list(self, data, seen: set[str], out: list[dict]):
        items = data.get("items") if isinstance(data, dict) else (data if isinstance(data, list) else [])
        if not isinstance(items, list):
            return
        for b in items:
            if not isinstance(b, dict):
                continue
            bid = str(b.get("_id") or b.get("id") or "").strip()
            if not bid or bid in seen:
                continue
            seen.add(bid)
            name = (b.get("name") or b.get("title") or f"Batch {bid}").strip()
            exam = (b.get("exam") or "").strip()
            label = f"{name} [{exam}]" if (exam and exam.lower() not in name.lower()) else name
            out.append(
                {
                    "id": bid,
                    "title": label,
                    "thumbnail": b.get("previewImage") or b.get("photo") or "",
                }
            )

    async def get_batches(self) -> list[dict]:
        """
        Fetches across 35+ popular PW batch prefixes, exams, and years in parallel
        so 1,000+ unique batches are available in browse mode (and /search pw <name>
        searches the full 20,702 catalog live).
        """
        result: list[dict] = []
        seen: set[str] = set()
        sem = asyncio.Semaphore(10)

        queries = [
            "",
            "2027",
            "2026",
            "2025",
            "lakshya",
            "arjuna",
            "yakeen",
            "prayas",
            "udaan",
            "neev",
            "parakram",
            "manzil",
            "victory",
            "warrior",
            "sankalp",
            "aarambh",
            "vishwas",
            "ummeed",
            "fastrack",
            "crash",
            "jee",
            "neet",
            "class 12",
            "class 11",
            "class 10",
            "class 9",
            "ssc",
            "upsc",
            "gate",
            "nda",
            "cuet",
            "banking",
            "railway",
            "foundation",
            "dropper",
        ]

        async def fetch_one(q: str):
            async with sem:
                params = {"limit": "60"}
                if q:
                    params["search"] = q
                try:
                    resp = await self._get_client().get("/api/batches", params=params)
                    if resp.status_code == 200:
                        self._parse_batch_list(shield_decode(resp.json()), seen, result)
                except Exception:
                    pass

        await asyncio.gather(*(fetch_one(q) for q in queries))
        return result

    async def search_batches(self, query: str) -> list[dict]:
        """Direct server-side search across all 20,702 PW batches."""
        out: list[dict] = []
        seen: set[str] = set()
        try:
            resp = await self._get_client().get(
                "/api/batches", params={"limit": "60", "search": query}
            )
            if resp.status_code == 200:
                self._parse_batch_list(shield_decode(resp.json()), seen, out)
        except Exception:
            pass
        return out

    async def get_subjects(self, course_id: str) -> list[dict]:
        resp = await self._get_shield_json(
            "/api/q", {"path": f"/v3/batches/{course_id}/details"}
        )
        if not isinstance(resp, dict) or resp.get("_error"):
            return []

        root = resp.get("data") if isinstance(resp.get("data"), dict) else resp
        subjects_raw = root.get("subjects") if isinstance(root, dict) else None
        if not isinstance(subjects_raw, list):
            return []

        subjects_raw = sorted(
            [s for s in subjects_raw if isinstance(s, dict)],
            key=lambda x: x.get("displayOrder", 999999),
        )
        result = []
        seen = set()
        for s in subjects_raw:
            sid = str(s.get("_id") or s.get("id") or "").strip()
            if not sid or sid in seen:
                continue
            seen.add(sid)
            result.append(
                {
                    "id": sid,
                    "title": (s.get("subject") or s.get("name") or f"Subject {sid}").strip(),
                    "lessonCount": int(s.get("lectureCount") or 0),
                }
            )
        return result

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        all_topics: list[dict] = []
        for page in range(1, 35):
            resp = await self._get_shield_json(
                "/api/q",
                {
                    "path": f"/v1/batches/{course_id}/subject/{subject_id}/topics?page={page}&limit=20"
                },
            )
            if isinstance(resp, list):
                items = resp
            elif isinstance(resp, dict):
                items = resp.get("data") if isinstance(resp.get("data"), list) else []
            else:
                items = []

            if not items:
                break
            all_topics.extend([t for t in items if isinstance(t, dict)])
            if len(items) < 20:
                break

        all_topics.sort(key=lambda x: x.get("displayOrder", 999999))
        result = []
        seen = set()
        for t in all_topics:
            tid = str(t.get("_id") or t.get("id") or "").strip()
            if not tid or tid in seen:
                continue
            seen.add(tid)
            cnt = int(t.get("videos") or t.get("lectureVideos") or 0)
            result.append(
                {
                    "id": tid,
                    "title": (t.get("name") or t.get("title") or f"Chapter {tid}").strip(),
                    "lessonCount": cnt,
                }
            )
        return result

    def _build_pdf_url(self, att: dict, title: str) -> str:
        base = (att.get("baseUrl") or "").strip()
        key = (att.get("key") or "").strip()
        raw_url = f"{base}{key}" if (base and key) else (att.get("url") or "").strip()
        if not raw_url:
            return ""
        if "static.pw.live" in raw_url and key:
            return raw_url
        safe_fn = urllib.parse.quote(f"{title[:50]}.pdf", safe="")
        return f"{BASE_URL}/api/pdf?t={shield_encode(raw_url)}&filename={safe_fn}&dl=1"

    def _extract_pdfs_from_item(self, item: dict, fallback_title: str) -> list[dict]:
        pdfs = []
        seen = set()
        hw_list = item.get("homeworkIds")
        if isinstance(hw_list, list):
            for hw in hw_list:
                if not isinstance(hw, dict):
                    continue
                hw_t = (hw.get("topic") or hw.get("note") or fallback_title).strip()
                atts = hw.get("attachmentIds")
                if not isinstance(atts, list):
                    continue
                for att in atts:
                    if not isinstance(att, dict):
                        continue
                    att_t = (att.get("name") or hw_t).replace(".pdf", "").strip() or fallback_title
                    u = self._build_pdf_url(att, att_t)
                    if u and u not in seen:
                        seen.add(u)
                        pdfs.append({"title": att_t, "url": u})
        return pdfs

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        lessons: list[dict] = []
        seen_ids: set[str] = set()

        for ctype, tag_prefix in (("LECTURES", ""), ("DPP_VIDEOS", "[DPP Video] ")):
            skip = 0
            limit = 50
            for _ in range(25):
                resp = await self._get_shield_json(
                    "/api/q",
                    {
                        "path": (
                            f"/batch-service/v3/batch-subject-schedules/{course_id}/subject/{subject_id}/contents"
                            f"?skip={skip}&limit={limit}&contentType={ctype}&tagId={chapter_id}"
                        )
                    },
                )
                if isinstance(resp, list):
                    items = resp
                elif isinstance(resp, dict):
                    items = resp.get("data") if isinstance(resp.get("data"), list) else []
                else:
                    items = []

                if not items:
                    break

                for it in items:
                    if not isinstance(it, dict):
                        continue
                    sid = str(it.get("_id") or it.get("id") or "").strip()
                    lid = f"v:{ctype}:{sid}"
                    if not sid or lid in seen_ids:
                        continue
                    seen_ids.add(lid)

                    raw_title = (it.get("topic") or it.get("title") or it.get("name") or f"Lecture {sid}").strip()
                    title = f"{tag_prefix}{raw_title}"
                    vdet = it.get("videoDetails") if isinstance(it.get("videoDetails"), dict) else {}
                    vid_id = str(vdet.get("_id") or vdet.get("id") or sid).strip()
                    thumb = vdet.get("image") or it.get("image") or ""
                    pdfs = self._extract_pdfs_from_item(it, title)

                    self.lesson_ctx[f"{course_id}:{lid}"] = {
                        "kind": "video",
                        "subject_id": subject_id,
                        "chapter_id": chapter_id,
                        "schedule_id": sid,
                        "lecture_id": sid,
                        "video_id": vid_id,
                        "title": title,
                        "raw_url": (it.get("url") or vdet.get("videoUrl") or "").strip(),
                        "url_type": (it.get("urlType") or "").lower(),
                        "pdfs": pdfs,
                        "thumbnail": thumb,
                    }
                    lessons.append(
                        {
                            "id": lid,
                            "title": title,
                            "durationSeconds": 0,
                            "thumbnailUrl": thumb,
                        }
                    )

                if len(items) < limit:
                    break
                skip += limit

        for ctype, tag_prefix in (("NOTES", "[Notes] "), ("DPP_PDF", "[DPP] ")):
            skip = 0
            limit = 50
            for _ in range(20):
                resp = await self._get_shield_json(
                    "/api/q",
                    {
                        "path": (
                            f"/batch-service/v3/batch-subject-schedules/{course_id}/subject/{subject_id}/contents"
                            f"?skip={skip}&limit={limit}&contentType={ctype}&tagId={chapter_id}"
                        )
                    },
                )
                if isinstance(resp, list):
                    items = resp
                elif isinstance(resp, dict):
                    items = resp.get("data") if isinstance(resp.get("data"), list) else []
                else:
                    items = []

                if not items:
                    break

                for it in items:
                    if not isinstance(it, dict):
                        continue
                    pid = str(it.get("_id") or it.get("id") or "").strip()
                    lid = f"p:{ctype}:{pid}"
                    if not pid or lid in seen_ids:
                        continue
                    seen_ids.add(lid)

                    raw_title = (it.get("topic") or it.get("title") or f"{ctype} {pid}").strip()
                    title = f"{tag_prefix}{raw_title}"
                    pdfs = self._extract_pdfs_from_item(it, title)
                    if not pdfs:
                        continue

                    self.lesson_ctx[f"{course_id}:{lid}"] = {
                        "kind": "pdf",
                        "title": title,
                        "pdfs": pdfs,
                    }
                    lessons.append(
                        {
                            "id": lid,
                            "title": title,
                            "durationSeconds": 0,
                            "thumbnailUrl": "",
                        }
                    )

                if len(items) < limit:
                    break
                skip += limit

        return lessons

    async def get_lesson_play(
        self,
        course_id: str,
        lesson_id: str,
        subject_id: str | None = None,
        chapter_id: str | None = None,
    ) -> dict:
        ctx = self.lesson_ctx.get(f"{course_id}:{lesson_id}") or {}
        title = ctx.get("title") or f"Lesson {lesson_id}"

        if ctx.get("kind") == "pdf" or lesson_id.startswith("p:"):
            pdfs = ctx.get("pdfs") or []
            if not pdfs:
                return {"_error": "No PDF link available"}
            return {
                "id": lesson_id,
                "title": title,
                "video": {},
                "pdfs": pdfs,
            }

        raw_url = ctx.get("raw_url") or ""
        if ctx.get("url_type") == "youtube" or extract_youtube_id(raw_url):
            yt_id = extract_youtube_id(raw_url)
            if yt_id:
                return {
                    "id": lesson_id,
                    "title": title,
                    "video": {"provider": "youtube", "youtubeId": yt_id},
                    "pdfs": ctx.get("pdfs") or [],
                    "thumbnailUrl": ctx.get("thumbnail") or "",
                }

        subj_id = ctx.get("subject_id") or subject_id or ""
        chap_id = ctx.get("chapter_id") or chapter_id or ""
        sched_id = ctx.get("schedule_id") or lesson_id.split(":")[-1]
        lec_id = ctx.get("lecture_id") or sched_id
        vid_id = ctx.get("video_id") or sched_id

        stream_path = ""

        try:
            r1 = await self._get_client().get(
                "/api/stream-url",
                params={
                    "batchId": course_id,
                    "subjectId": subj_id,
                    "lectureId": lec_id,
                    "scheduleId": sched_id,
                    "fresh": "1",
                },
            )
            if r1.status_code == 200:
                d1 = shield_decode(r1.json())
                inner = d1.get("data") if isinstance(d1.get("data"), dict) else d1
                if isinstance(inner, dict):
                    stream_path = (
                        inner.get("streamUrl")
                        or inner.get("hlsUrl")
                        or inner.get("hlsStreamUrl")
                        or ""
                    ).strip()
        except Exception:
            pass

        if not stream_path:
            d2 = await self._get_shield_json(
                "/api/r",
                {
                    "batchId": course_id,
                    "subjectId": subj_id,
                    "lectureId": lec_id,
                    "scheduleId": sched_id,
                    "videoId": vid_id,
                    "topicId": chap_id,
                    "title": title,
                    "videoUrl": raw_url,
                    "mode": "play",
                },
            )
            if isinstance(d2, dict):
                inner2 = d2.get("data") if isinstance(d2.get("data"), dict) else d2
                if isinstance(inner2, dict):
                    stream_path = (
                        inner2.get("streamUrl")
                        or inner2.get("hlsUrl")
                        or inner2.get("hlsStreamUrl")
                        or ""
                    ).strip()

        if not stream_path:
            if ctx.get("pdfs"):
                return {
                    "id": lesson_id,
                    "title": title,
                    "video": {},
                    "pdfs": ctx["pdfs"],
                }
            return {"_error": "No streamUrl returned by /api/stream-url or /api/r"}

        yt_id = extract_youtube_id(stream_path)
        if yt_id:
            video_obj = {"provider": "youtube", "youtubeId": yt_id}
        else:
            enc_stream = urllib.parse.quote(stream_path, safe="")
            enc_title = urllib.parse.quote(title[:80], safe="")
            plaintext_m3u8 = (
                f"{BASE_URL}/api/download-lecture?streamUrl={enc_stream}&title={enc_title}"
            )
            video_obj = {"provider": "url", "url": plaintext_m3u8}

        return {
            "id": lesson_id,
            "title": title,
            "video": video_obj,
            "pdfs": ctx.get("pdfs") or [],
            "thumbnailUrl": ctx.get("thumbnail") or "",
        }
