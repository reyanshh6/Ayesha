import re
import urllib.parse

import httpx

BASE_URL = "https://edulearnx-yunj.zai-ai.site"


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


def _extract_list(resp) -> list[dict]:
    if isinstance(resp, list):
        return [x for x in resp if isinstance(x, dict)]
    if isinstance(resp, dict):
        for key in ("data", "batches", "subjects", "topics", "contents", "items", "results"):
            val = resp.get(key)
            if isinstance(val, list):
                return [x for x in val if isinstance(x, dict)]
            if isinstance(val, dict):
                for subkey in ("items", "list", "docs", "contents"):
                    subval = val.get(subkey)
                    if isinstance(subval, list):
                        return [x for x in subval if isinstance(x, dict)]
    return []


class EduLearnXClient:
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
                    "Referer": f"{BASE_URL}/",
                    "Origin": BASE_URL,
                },
                timeout=35.0,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            )
        return self._client

    async def _get_json(self, path: str, params: dict | None = None):
        client = self._get_client()
        try:
            resp = await client.get(path, params=params)
        except Exception as e:
            return {"_error": f"Request failed: {e}"}

        if resp.status_code != 200:
            return {"_error": f"HTTP {resp.status_code}", "_raw": resp.text[:300]}
        try:
            return resp.json()
        except Exception:
            return {"_error": "Invalid JSON", "_raw": resp.text[:300]}

    async def get_batches(self) -> list[dict]:
        raw = await self._get_json("/api/batches")
        items = _extract_list(raw)
        result = []
        seen = set()
        for b in items:
            bid = str(b.get("id") or b.get("_id") or b.get("batchId") or "").strip()
            if not bid or bid in seen:
                continue
            seen.add(bid)
            result.append(
                {
                    "id": bid,
                    "title": (b.get("name") or b.get("title") or f"Batch {bid}").strip(),
                    "thumbnail": b.get("imageUrl") or b.get("photo") or b.get("thumbnail") or "",
                }
            )
        return result

    async def get_subjects(self, course_id: str) -> list[dict]:
        raw = await self._get_json(f"/api/batches/{urllib.parse.quote(course_id)}/subjects")
        items = _extract_list(raw)
        items.sort(key=lambda x: x.get("displayOrder", 999999))
        result = []
        seen = set()
        for s in items:
            sid = str(s.get("_id") or s.get("id") or s.get("subjectId") or "").strip()
            if not sid or sid in seen:
                continue
            seen.add(sid)
            title = s.get("subject") or s.get("name") or s.get("title") or f"Subject {sid}"
            cnt = s.get("lectureCount") or s.get("totalLectures") or s.get("videos") or 0
            result.append({"id": sid, "title": str(title).strip(), "lessonCount": cnt})
        return result

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        c_enc = urllib.parse.quote(course_id)
        s_enc = urllib.parse.quote(subject_id)
        raw = await self._get_json(
            f"/api/batches/{c_enc}/subjects/{s_enc}/topics",
            params={"all": "1"},
        )
        items = _extract_list(raw)
        if not items:
            raw = await self._get_json(f"/api/batches/{c_enc}/subjects/{s_enc}/topics")
            items = _extract_list(raw)

        result = []
        seen = set()
        for t in items:
            tid = str(t.get("_id") or t.get("id") or t.get("topicId") or "").strip()
            if not tid or tid in seen:
                continue
            seen.add(tid)
            title = t.get("name") or t.get("title") or t.get("topic") or f"Chapter {tid}"
            cnt = t.get("lectureVideos") or t.get("videos") or t.get("lectureCount") or 0
            result.append({"id": tid, "title": str(title).strip(), "lessonCount": cnt})
        return result

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        c_enc = urllib.parse.quote(course_id)
        s_enc = urllib.parse.quote(subject_id)
        lessons = []
        seen = set()

        tabs = [("lectures", ""), ("notes", "[Notes] "), ("dpp", "[DPP] ")]
        for tab_name, prefix in tabs:
            raw = await self._get_json(
                f"/api/batches/{c_enc}/subjects/{s_enc}/contents",
                params={"tab": tab_name, "tag": chapter_id, "page": "1", "all": "1"},
            )
            items = _extract_list(raw)

            # Fallback tab names if 'lectures' returned nothing
            if not items and tab_name == "lectures":
                for alt_tab in ("videos", "LECTURES", "all"):
                    raw_alt = await self._get_json(
                        f"/api/batches/{c_enc}/subjects/{s_enc}/contents",
                        params={"tab": alt_tab, "tag": chapter_id, "page": "1", "all": "1"},
                    )
                    items = _extract_list(raw_alt)
                    if items:
                        break

            for raw_item in items:
                inner = (
                    raw_item.get("data")
                    if isinstance(raw_item.get("data"), dict)
                    else raw_item
                )
                lid = str(inner.get("_id") or inner.get("id") or raw_item.get("_id") or "").strip()
                if not lid or lid in seen:
                    continue
                seen.add(lid)

                vdet = inner.get("videoDetails") or {}
                vid_id = str(vdet.get("_id") or vdet.get("id") or inner.get("videoId") or lid).strip()
                cu = str(inner.get("url") or vdet.get("videoUrl") or vdet.get("url") or "").strip()

                hws = inner.get("homeworkIds") or raw_item.get("homeworkIds") or []
                hw_title = ""
                if hws and isinstance(hws[0], dict):
                    hw_title = hws[0].get("topic") or hws[0].get("title") or ""

                raw_title = (
                    inner.get("topic")
                    or vdet.get("name")
                    or inner.get("name")
                    or inner.get("title")
                    or hw_title
                    or f"Lesson {lid}"
                )
                title = f"{prefix}{raw_title}".strip()
                poster = vdet.get("image") or inner.get("thumbnail") or inner.get("imageUrl") or ""
                sort_ts = inner.get("startTime") or inner.get("date") or inner.get("createdAt") or ""

                self.lesson_ctx[f"{course_id}:{lid}"] = {
                    "subject_id": subject_id,
                    "chapter_id": chapter_id,
                    "video_id": vid_id,
                    "cu": cu,
                    "title": title,
                    "poster": poster,
                    "homeworkIds": hws,
                    "raw": inner,
                }

                lessons.append(
                    {
                        "id": lid,
                        "title": title,
                        "durationSeconds": parse_duration(vdet.get("duration") or inner.get("duration")),
                        "thumbnailUrl": poster,
                        "_sort": sort_ts,
                    }
                )

        lessons.sort(key=lambda x: x.get("_sort") or "9999")
        return lessons

    def _extract_pdfs_from_obj(self, obj: dict, fallback_title: str) -> list[dict]:
        pdfs = []
        seen = set()

        def add_pdf(title: str, url: str):
            u = (url or "").strip()
            if not u or u in seen:
                return
            if u.startswith("/"):
                u = f"{BASE_URL}{u}"
            seen.add(u)
            pdfs.append({"title": (title or fallback_title).replace(".pdf", "").strip(), "url": u})

        for hw in obj.get("homeworkIds") or []:
            if not isinstance(hw, dict):
                continue
            hw_topic = hw.get("topic") or hw.get("title") or fallback_title
            for att in hw.get("attachmentIds") or []:
                if not isinstance(att, dict):
                    continue
                base = (att.get("baseUrl") or "").strip()
                key = (att.get("key") or "").strip()
                direct = (att.get("url") or att.get("pdfUrl") or "").strip()
                name = att.get("name") or hw_topic
                if base and key:
                    full_u = f"{base.rstrip('/')}/{key.lstrip('/')}"
                    add_pdf(name, full_u)
                elif direct:
                    add_pdf(name, direct)

        for key_name in ("pdfs", "attachments", "notes", "dpp"):
            arr = obj.get(key_name)
            if isinstance(arr, list):
                for item in arr:
                    if isinstance(item, dict):
                        u = item.get("url") or item.get("pdfUrl") or item.get("link") or ""
                        t = item.get("title") or item.get("name") or fallback_title
                        add_pdf(t, u)

        return pdfs

    async def get_lesson_play(
        self,
        course_id: str,
        lesson_id: str,
        subject_id: str | None = None,
        chapter_id: str | None = None,
    ) -> dict:
        ctx = self.lesson_ctx.get(f"{course_id}:{lesson_id}") or {}
        sid = subject_id or ctx.get("subject_id") or ""
        vid_id = ctx.get("video_id") or lesson_id
        cu = ctx.get("cu") or ""
        title = ctx.get("title") or f"Lesson {lesson_id}"
        poster = ctx.get("poster") or ""

        pdfs = self._extract_pdfs_from_obj(ctx.get("raw") or {}, title)
        if not pdfs and ctx.get("homeworkIds"):
            pdfs = self._extract_pdfs_from_obj({"homeworkIds": ctx["homeworkIds"]}, title)

        # Resolve video URL if this lesson has a videoId or cu
        video_obj = {}
        if vid_id or cu:
            v_enc = urllib.parse.quote(vid_id or lesson_id)
            res = await self._get_json(
                f"/api/videos/{v_enc}/resolve",
                params={
                    "batchId": course_id,
                    "contentId": lesson_id,
                    "subjectId": sid,
                    "cu": cu,
                },
            )
            if isinstance(res, dict) and not res.get("_error"):
                payload = res.get("data") if isinstance(res.get("data"), dict) else res
                vdet = payload.get("videoDetails") if isinstance(payload.get("videoDetails"), dict) else {}

                stream_url = (
                    payload.get("url")
                    or payload.get("signedUrl")
                    or payload.get("videoUrl")
                    or payload.get("hlsUrl")
                    or payload.get("dashUrl")
                    or vdet.get("videoUrl")
                    or vdet.get("url")
                    or cu
                ).strip()

                # Extract ClearKey DRM if present
                clear_key = ""
                ck_obj = payload.get("clearKeys") or payload.get("keys") or payload.get("drm") or {}
                if isinstance(ck_obj, dict) and ck_obj:
                    first_val = next(iter(ck_obj.values()))
                    if isinstance(first_val, str) and len(first_val) >= 16:
                        clear_key = first_val
                elif isinstance(payload.get("decryptionKey"), str):
                    clear_key = payload["decryptionKey"].strip()

                if stream_url:
                    if stream_url.startswith("/"):
                        stream_url = f"{BASE_URL}{stream_url}"
                    yt_id = extract_youtube_id(stream_url)
                    if yt_id:
                        video_obj = {"provider": "youtube", "youtubeId": yt_id}
                    else:
                        video_obj = {"provider": "url", "url": stream_url}
                        if clear_key:
                            video_obj["clear_key"] = clear_key

                more_pdfs = self._extract_pdfs_from_obj(payload, title)
                existing_urls = {p["url"] for p in pdfs}
                for p in more_pdfs:
                    if p["url"] not in existing_urls:
                        pdfs.append(p)
            elif cu:
                yt_id = extract_youtube_id(cu)
                video_obj = (
                    {"provider": "youtube", "youtubeId": yt_id}
                    if yt_id
                    else {"provider": "url", "url": cu}
                )

        if not video_obj and not pdfs:
            return {"_error": "No video or PDF resolved for this item"}

        return {
            "id": lesson_id,
            "title": title,
            "video": video_obj,
            "pdfs": pdfs,
            "thumbnailUrl": poster,
        }
