import re
import httpx

BASE_URL = "https://rwa.studybeepro.site"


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


class RWAClient:
    def __init__(self):
        self._client: httpx.AsyncClient | None = None
        self.parent_course_map: dict[str, str] = {}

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
                },
                timeout=30.0,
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

    def _extract_items(self, resp) -> list[dict]:
        if isinstance(resp, list):
            return [x for x in resp if isinstance(x, dict)]
        if isinstance(resp, dict):
            for key in ("data", "batches", "subjects", "chapters", "lessons", "items", "courses"):
                val = resp.get(key)
                if isinstance(val, list):
                    return [x for x in val if isinstance(x, dict)]
                if isinstance(val, dict):
                    for subk in ("items", "list", "data", "lessons", "chapters", "subjects"):
                        sval = val.get(subk)
                        if isinstance(sval, list):
                            return [x for x in sval if isinstance(x, dict)]
        return []

    def _extract_cursor(self, resp) -> str | None:
        if not isinstance(resp, dict):
            return None
        for container in (resp, resp.get("data") if isinstance(resp.get("data"), dict) else {}):
            for k in ("next_cursor", "nextCursor", "cursor", "nextPageToken"):
                val = container.get(k)
                if val and str(val).strip() not in ("", "null", "None", "0"):
                    return str(val).strip()
        return None

    async def get_batches(self) -> list[dict]:
        resp = await self._get_json("/api.php", params={"action": "batches"})
        items = self._extract_items(resp)
        if not items:
            resp = await self._get_json("/batches.php")
            items = self._extract_items(resp)

        result = []
        seen = set()
        for b in items:
            bid = str(b.get("id") or b.get("course_id") or b.get("_id") or "").strip()
            if not bid or bid in seen:
                continue
            seen.add(bid)
            result.append(
                {
                    "id": bid,
                    "title": (b.get("title") or b.get("name") or f"Batch {bid}").strip(),
                    "thumbnail": b.get("thumbnail") or b.get("image") or "",
                }
            )
        return result

    async def get_subjects(self, course_id: str) -> list[dict]:
        resp = await self._get_json(
            "/owned_content_api.php",
            params={"course_id": course_id},
        )
        items = self._extract_items(resp)
        if not items:
            resp = await self._get_json(
                "/api.php",
                params={"action": "subjects", "course_id": course_id},
            )
            items = self._extract_items(resp)

        result = []
        seen = set()
        for s in items:
            sid = str(s.get("id") or s.get("subject_id") or s.get("course_id") or "").strip()
            if not sid or sid in seen:
                continue
            seen.add(sid)

            is_combo = bool(
                s.get("is_combo")
                or s.get("isCombo")
                or s.get("type") in ("combo", "course", "batch")
                or (s.get("course_id") and str(s.get("course_id")) != str(course_id))
            )
            if is_combo and sid != str(course_id):
                self.parent_course_map[sid] = str(course_id)

            result.append(
                {
                    "id": sid,
                    "title": (s.get("title") or s.get("name") or f"Subject {sid}").strip(),
                    "lessonCount": int(s.get("lesson_count") or s.get("lessonCount") or s.get("total") or 0),
                    "_is_combo": is_combo,
                }
            )
        return result

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        all_items: list[dict] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()

        for _ in range(25):
            params = {"course_id": course_id, "subject_id": subject_id}
            if cursor:
                params["cursor"] = cursor
            resp = await self._get_json("/owned_content_api.php", params=params)
            items = self._extract_items(resp)
            if not items and not cursor:
                resp = await self._get_json(
                    "/api.php",
                    params={"action": "chapters", "course_id": course_id, "subject_id": subject_id},
                )
                items = self._extract_items(resp)
            all_items.extend(items)
            nxt = self._extract_cursor(resp)
            if not nxt or nxt in seen_cursors:
                break
            seen_cursors.add(nxt)
            cursor = nxt

        result = []
        seen = set()
        for c in all_items:
            cid = str(c.get("id") or c.get("chapter_id") or c.get("topic_id") or "").strip()
            if not cid or cid in seen:
                continue
            seen.add(cid)
            result.append(
                {
                    "id": cid,
                    "title": (c.get("title") or c.get("name") or f"Chapter {cid}").strip(),
                    "lessonCount": int(c.get("lesson_count") or c.get("lessonCount") or c.get("total") or 0),
                }
            )
        return result

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        all_items: list[dict] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()

        for _ in range(40):
            params = {
                "course_id": course_id,
                "subject_id": subject_id,
                "chapter_id": chapter_id,
            }
            if cursor:
                params["cursor"] = cursor
            resp = await self._get_json("/owned_content_api.php", params=params)
            items = self._extract_items(resp)
            if not items and not cursor:
                resp = await self._get_json(
                    "/api.php",
                    params={
                        "action": "lessons",
                        "course_id": course_id,
                        "subject_id": subject_id,
                        "chapter_id": chapter_id,
                    },
                )
                items = self._extract_items(resp)
            all_items.extend(items)
            nxt = self._extract_cursor(resp)
            if not nxt or nxt in seen_cursors:
                break
            seen_cursors.add(nxt)
            cursor = nxt

        result = []
        seen = set()
        for l in all_items:
            lid = str(l.get("id") or l.get("lesson_id") or l.get("video_id") or "").strip()
            if not lid or lid in seen:
                continue
            seen.add(lid)
            result.append(
                {
                    "id": lid,
                    "title": (l.get("title") or l.get("name") or f"Lesson {lid}").strip(),
                    "durationSeconds": int(l.get("duration") or l.get("durationSeconds") or 0),
                    "thumbnailUrl": l.get("thumbnail") or l.get("thumbnailUrl") or "",
                }
            )
        return result

    def _normalize_play(self, raw: dict, lesson_id: str) -> dict | None:
        if not isinstance(raw, dict) or not raw or raw.get("_error"):
            return None

        payload = raw.get("data") if isinstance(raw.get("data"), dict) else raw
        if not isinstance(payload, dict) or not payload:
            return None

        video_obj = {}
        vraw = payload.get("video")
        if isinstance(vraw, dict):
            vurl = (vraw.get("url") or vraw.get("file_url") or vraw.get("link") or "").strip()
            yt_id = vraw.get("youtubeId") or extract_youtube_id(vurl)
            if yt_id:
                video_obj = {"provider": "youtube", "youtubeId": yt_id}
            elif vurl:
                video_obj = {"provider": "url", "url": vurl}
        else:
            vurl = str(
                payload.get("video_url")
                or payload.get("url")
                or payload.get("stream_url")
                or payload.get("file_url")
                or ""
            ).strip()
            yt_id = payload.get("youtubeId") or extract_youtube_id(vurl)
            if yt_id:
                video_obj = {"provider": "youtube", "youtubeId": yt_id}
            elif vurl:
                video_obj = {"provider": "url", "url": vurl}

        pdfs = []
        seen_pdfs = set()

        def add_pdf(t: str, u: str):
            u_clean = (u or "").strip()
            if not u_clean or u_clean in seen_pdfs:
                return
            seen_pdfs.add(u_clean)
            pdfs.append({"title": (t or "Class Notes").strip(), "url": u_clean})

        if isinstance(payload.get("pdfs"), list):
            for p in payload["pdfs"]:
                if isinstance(p, dict):
                    add_pdf(p.get("title") or p.get("name") or "Notes", p.get("url") or p.get("link") or "")

        for k in ("pdf_url", "notes_url", "dpp_url", "pdf"):
            if isinstance(payload.get(k), str) and payload[k].strip():
                add_pdf(k.replace("_url", "").upper(), payload[k])

        if not video_obj and not pdfs:
            return None

        return {
            "id": lesson_id,
            "title": payload.get("title") or f"Lesson {lesson_id}",
            "video": video_obj,
            "pdfs": pdfs,
            "thumbnailUrl": payload.get("thumbnailUrl") or payload.get("thumbnail") or "",
            "durationSeconds": int(payload.get("durationSeconds") or payload.get("duration") or 0),
        }

    async def get_lesson_play(
        self,
        course_id: str,
        lesson_id: str,
        subject_id: str | None = None,
        chapter_id: str | None = None,
    ) -> dict:
        candidate_courses = [str(course_id)]
        parent_id = self.parent_course_map.get(str(course_id))
        if parent_id and parent_id not in candidate_courses:
            candidate_courses.append(parent_id)

        last_raw = {}
        for cid in candidate_courses:
            raw = await self._get_json(
                "/play.php",
                params={"course_id": cid, "lesson_id": lesson_id},
            )
            last_raw = raw
            parsed = self._normalize_play(raw, lesson_id)
            if parsed:
                return parsed

        return last_raw if isinstance(last_raw, dict) and last_raw else {"_error": "Empty response from play.php"}
