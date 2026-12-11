import json
import re

import httpx

BASE_URL = "https://nt.studybeepro.site"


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


class NextToppersClient:
    def __init__(self):
        self._client: httpx.AsyncClient | None = None
        self.tab_cache: dict[str, str] = {}
        self.subject_titles: dict[str, str] = {}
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
                    "Referer": f"{BASE_URL}/content.html",
                    "Origin": BASE_URL,
                },
                timeout=30.0,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            )
        return self._client

    async def _get_json(self, path: str, params: dict | None = None) -> dict:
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
        resp = await self._get_json("/batches.json")
        if not isinstance(resp, dict) or resp.get("_error"):
            return []

        raw_list = []
        if isinstance(resp.get("new"), list):
            raw_list.extend(resp["new"])
        if isinstance(resp.get("old"), list):
            raw_list.extend(resp["old"])

        result = []
        seen = set()
        for b in raw_list:
            if not isinstance(b, dict):
                continue
            bid = str(b.get("id") or b.get("course_id") or "").strip()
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

    async def _get_tab_id(self, course_id: str) -> str | None:
        if course_id in self.tab_cache:
            return self.tab_cache[course_id]

        resp = await self._get_json(
            "/api.php",
            params={"action": "overview", "course_id": course_id},
        )
        if not isinstance(resp, dict) or resp.get("_error"):
            return None

        tabs = resp.get("data")
        if not isinstance(tabs, list):
            return None

        for t in tabs:
            if isinstance(t, dict) and t.get("type") == "content" and t.get("tab_id"):
                tid = str(t["tab_id"]).strip()
                self.tab_cache[course_id] = tid
                return tid

        for t in tabs:
            if isinstance(t, dict) and t.get("tab_id"):
                tid = str(t["tab_id"]).strip()
                self.tab_cache[course_id] = tid
                return tid

        return None

    async def _fetch_folder_items(
        self, course_id: str, folder_id: str = "0"
    ) -> list[dict]:
        tab_id = await self._get_tab_id(course_id)
        if not tab_id:
            return []

        all_items: list[dict] = []
        for page in range(1, 25):
            resp = await self._get_json(
                "/api.php",
                params={
                    "action": "content",
                    "course_id": course_id,
                    "tab_id": tab_id,
                    "folder_id": str(folder_id),
                    "page": str(page),
                    "limit": "100",
                },
            )
            if (
                not isinstance(resp, dict)
                or resp.get("_error")
                or resp.get("responseCode") == 404
            ):
                break

            items = resp.get("data")
            if not isinstance(items, list) or not items:
                break

            all_items.extend([x for x in items if isinstance(x, dict)])
            if len(items) < 100:
                break

        return all_items

    def _count_media(self, item: dict) -> int:
        idata = item.get("data") if isinstance(item.get("data"), dict) else {}
        counts = idata.get("content_counts") if isinstance(idata.get("content_counts"), dict) else {}
        total = 0
        for key in ("video", "pdf", "notes"):
            sub = counts.get(key)
            if isinstance(sub, dict):
                total += int(sub.get("free") or 0) + int(sub.get("paid") or 0)
        return total

    async def get_subjects(self, course_id: str) -> list[dict]:
        items = await self._fetch_folder_items(course_id, "0")
        subjects = []
        direct_files = []
        seen = set()

        for it in items:
            itype = it.get("type")
            idata = it.get("data") if isinstance(it.get("data"), dict) else {}
            if itype == "folder":
                sid = str(it.get("entity_id") or idata.get("id") or "").strip()
                if not sid or sid in seen:
                    continue
                seen.add(sid)
                title = (it.get("title") or idata.get("title") or f"Subject {sid}").strip()
                self.subject_titles[f"{course_id}:{sid}"] = title
                subjects.append(
                    {
                        "id": sid,
                        "title": title,
                        "lessonCount": self._count_media(it),
                    }
                )
            elif itype == "file":
                direct_files.append(it)

        if direct_files:
            subjects.append(
                {
                    "id": "0",
                    "title": "General / Direct Content",
                    "lessonCount": len(direct_files),
                }
            )

        return subjects

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        if subject_id == "0":
            return [{"id": "0", "title": "Main Content"}]

        items = await self._fetch_folder_items(course_id, subject_id)
        chapters = []
        direct_files = []
        seen = set()

        for it in items:
            itype = it.get("type")
            idata = it.get("data") if isinstance(it.get("data"), dict) else {}
            if itype == "folder":
                cid = str(it.get("entity_id") or idata.get("id") or "").strip()
                if not cid or cid in seen:
                    continue
                seen.add(cid)
                title = (it.get("title") or idata.get("title") or f"Chapter {cid}").strip()
                chapters.append(
                    {
                        "id": cid,
                        "title": title,
                        "lessonCount": self._count_media(it),
                    }
                )
            elif itype == "file":
                direct_files.append(it)

        if direct_files:
            subj_title = self.subject_titles.get(f"{course_id}:{subject_id}", "Classes & Notes")
            label = f"{subj_title} (Classes & Notes)" if chapters else subj_title
            chapters.insert(
                0,
                {
                    "id": f"direct:{subject_id}",
                    "title": label,
                    "lessonCount": len(direct_files),
                },
            )

        return chapters

    def _parse_download_urls(self, raw_dl) -> str:
        if not raw_dl:
            return ""
        arr = raw_dl
        if isinstance(raw_dl, str):
            try:
                arr = json.loads(raw_dl)
            except Exception:
                return ""
        if not isinstance(arr, list):
            return ""

        by_pref = {}
        first_url = ""
        for entry in arr:
            if not isinstance(entry, dict):
                continue
            u = (entry.get("url") or "").strip()
            t = (entry.get("title") or "").lower()
            if not u:
                continue
            if not first_url:
                first_url = u
            for q in ("720", "480", "360", "240"):
                if q in t:
                    by_pref[q] = u

        for q in ("720", "480", "360", "240"):
            if q in by_pref:
                return by_pref[q]
        return first_url

    async def _collect_recursive(
        self,
        course_id: str,
        folder_id: str,
        prefix: str,
        out_lessons: list[dict],
        seen_ids: set[str],
        max_depth: int = 3,
        depth: int = 0,
    ):
        items = await self._fetch_folder_items(course_id, folder_id)

        for it in items:
            itype = it.get("type")
            idata = it.get("data") if isinstance(it.get("data"), dict) else {}

            if itype == "file":
                eid = str(it.get("entity_id") or idata.get("id") or "").strip()
                ftype = int(idata.get("file_type") or idata.get("content_type") or 0)
                if not eid or ftype == 5 or eid in seen_ids:
                    continue
                seen_ids.add(eid)

                raw_title = (it.get("title") or idata.get("title") or f"Lesson {eid}").strip()
                title = f"[{prefix}] {raw_title}" if prefix else raw_title
                fallback_url = self._parse_download_urls(idata.get("download_urls"))
                thumb = idata.get("thumbnail") or ""

                self.lesson_ctx[f"{course_id}:{eid}"] = {
                    "file_type": ftype,
                    "title": title,
                    "fallback_url": fallback_url,
                    "thumbnail": thumb,
                }
                out_lessons.append(
                    {
                        "id": eid,
                        "title": f"📄 {title}" if ftype == 1 else title,
                        "durationSeconds": int(idata.get("duration") or 0),
                        "thumbnailUrl": thumb,
                    }
                )
            elif itype == "folder" and depth < max_depth:
                sub_id = str(it.get("entity_id") or idata.get("id") or "").strip()
                sub_name = (it.get("title") or idata.get("title") or "").strip()
                if not sub_id:
                    continue
                next_prefix = f"{prefix} / {sub_name}" if (prefix and sub_name) else (sub_name or prefix)
                await self._collect_recursive(
                    course_id,
                    sub_id,
                    next_prefix,
                    out_lessons,
                    seen_ids,
                    max_depth=max_depth,
                    depth=depth + 1,
                )

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        lessons: list[dict] = []
        seen_ids: set[str] = set()

        if chapter_id.startswith("direct:"):
            real_fid = chapter_id.split(":", 1)[1]
            await self._collect_recursive(
                course_id, real_fid, "", lessons, seen_ids, max_depth=0
            )
        elif chapter_id == "0":
            await self._collect_recursive(
                course_id, "0", "", lessons, seen_ids, max_depth=0
            )
        else:
            await self._collect_recursive(
                course_id, chapter_id, "", lessons, seen_ids, max_depth=3
            )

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

        res = await self._get_json(
            "/mj.php",
            params={"content_id": lesson_id, "course_id": course_id},
        )
        payload = res.get("data") if (isinstance(res, dict) and isinstance(res.get("data"), dict)) else {}
        file_url = (payload.get("file_url") or "").strip()
        ftype = int(payload.get("file_type") or ctx.get("file_type") or 0)

        if not file_url and ctx.get("fallback_url"):
            file_url = ctx["fallback_url"]

        if not file_url:
            err = res.get("_error") if isinstance(res, dict) else ""
            return {
                "_error": err or "No file_url returned by mj.php",
                "_raw": str(res)[:300],
            }

        is_pdf = ftype == 1 or file_url.lower().split("?")[0].endswith(".pdf")
        if is_pdf:
            clean_pdf_title = title.removeprefix("📄 ").strip()
            return {
                "id": lesson_id,
                "title": clean_pdf_title,
                "video": {},
                "pdfs": [{"title": clean_pdf_title, "url": file_url}],
            }

        yt_id = extract_youtube_id(file_url)
        if yt_id:
            video_obj = {"provider": "youtube", "youtubeId": yt_id}
        else:
            video_obj = {"provider": "url", "url": file_url}

        return {
            "id": lesson_id,
            "title": title,
            "video": video_obj,
            "pdfs": [],
            "thumbnailUrl": payload.get("thumbnail") or ctx.get("thumbnail") or "",
            "durationSeconds": int(payload.get("duration") or 0),
        }
