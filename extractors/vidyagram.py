import hashlib
import json
import re
import urllib.parse

import httpx

BASE_URL = "https://vidyagram.studybeepro.site"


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


class VidyagramClient:
    def __init__(self):
        self._client: httpx.AsyncClient | None = None
        self.path_map: dict[str, list[str]] = {}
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

    def _register_path(self, course_id: str, path: list[str]) -> str:
        raw = json.dumps(path, separators=(",", ":"), ensure_ascii=False)
        pid = hashlib.md5(raw.encode("utf-8")).hexdigest()[:8]
        self.path_map[f"{course_id}:{pid}"] = list(path)
        return pid

    async def _fetch_folder(self, course_id: str, path: list[str] | None = None) -> dict:
        params: dict[str, str] = {"action": "folder", "courseId": course_id}
        if path:
            params["path"] = json.dumps(path, separators=(",", ":"), ensure_ascii=False)
        resp = await self._get_json("/api.php", params=params)
        if not isinstance(resp, dict) or resp.get("_error"):
            return {}
        data = resp.get("data")
        return data if isinstance(data, dict) else {}

    async def get_batches(self) -> list[dict]:
        resp = await self._get_json("/batches.php")
        items = resp.get("data") if isinstance(resp, dict) else None
        if not isinstance(items, list):
            return []

        result = []
        seen = set()
        for b in items:
            if not isinstance(b, dict):
                continue
            bid = str(b.get("id") or b.get("_id") or "").strip()
            if not bid or bid in seen:
                continue
            seen.add(bid)
            result.append(
                {
                    "id": bid,
                    "title": (b.get("name") or b.get("title") or f"Batch {bid}").strip(),
                    "thumbnail": b.get("thumbnail") or b.get("image") or "",
                }
            )
        return result

    async def get_subjects(self, course_id: str) -> list[dict]:
        data = await self._fetch_folder(course_id, [])
        folders = sorted(
            [f for f in (data.get("folders") or []) if isinstance(f, dict)],
            key=lambda x: x.get("position", 999999),
        )

        subjects = []
        for f in folders:
            fname = (f.get("name") or "Folder").strip()
            pid = self._register_path(course_id, [fname])
            cnt = int(f.get("videos") or 0)
            subjects.append({"id": pid, "title": fname, "lessonCount": cnt})

        direct_classes = data.get("classes") or []
        direct_pdfs = data.get("pdfs") or []
        if direct_classes or direct_pdfs:
            root_pid = self._register_path(course_id, [])
            subjects.append(
                {
                    "id": root_pid,
                    "title": "General / Direct Content",
                    "lessonCount": len(direct_classes) + len(direct_pdfs),
                }
            )

        return subjects

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        base_path = self.path_map.get(f"{course_id}:{subject_id}")
        if base_path is None:
            await self.get_subjects(course_id)
            base_path = self.path_map.get(f"{course_id}:{subject_id}")
        if base_path is None:
            return []

        if base_path == []:
            root_pid = self._register_path(course_id, [])
            return [{"id": root_pid, "title": "Main Content"}]

        data = await self._fetch_folder(course_id, base_path)
        subfolders = sorted(
            [f for f in (data.get("folders") or []) if isinstance(f, dict)],
            key=lambda x: x.get("position", 999999),
        )

        chapters = []
        for sf in subfolders:
            sf_name = (sf.get("name") or "Chapter").strip()
            ch_path = base_path + [sf_name]
            pid = self._register_path(course_id, ch_path)
            cnt = int(sf.get("videos") or 0)
            chapters.append({"id": pid, "title": sf_name, "lessonCount": cnt})

        direct_classes = data.get("classes") or []
        direct_pdfs = data.get("pdfs") or []
        if direct_classes or direct_pdfs:
            direct_pid = self._register_path(course_id, base_path)
            label = (
                f"{base_path[-1]} (Classes & Notes)"
                if chapters
                else base_path[-1]
            )
            chapters.insert(
                0,
                {
                    "id": direct_pid,
                    "title": label,
                    "lessonCount": len(direct_classes) + len(direct_pdfs),
                },
            )

        return chapters

    async def _collect_recursive(
        self,
        course_id: str,
        path: list[str],
        prefix: str,
        out_lessons: list[dict],
        seen_ids: set[str],
        depth: int = 0,
    ):
        data = await self._fetch_folder(course_id, path)

        classes = sorted(
            [c for c in (data.get("classes") or []) if isinstance(c, dict)],
            key=lambda x: x.get("priority", 999999),
        )
        for cls in classes:
            vid_id = str(
                cls.get("classId") or cls.get("_id") or cls.get("courseClassId") or ""
            ).strip()
            if not vid_id:
                continue
            lid = f"v:{vid_id}"
            if lid in seen_ids:
                continue
            seen_ids.add(lid)

            raw_title = (cls.get("title") or cls.get("name") or f"Class {vid_id}").strip()
            title = f"[{prefix}] {raw_title}" if prefix else raw_title
            class_pdfs = [
                p for p in (cls.get("classPdf") or []) if isinstance(p, dict)
            ]

            self.lesson_ctx[f"{course_id}:{lid}"] = {
                "type": "video",
                "video_id": vid_id,
                "title": title,
                "raw": cls,
                "class_pdfs": class_pdfs,
            }
            out_lessons.append(
                {
                    "id": lid,
                    "title": title,
                    "durationSeconds": int(cls.get("duration") or 0),
                    "thumbnailUrl": cls.get("thumbnail") or cls.get("image") or "",
                }
            )

        pdfs = sorted(
            [p for p in (data.get("pdfs") or []) if isinstance(p, dict)],
            key=lambda x: x.get("priority", 999999),
        )
        for p in pdfs:
            pdf_id = str(p.get("id") or p.get("_id") or "").strip()
            if not pdf_id:
                continue
            lid = f"p:{pdf_id}"
            if lid in seen_ids:
                continue
            seen_ids.add(lid)

            raw_title = (p.get("title") or p.get("name") or f"PDF {pdf_id}").strip()
            title = f"[{prefix}] {raw_title}" if prefix else raw_title

            self.lesson_ctx[f"{course_id}:{lid}"] = {
                "type": "pdf",
                "pdf_id": pdf_id,
                "title": title,
            }
            out_lessons.append(
                {
                    "id": lid,
                    "title": f"📄 {title}",
                    "durationSeconds": 0,
                    "thumbnailUrl": "",
                }
            )

        # Agar chapter ke andar bhi sub-folders hain (3rd level), toh unhe bhi kram se add karo
        if depth < 3:
            subfolders = sorted(
                [f for f in (data.get("folders") or []) if isinstance(f, dict)],
                key=lambda x: x.get("position", 999999),
            )
            for sf in subfolders:
                sf_name = (sf.get("name") or "").strip()
                if not sf_name:
                    continue
                next_prefix = f"{prefix} / {sf_name}" if prefix else sf_name
                await self._collect_recursive(
                    course_id,
                    path + [sf_name],
                    next_prefix,
                    out_lessons,
                    seen_ids,
                    depth + 1,
                )

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        ch_path = self.path_map.get(f"{course_id}:{chapter_id}")
        if ch_path is None:
            await self.get_chapters(course_id, subject_id)
            ch_path = self.path_map.get(f"{course_id}:{chapter_id}")
        if ch_path is None:
            return []

        subj_path = self.path_map.get(f"{course_id}:{subject_id}")
        # Agar chapter_id direct subject_id ke barabar hai toh nested folders dobara traverse mat karo
        max_depth = 0 if (subj_path is not None and ch_path == subj_path) else 3

        lessons: list[dict] = []
        seen_ids: set[str] = set()
        await self._collect_recursive(
            course_id, ch_path, "", lessons, seen_ids, depth=3 - max_depth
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

        # 1. Standalone PDF
        if lesson_id.startswith("p:") or ctx.get("type") == "pdf":
            pdf_id = ctx.get("pdf_id") or lesson_id.split(":", 1)[-1]
            res = await self._get_json(
                "/play.php",
                params={"type": "pdf", "course_id": course_id, "pdf_id": pdf_id},
            )
            if not isinstance(res, dict) or res.get("_error"):
                return res if isinstance(res, dict) else {"_error": "PDF play failed"}
            pdf_url = ((res.get("data") or {}).get("url") or "").strip()
            if not pdf_url:
                return {"_error": "No PDF URL returned", "_raw": str(res)[:300]}
            return {
                "id": lesson_id,
                "title": title,
                "video": {},
                "pdfs": [{"title": title, "url": pdf_url}],
            }

        # 2. Video Class + Attached Class PDFs
        vid_id = ctx.get("video_id") or (
            lesson_id.split(":", 1)[-1] if ":" in lesson_id else lesson_id
        )
        raw = ctx.get("raw") or {}
        video_obj = {}

        yt_candidate = str(
            raw.get("class_link")
            or raw.get("link")
            or raw.get("youtubeUrl")
            or raw.get("videoUrl")
            or ""
        ).strip()
        if raw.get("isYoutubeRedirect") or (
            yt_candidate and "youtu" in yt_candidate.lower()
        ):
            yt_id = extract_youtube_id(yt_candidate)
            if yt_id:
                video_obj = {"provider": "youtube", "youtubeId": yt_id}

        play_res = {}
        if not video_obj:
            play_res = await self._get_json(
                "/play.php",
                params={"course_id": course_id, "video_id": vid_id},
            )
            if isinstance(play_res, dict) and not play_res.get("_error"):
                stream_url = ((play_res.get("data") or {}).get("url") or "").strip()
                if stream_url:
                    yt_id = extract_youtube_id(stream_url)
                    if yt_id:
                        video_obj = {"provider": "youtube", "youtubeId": yt_id}
                    elif ".m3u8" in stream_url.lower():
                        # BunnyCDN token ko child .m3u8 aur .ts segments me pass karne ke liye hlsproxy.php zaruri hai
                        encoded_m3u8 = urllib.parse.quote(stream_url, safe="")
                        proxied_url = f"{BASE_URL}/hlsproxy.php?url={encoded_m3u8}"
                        video_obj = {"provider": "url", "url": proxied_url}
                    else:
                        video_obj = {"provider": "url", "url": stream_url}

        pdfs = []
        for cp in ctx.get("class_pdfs") or []:
            cp_id = str(cp.get("id") or cp.get("_id") or "").strip()
            if not cp_id:
                continue
            pres = await self._get_json(
                "/play.php",
                params={
                    "type": "pdf",
                    "course_id": course_id,
                    "pdf_id": cp_id,
                    "class_id": vid_id,
                },
            )
            if isinstance(pres, dict) and not pres.get("_error"):
                cp_url = ((pres.get("data") or {}).get("url") or "").strip()
                if cp_url:
                    cp_title = (cp.get("title") or title).replace(".pdf", "").strip()
                    pdfs.append({"title": cp_title, "url": cp_url})

        if not video_obj and not pdfs:
            err = play_res.get("_error") if isinstance(play_res, dict) else ""
            return {
                "_error": err or "No video or PDF returned by play.php",
                "_raw": str(play_res)[:300],
            }

        return {
            "id": lesson_id,
            "title": title,
            "video": video_obj,
            "pdfs": pdfs,
        }
