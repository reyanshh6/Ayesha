import asyncio
import base64
import json
import re
import urllib.parse
import uuid

import httpx

ARYA_BASE = "https://stream.aryavidya.cc"
ARYA_XOR_KEY = "fgsbhv235793853rifjb"
BATCHA_JSON_URL = "https://semfy-gros.github.io/batches/batcha.json"

FALLBACK_BASE = "https://civicswallah.nextmate.workers.dev"
FALLBACK_SHIELD_KEY = b"ns-v4-shield-9f2a"


def arya_encode(upstream_path: str) -> str:
    """XOR character-by-character with ARYA_XOR_KEY and Base64 encode."""
    xored = bytes(
        ord(upstream_path[i]) ^ ord(ARYA_XOR_KEY[i % len(ARYA_XOR_KEY)])
        for i in range(len(upstream_path))
    )
    return base64.b64encode(xored).decode("ascii")


def shield_encode(raw_str: str) -> str:
    b = raw_str.encode("utf-8")
    x = bytes(b[i] ^ FALLBACK_SHIELD_KEY[i % len(FALLBACK_SHIELD_KEY)] for i in range(len(b)))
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
            x = bytes(raw[i] ^ FALLBACK_SHIELD_KEY[i % len(FALLBACK_SHIELD_KEY)] for i in range(len(raw)))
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
    """
    Hybrid PW Extractor:
    - All 19,292 batches from semfy-gros.github.io/batches/batcha.json
    - Subjects, Chapters, Lectures & PDFs via stream.aryavidya.cc/arshya/index.php
      (with automatic fallback to civicswallah worker if Cloudflare blocks IP)
    - Video stream signing via civicswallah /api/stream-url & /api/r to bypass
      raw CloudFront 403 & play.php JS challenge gate.
    """

    def __init__(self):
        self._arya_client: httpx.AsyncClient | None = None
        self._fb_client: httpx.AsyncClient | None = None
        self.lesson_ctx: dict[str, dict] = {}
        self._all_batches: list[dict] = []
        self._batches_by_id: dict[str, dict] = {}

    def _get_arya_client(self) -> httpx.AsyncClient:
        if self._arya_client is None or self._arya_client.is_closed:
            self._arya_client = httpx.AsyncClient(
                base_url=ARYA_BASE,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                    ),
                    "Accept": "*/*",
                    "client-type": "WEB",
                    "client-version": "300",
                    "content-type": "application/json",
                    "Referer": f"{ARYA_BASE}/",
                    "Origin": ARYA_BASE,
                },
                timeout=30.0,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=40, max_keepalive_connections=20),
            )
        return self._arya_client

    def _get_fb_client(self) -> httpx.AsyncClient:
        if self._fb_client is None or self._fb_client.is_closed:
            self._fb_client = httpx.AsyncClient(
                base_url=FALLBACK_BASE,
                headers={
                    "User-Agent": (
                        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                    ),
                    "Accept": "application/json, text/plain, */*",
                    "client-type": "WEB",
                    "client-version": "1.0.0",
                    "X-Shield-Encode": "1",
                    "Referer": f"{FALLBACK_BASE}/",
                    "Origin": FALLBACK_BASE,
                },
                timeout=30.0,
                follow_redirects=True,
                limits=httpx.Limits(max_connections=40, max_keepalive_connections=20),
            )
        return self._fb_client

    async def _get_pw_json(self, upstream_path: str):
        """Tries stream.aryavidya.cc/arshya/index.php first, falls back to /api/q."""
        try:
            encoded_meta = arya_encode(upstream_path)
            resp = await self._get_arya_client().get(
                "/arshya/index.php",
                params={"type": "contents", "metaData": encoded_meta},
                headers={"randomid": str(uuid.uuid4())},
            )
            if resp.status_code == 200:
                txt = resp.text.strip()
                if txt.startswith("{") or txt.startswith("["):
                    data = resp.json()
                    if isinstance(data, dict) and (data.get("success") or "data" in data):
                        return data
        except Exception:
            pass

        # Fallback to civicswallah shield proxy
        encoded_fb = shield_encode(
            json.dumps({"path": upstream_path}, separators=(",", ":"))
        )
        try:
            r_fb = await self._get_fb_client().get("/api/q", params={"t": encoded_fb})
            if r_fb.status_code == 200:
                return shield_decode(r_fb.json())
            return {"_error": f"HTTP {r_fb.status_code}", "_raw": r_fb.text[:250]}
        except Exception as e:
            return {"_error": f"Request failed: {e}"}

    async def get_batches(self) -> list[dict]:
        """Loads all 19,292 PW batches from batcha.json (GitHub Pages)."""
        if self._all_batches:
            return self._all_batches

        result: list[dict] = []
        seen: set[str] = set()
        try:
            async with httpx.AsyncClient(timeout=45.0, follow_redirects=True) as client:
                resp = await client.get(
                    BATCHA_JSON_URL,
                    headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
                )
                if resp.status_code == 200:
                    payload = resp.json()
                    raw_lists = []
                    if isinstance(payload, dict):
                        if isinstance(payload.get("batches"), list):
                            raw_lists.extend(payload["batches"])
                        if isinstance(payload.get("vidyapeeth_batches"), list):
                            raw_lists.extend(payload["vidyapeeth_batches"])
                    elif isinstance(payload, list):
                        raw_lists.extend(payload)

                    for b in raw_lists:
                        if not isinstance(b, dict):
                            continue
                        bid = str(b.get("batch_id") or b.get("_id") or b.get("id") or "").strip()
                        if not bid or bid in seen:
                            continue
                        seen.add(bid)
                        name = (b.get("name") or b.get("title") or f"Batch {bid}").strip()
                        exam = (b.get("exam") or "").strip()
                        label = f"{name} [{exam}]" if (exam and exam.lower() not in name.lower()) else name
                        item = {
                            "id": bid,
                            "title": label,
                            "thumbnail": b.get("photo") or b.get("previewImage") or "",
                        }
                        result.append(item)
                        self._batches_by_id[bid] = item
        except Exception:
            pass

        if result:
            self._all_batches = result
            return result

        # Fallback if GitHub Pages unreachable
        try:
            r0 = await self._get_fb_client().get("/api/batches", params={"limit": "60"})
            if r0.status_code == 200:
                d = shield_decode(r0.json())
                items = d.get("items") if isinstance(d, dict) else []
                for b in items:
                    if not isinstance(b, dict):
                        continue
                    bid = str(b.get("_id") or b.get("id") or "").strip()
                    if not bid or bid in seen:
                        continue
                    seen.add(bid)
                    item = {
                        "id": bid,
                        "title": (b.get("name") or b.get("title") or f"Batch {bid}").strip(),
                        "thumbnail": b.get("previewImage") or "",
                    }
                    result.append(item)
                    self._batches_by_id[bid] = item
        except Exception:
            pass

        self._all_batches = result
        return result

    async def search_batches(self, query: str) -> list[dict]:
        """Instant search across all 19,292 batches from batcha.json."""
        all_items = await self.get_batches()
        tokens = [t for t in query.lower().strip().split() if t]
        if not tokens:
            return all_items[:25]
        return [
            b
            for b in all_items
            if all(tok in (b.get("title") or "").lower() for tok in tokens)
        ]

    async def get_batch_info(self, course_id: str) -> dict | None:
        if course_id in self._batches_by_id:
            return self._batches_by_id[course_id]
        await self.get_batches()
        if course_id in self._batches_by_id:
            return self._batches_by_id[course_id]

        resp = await self._get_pw_json(f"/v3/batches/{course_id}/details")
        if not isinstance(resp, dict) or resp.get("_error"):
            return None
        root = resp.get("data") if isinstance(resp.get("data"), dict) else resp
        name = (root.get("name") or root.get("title") or "").strip() if isinstance(root, dict) else ""
        if not name and not (isinstance(root, dict) and root.get("subjects")):
            return None
        info = {
            "id": str(course_id),
            "title": name or f"PW Batch {course_id}",
            "thumbnail": root.get("previewImage") or "",
        }
        self._batches_by_id[str(course_id)] = info
        return info

    async def get_subjects(self, course_id: str) -> list[dict]:
        resp = await self._get_pw_json(f"/v3/batches/{course_id}/details")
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
            resp = await self._get_pw_json(
                f"/v1/batches/{course_id}/subject/{subject_id}/topics?page={page}&limit=20"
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
        # AryaVidya report confirms baseUrl + key downloads directly at HTTP 200
        if raw_url.startswith("http"):
            return raw_url
        safe_fn = urllib.parse.quote(f"{title[:50]}.pdf", safe="")
        return f"{FALLBACK_BASE}/api/pdf?t={shield_encode(raw_url)}&filename={safe_fn}&dl=1"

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

        # 1. Lectures (v3 batch-subject-schedules)
        skip = 0
        limit = 20
        for _ in range(40):
            resp = await self._get_pw_json(
                f"/batch-service/v3/batch-subject-schedules/{course_id}/subject/{subject_id}/contents"
                f"?skip={skip}&limit={limit}&contentType=LECTURES&contentFilter=ALL&tagId={chapter_id}"
            )
            items = resp.get("data") if (isinstance(resp, dict) and isinstance(resp.get("data"), list)) else (
                resp if isinstance(resp, list) else []
            )
            if not items:
                break

            for it in items:
                if not isinstance(it, dict):
                    continue
                sid = str(it.get("_id") or it.get("id") or "").strip()
                lid = f"v:LECTURES:{sid}"
                if not sid or lid in seen_ids:
                    continue
                seen_ids.add(lid)

                title = (it.get("topic") or it.get("title") or it.get("name") or f"Lecture {sid}").strip()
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

        # 2. DPP Videos, Class Notes, DPP PDFs (/v2/batches/.../contents)
        v2_types = (
            ("DppVideos", "v", "[DPP Video] "),
            ("notes", "p", "[Notes] "),
            ("DppNotes", "p", "[DPP] "),
        )
        for ctype, kind_flag, tag_prefix in v2_types:
            for page in range(1, 25):
                resp = await self._get_pw_json(
                    f"/v2/batches/{course_id}/subject/{subject_id}/contents"
                    f"?tag={chapter_id}&contentType={ctype}&page={page}"
                )
                items = resp.get("data") if (isinstance(resp, dict) and isinstance(resp.get("data"), list)) else (
                    resp if isinstance(resp, list) else []
                )
                if not items:
                    break

                for it in items:
                    if not isinstance(it, dict):
                        continue
                    item_id = str(it.get("_id") or it.get("id") or "").strip()
                    lid = f"{kind_flag}:{ctype}:{item_id}"
                    if not item_id or lid in seen_ids:
                        continue
                    seen_ids.add(lid)

                    raw_title = (it.get("topic") or it.get("title") or it.get("name") or f"{ctype} {item_id}").strip()
                    title = f"{tag_prefix}{raw_title}"
                    pdfs = self._extract_pdfs_from_item(it, title)

                    if kind_flag == "p":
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
                    else:
                        vdet = it.get("videoDetails") if isinstance(it.get("videoDetails"), dict) else {}
                        vid_id = str(vdet.get("_id") or vdet.get("id") or item_id).strip()
                        thumb = vdet.get("image") or it.get("image") or ""
                        self.lesson_ctx[f"{course_id}:{lid}"] = {
                            "kind": "video",
                            "subject_id": subject_id,
                            "chapter_id": chapter_id,
                            "schedule_id": item_id,
                            "lecture_id": item_id,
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

                if len(items) < 20:
                    break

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

        subj_id = ctx.get("subject_id") or subject_id or ""
        chap_id = ctx.get("chapter_id") or chapter_id or ""
        sched_id = ctx.get("schedule_id") or lesson_id.split(":")[-1]
        lec_id = ctx.get("lecture_id") or sched_id
        vid_id = ctx.get("video_id") or sched_id
        raw_url = ctx.get("raw_url") or ""
        pdfs = list(ctx.get("pdfs") or [])
        thumb = ctx.get("thumbnail") or ""

        # Step 1: Resolve schedule-details via AryaVidya proxy (gets exact videoUrl & PDFs)
        if subj_id and sched_id:
            det = await self._get_pw_json(
                f"/v1/batches/{course_id}/subject/{subj_id}/schedule/{sched_id}/schedule-details"
            )
            if isinstance(det, dict) and not det.get("_error"):
                ddata = det.get("data") if isinstance(det.get("data"), dict) else det
                if isinstance(ddata, dict):
                    vdet = ddata.get("videoDetails") if isinstance(ddata.get("videoDetails"), dict) else {}
                    raw_url = (ddata.get("url") or vdet.get("videoUrl") or raw_url).strip()
                    vid_id = str(vdet.get("_id") or vdet.get("id") or vid_id).strip()
                    thumb = vdet.get("image") or ddata.get("image") or thumb
                    extra_pdfs = self._extract_pdfs_from_item(ddata, title)
                    if extra_pdfs:
                        seen_u = {p["url"] for p in pdfs}
                        for ep in extra_pdfs:
                            if ep["url"] not in seen_u:
                                pdfs.append(ep)
                                seen_u.add(ep["url"])

        # Check if YouTube
        if ctx.get("url_type") == "youtube" or extract_youtube_id(raw_url):
            yt_id = extract_youtube_id(raw_url)
            if yt_id:
                return {
                    "id": lesson_id,
                    "title": title,
                    "video": {"provider": "youtube", "youtubeId": yt_id},
                    "pdfs": pdfs,
                    "thumbnailUrl": thumb,
                }

        # Step 2: Check if raw_url already has signed CloudFront params
        if raw_url.startswith("http") and any(
            k in raw_url for k in ("Policy=", "Signature=", "Key-Pair-Id=", "token=")
        ):
            return {
                "id": lesson_id,
                "title": title,
                "video": {"provider": "url", "url": raw_url},
                "pdfs": pdfs,
                "thumbnailUrl": thumb,
            }

        # Step 3: Sign stream via server-side stream signer (since raw CloudFront .mpd returns 403
        # and stream.aryavidya.cc/play.php is behind a Cloudflare JS challenge)
        stream_path = ""
        fb_client = self._get_fb_client()

        try:
            r1 = await fb_client.get(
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
            encoded_r = shield_encode(
                json.dumps(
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
                    separators=(",", ":"),
                )
            )
            try:
                r2 = await fb_client.get("/api/r", params={"t": encoded_r})
                if r2.status_code == 200:
                    d2 = shield_decode(r2.json())
                    inner2 = d2.get("data") if isinstance(d2.get("data"), dict) else d2
                    if isinstance(inner2, dict):
                        stream_path = (
                            inner2.get("streamUrl")
                            or inner2.get("hlsUrl")
                            or inner2.get("hlsStreamUrl")
                            or ""
                        ).strip()
            except Exception:
                pass

        if not stream_path:
            if pdfs:
                return {
                    "id": lesson_id,
                    "title": title,
                    "video": {},
                    "pdfs": pdfs,
                }
            return {"_error": "No signed streamUrl returned for PW lecture"}

        yt_id = extract_youtube_id(stream_path)
        if yt_id:
            video_obj = {"provider": "youtube", "youtubeId": yt_id}
        else:
            full_stream = (
                f"{FALLBACK_BASE}{stream_path}"
                if stream_path.startswith("/")
                else stream_path
            )
            enc_stream = urllib.parse.quote(full_stream, safe="")
            enc_title = urllib.parse.quote(title[:80], safe="")
            proxy_m3u8 = (
                f"{FALLBACK_BASE}/api/download-lecture?streamUrl={enc_stream}&title={enc_title}"
            )
            pw_headers = {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
                ),
                "Referer": f"{FALLBACK_BASE}/",
                "Origin": FALLBACK_BASE,
            }
            video_obj = {
                "provider": "url",
                "url": full_stream,
                "proxy_url": proxy_m3u8,
                "headers": pw_headers,
            }

        return {
            "id": lesson_id,
            "title": title,
            "video": video_obj,
            "pdfs": pdfs,
            "thumbnailUrl": thumb,
        }
