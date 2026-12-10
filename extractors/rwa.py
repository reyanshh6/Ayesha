import httpx

BASE_URL = "https://rwa.studybeepro.site"


class RWAClient:
    def __init__(self):
        self.headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            )
        }

    async def _get_json(self, path: str, params: dict | None = None) -> dict:
        async with httpx.AsyncClient(
            base_url=BASE_URL,
            headers=self.headers,
            timeout=30.0,
            follow_redirects=True,
        ) as client:
            resp = await client.get(path, params=params)
            if resp.status_code != 200:
                return {}
            try:
                return resp.json()
            except Exception:
                return {}

    async def get_batches(self) -> list[dict]:
        data = await self._get_json("/batches.php")
        return data.get("batches", []) if isinstance(data, dict) else []

    async def _fetch_paginated(
        self, path: str, base_params: dict, wrapped: bool
    ) -> list[dict]:
        all_items: list[dict] = []
        seen_ids: set[str] = set()
        cursor: str | None = None

        for _ in range(50):  # Safety cap (up to 2500 items)
            params = dict(base_params)
            if cursor:
                params["cursor"] = cursor

            resp = await self._get_json(path, params=params)
            if not isinstance(resp, dict):
                break

            if wrapped:
                if resp.get("owned_api_used") is not True:
                    break
                payload = resp.get("data") or {}
            else:
                payload = resp

            items = payload.get("items") or []
            if not items:
                break

            new_added = 0
            for item in items:
                item_id = str(item.get("id", ""))
                if item_id and item_id not in seen_ids:
                    seen_ids.add(item_id)
                    all_items.append(item)
                    new_added += 1

            # Agar PHP cursor forward nahi kar raha aur wahi items wapas aaye -> break
            if new_added == 0:
                break

            next_cursor = payload.get("nextCursor") or resp.get("nextCursor")
            if not next_cursor or next_cursor == cursor:
                break
            cursor = str(next_cursor)

        return all_items

    async def _owned_with_fallback(
        self, owned_params: dict, fallback_params: dict
    ) -> list[dict]:
        items = await self._fetch_paginated(
            "/owned_content_api.php", owned_params, wrapped=True
        )
        if items:
            return items
        return await self._fetch_paginated(
            "/api.php", fallback_params, wrapped=False
        )

    async def get_combo(self, course_id: str) -> list[dict]:
        data = await self._get_json(
            "/api.php",
            params={"action": "combo", "course_id": course_id, "limit": 50},
        )
        if not isinstance(data, dict):
            return []
        items = (
            data.get("items")
            or (data.get("data") or {}).get("items")
            or data.get("batches")
            or []
        )
        result = []
        for item in items:
            if isinstance(item, dict) and item.get("id"):
                copy_item = dict(item)
                copy_item["_is_combo"] = True
                result.append(copy_item)
        return result

    async def get_subjects(self, course_id: str) -> list[dict]:
        combo_items = await self.get_combo(course_id)
        subjects = await self._owned_with_fallback(
            owned_params={"type": "subjects", "course_id": course_id, "limit": 50},
            fallback_params={"action": "subjects", "course_id": course_id, "limit": 50},
        )
        merged = []
        seen_ids = set()
        for item in combo_items + subjects:
            item_id = str(item.get("id", ""))
            if item_id and item_id not in seen_ids:
                seen_ids.add(item_id)
                merged.append(item)
        return merged

    async def get_chapters(self, course_id: str, subject_id: str) -> list[dict]:
        return await self._owned_with_fallback(
            owned_params={
                "type": "chapters",
                "course_id": course_id,
                "subject_id": subject_id,
                "limit": 50,
            },
            fallback_params={
                "action": "chapters",
                "course_id": course_id,
                "subject_id": subject_id,
                "limit": 50,
            },
        )

    async def get_lessons(
        self, course_id: str, subject_id: str, chapter_id: str
    ) -> list[dict]:
        return await self._owned_with_fallback(
            owned_params={
                "type": "lessons",
                "course_id": course_id,
                "subject_id": subject_id,
                "chapter_id": chapter_id,
                "limit": 50,
            },
            fallback_params={
                "action": "lessons",
                "course_id": course_id,
                "subject_id": subject_id,
                "chapter_id": chapter_id,
                "limit": 50,
            },
        )

    async def get_lesson_play(self, course_id: str, lesson_id: str) -> dict:
        return await self._get_json(
            "/play.php",
            params={"course_id": course_id, "lesson_id": lesson_id},
        )
