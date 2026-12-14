import asyncio
import logging
import os
import time
from collections import Counter
from typing import Dict, List, Optional

import httpx

from database import supabase

logger = logging.getLogger("uvicorn.error")
BASE_API_URL = "https://workflow.base.vn/extapi/v1"

PAGE_LIMIT = 100
MAX_PAGES = 200          # 200 trang x 100 job = 20.000 job; vượt quá thì coi là bất thường
MAX_EMPTY_STREAK = 2     # Số trang liên tiếp không có job mới trước khi dừng (chịu được page 0 hoặc 1)
PAGE_RETRY_ATTEMPTS = 2  # Số lần thử lại mỗi trang nếu gặp lỗi mạng/5xx tạm thời


class BaseClient:
    def __init__(self):
        self._cache: Optional[Dict[str, str]] = None
        self._last_updated: float = 0
        self._default_ttl: float = 60.0

    def _get_env_defaults(self) -> Dict[str, str]:
        return {
            "base_repair_token": os.getenv("BASE_REPAIR_TOKEN", "").strip(),
            "base_storage_token": os.getenv("BASE_STORAGE_TOKEN", "").strip(),
            "base_delivery_token": os.getenv("BASE_DELIVERY_TOKEN", "").strip(),
            "base_warranty_token": os.getenv("BASE_WARRANTY_TOKEN", "").strip(),
            "base_recept_token": os.getenv("BASE_RECEPT_TOKEN", "").strip(),
            "base_table_token": os.getenv("BASE_TABLE_TOKEN", "").strip(),
            "base_cleaning_token": os.getenv("BASE_CLEANING_TOKEN", "").strip(),
            "workflow_repair_id": os.getenv("WORKFLOW_REPAIR_ID", "18190").strip(),
            "workflow_storage_id": os.getenv("WORKFLOW_STORAGE_ID", "18720").strip(),
            "workflow_delivery_id": os.getenv("WORKFLOW_DELIVERY_ID", "18249").strip(),
            "workflow_cleaning_id": os.getenv("WORKFLOW_CLEANING_ID", "19844").strip(),
        }

    def _current_ttl(self) -> float:
        if self._cache and "cache_ttl_seconds" in self._cache:
            try:
                return max(5.0, float(self._cache["cache_ttl_seconds"]))
            except (ValueError, TypeError):
                pass
        return self._default_ttl

    async def _get_settings(self) -> Dict[str, str]:
        now = time.time()
        if self._cache and (now - self._last_updated) < self._current_ttl():
            return self._cache

        merged = self._get_env_defaults()

        try:
            res = await asyncio.to_thread(
                lambda: supabase.table("system_settings").select("key, value").execute()
            )
            if res.data:
                for item in res.data:
                    raw_key = item.get("key")
                    raw_val = item.get("value")
                    if raw_key is None or raw_val is None:
                        continue
                    key = str(raw_key).strip()
                    val = str(raw_val).strip()
                    if key and val and val.lower() != "none":
                        merged[key] = val

                self._cache = merged
                self._last_updated = now
                return self._cache
        except Exception as e:
            logger.error(f"Lỗi tải system_settings: {e}")
            if self._cache:
                return self._cache

        return merged

    _TOKEN_ERR_MARKERS = (
        "access_token_invalid",
        "access_token_v2_invalid",
        "access_token_v2_not_found",
        "access_token_v2_expired",
    )

    def _get_candidate_tokens(self, app_name: str, settings: Dict[str, str]) -> List[tuple[str, str]]:
        app = (app_name or "repair").strip().lower()
        candidates: List[tuple[str, str]] = []
        seen = set()

        def _add(label: str, raw_val: Optional[str]):
            val = str(raw_val or "").strip()
            if val and val.lower() != "none" and not val.lower().startswith(("http://", "https://")) and val not in seen:
                seen.add(val)
                candidates.append((label, val))

        if app in {"cleaning", "ktdm"}:
            _add("base_cleaning_token", settings.get("base_cleaning_token"))
            _add("base_cleaning_webhook_create_url", settings.get("base_cleaning_webhook_create_url"))
            for fb_key in (
                "base_recept_token",
                "base_repair_token",
                "base_storage_token",
                "base_delivery_token",
                "base_warranty_token",
                "base_table_token",
            ):
                _add(fb_key, settings.get(fb_key))
            return candidates

        token_key = f"base_{app}_token"
        _add(token_key, settings.get(token_key))
        return candidates

    async def get_token_and_wf(self, app_name: str = "repair") -> tuple[str, str]:
        app = (app_name or "repair").strip().lower()
        settings = await self._get_settings()

        if app in {"cleaning", "ktdm"}:
            wf_id = (
                settings.get("base_cleaning_workflow_id")
                or settings.get("workflow_cleaning_id")
                or settings.get("workflow_cleaning")
                or "19844"
            ).strip()
        else:
            wf_key = f"workflow_{app}_id"
            wf_key_alt = f"workflow_{app}"
            wf_id = (settings.get(wf_key) or settings.get(wf_key_alt, "")).strip()

        candidates = self._get_candidate_tokens(app, settings)
        token = candidates[0][1] if candidates else ""
        return token, wf_id

    async def fetch_job_detail(
        self, job_id: str, preferred_apps: Optional[List[str]] = None
    ) -> Optional[dict]:
        """
        Gọi Base API (/extapi/v1/job/get) để lấy full dữ liệu 1 công việc
        (bao gồm workflow_id, gen_prev, custom_fields, form, content) khi webhook gửi thiếu.
        """
        jid = str(job_id or "").strip()
        if not jid:
            return None

        settings = await self._get_settings()
        apps_order = preferred_apps or ["storage", "delivery", "repair", "cleaning"]
        token_candidates: List[tuple[str, str]] = []
        seen_tokens = set()

        for app in apps_order:
            for label, tok in self._get_candidate_tokens(app, settings):
                if tok not in seen_tokens:
                    seen_tokens.add(tok)
                    token_candidates.append((f"{app}:{label}", tok))

        async with httpx.AsyncClient(timeout=8.0) as client:
            for label, token in token_candidates:
                for key_name in ("access_token_v2", "access_token"):
                    try:
                        res = await client.post(
                            f"{BASE_API_URL}/job/get",
                            data={key_name: token, "id": jid},
                        )
                        if res.status_code != 200:
                            continue
                        data = res.json()
                        if not isinstance(data, dict):
                            continue

                        resp_code = data.get("code")
                        if resp_code is not None and str(resp_code).strip() not in {"1", "200"}:
                            err_msg = str(data.get("message") or "").lower()
                            if any(m in err_msg for m in self._TOKEN_ERR_MARKERS):
                                continue
                            break

                        job_obj = data.get("job") or data.get("data")
                        if isinstance(job_obj, dict) and str(job_obj.get("id") or "").strip():
                            logger.info(
                                f"🔎 [BASE-JOB-GET] Lấy chi tiết job {jid} thành công qua [{label}] ({key_name}) "
                                f"(wf={job_obj.get('workflow_id') or job_obj.get('wf_id')})"
                            )
                            return job_obj
                    except Exception as e:
                        logger.warning(f"[BASE-JOB-GET] Lỗi gọi job/get ({label}, {key_name}, job={jid}): {e}")

        return None

    async def _post_page_with_retry(
        self, client: httpx.AsyncClient, url: str, form_data: dict, app_name: str, page: int
    ) -> Optional[dict]:
        """Gọi 1 trang Base API có retry nhẹ cho lỗi mạng hoặc lỗi 5xx."""
        for attempt in range(1, PAGE_RETRY_ATTEMPTS + 1):
            try:
                res = await client.post(url, data=form_data)
                if res.status_code == 200:
                    data = res.json()
                    if not isinstance(data, dict):
                        logger.error(
                            f"Base API trả về định dạng lạ ({app_name}, page {page}): {str(data)[:300]}"
                        )
                        return None
                    return data

                logger.warning(
                    f"Base API HTTP [{res.status_code}] ({app_name}, page {page}, lần {attempt}/{PAGE_RETRY_ATTEMPTS}): {res.text[:200]}"
                )
                if 400 <= res.status_code < 500:
                    return None
            except Exception as e:
                logger.warning(
                    f"Lỗi kết nối Base API ({app_name}, page {page}, lần {attempt}/{PAGE_RETRY_ATTEMPTS}): {e}"
                )

            if attempt < PAGE_RETRY_ATTEMPTS:
                await asyncio.sleep(0.6 * attempt)

        return None

    async def fetch_jobs(
        self, app_name: str = "repair", max_items: Optional[int] = None
    ) -> Optional[List[dict]]:
        """
        Lấy danh sách Jobs của workflow trên Base.
        Nếu truyền max_items (vd: 10, 20, 50), chỉ lấy đúng số lượng job mới nhất.
        """
        app = (app_name or "repair").strip().lower()
        settings = await self._get_settings()
        _, wf_id = await self.get_token_and_wf(app)
        token_candidates = self._get_candidate_tokens(app, settings)

        if not token_candidates or not wf_id:
            logger.warning(
                f"⚠️ [BASE-CONFIG] Thiếu Token hoặc Workflow ID cho app '{app}' (tokens={len(token_candidates)}, wf_id='{wf_id}')"
            )
            return None

        page_limit = min(PAGE_LIMIT, max_items) if (max_items and max_items > 0) else PAGE_LIMIT
        all_jobs: List[dict] = []
        seen_ids = set()
        page = 0
        empty_streak = 0
        active_auth: Optional[tuple[str, str, str]] = None

        async with httpx.AsyncClient(timeout=20.0) as client:
            while page < MAX_PAGES:
                data: Optional[dict] = None

                if active_auth is None:
                    last_err_text = ""
                    for tok_label, tok_val in token_candidates:
                        for key_name in ("access_token_v2", "access_token"):
                            resp_data = await self._post_page_with_retry(
                                client=client,
                                url=f"{BASE_API_URL}/jobs/get",
                                form_data={
                                    key_name: tok_val,
                                    "workflow_id": wf_id,
                                    "limit": page_limit,
                                    "page": page,
                                    "type": "all",
                                },
                                app_name=app,
                                page=page,
                            )
                            if resp_data is None:
                                return None

                            resp_code = resp_data.get("code")
                            if resp_code is not None and str(resp_code).strip() not in {"1", "200"}:
                                last_err_text = str(resp_data)[:300]
                                err_msg = str(resp_data.get("message") or "").lower()
                                if any(m in err_msg for m in self._TOKEN_ERR_MARKERS):
                                    continue
                                logger.error(f"Base API báo lỗi ({app}, page {page}): {last_err_text}")
                                return None

                            active_auth = (tok_label, tok_val, key_name)
                            data = resp_data
                            break
                        if active_auth is not None:
                            break

                    if active_auth is None or data is None:
                        logger.error(f"Base API báo lỗi xác thực ({app}, page {page}): {last_err_text}")
                        return None
                else:
                    tok_label, tok_val, key_name = active_auth
                    data = await self._post_page_with_retry(
                        client=client,
                        url=f"{BASE_API_URL}/jobs/get",
                        form_data={
                            key_name: tok_val,
                            "workflow_id": wf_id,
                            "limit": page_limit,
                            "page": page,
                            "type": "all",
                        },
                        app_name=app,
                        page=page,
                    )
                    if data is None:
                        return None

                    resp_code = data.get("code")
                    if resp_code is not None and str(resp_code).strip() not in {"1", "200"}:
                        logger.error(f"Base API báo lỗi ({app}, page {page}): {str(data)[:300]}")
                        return None

                jobs = data.get("jobs") or []
                if isinstance(jobs, dict):
                    jobs = list(jobs.values())

                if not jobs:
                    break

                new_count = 0
                for j in jobs:
                    if not isinstance(j, dict):
                        continue
                    jid = str(j.get("id") or "").strip()
                    if not jid or jid in seen_ids:
                        continue
                    seen_ids.add(jid)
                    all_jobs.append(j)
                    new_count += 1

                if max_items and max_items > 0 and len(all_jobs) >= max_items:
                    all_jobs = all_jobs[:max_items]
                    break

                if new_count == 0:
                    empty_streak += 1
                    if empty_streak >= MAX_EMPTY_STREAK:
                        break
                else:
                    empty_streak = 0

                page += 1
            else:
                logger.error(f"Base API ({app}): vượt {MAX_PAGES} trang, hủy kết quả để an toàn")
                return None

        states = Counter(str(j.get("state") or "").strip().lower() for j in all_jobs)
        logger.info(
            f"[BASE] fetch_jobs({app}): {len(all_jobs)} job / {page + 1} trang | auth={active_auth[0] if active_auth else 'N/A'} | states={dict(states)}"
        )
        return all_jobs


base_client = BaseClient()