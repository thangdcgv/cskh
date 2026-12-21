import asyncio
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, status
from database import supabase
from routers.auth import get_current_user
from services.base_client import base_client
from utils import extract_identifier_code_or_phone

logger = logging.getLogger("uvicorn.error")
router = APIRouter(prefix="/api/sync", tags=["Sync"])

VALID_APPS = {"repair", "storage", "delivery"}
INACTIVE_STATUSES = ["returned", "cancelled"]
ARCHIVED_STATES = {"deleted", "cancelled", "archived", "deleted_job"}

# Phiếu vừa được webhook cập nhật trong khoảng này sẽ KHÔNG bị đối soát đụng tới.
GRACE_PERIOD = timedelta(minutes=10)

# Chặn hủy hàng loạt nếu danh sách Base trả về bất thường
MAX_CANCEL_ABSOLUTE = 5
MAX_CANCEL_RATIO = 0.3

UPDATE_CHUNK_SIZE = 100

# Khóa chống chạy đối soát trùng lặp đồng thời trên cùng một quy trình
SUPABASE_PAGE_SIZE = 1000
CLEANING_FAILED_STATES = ARCHIVED_STATES | {"failed"}
CLEANING_INCOMPLETE_PHRASES = (
    "chua hoan thanh",
    "khong hoan thanh",
    "cho hoan thanh",
    "chua hoan tat",
    "chua xong",
    "khong xong",
)
CLEANING_FAILED_PHRASES = ("that bai", "da huy", "huy don")
CLEANING_DONE_PHRASES = ("hoan thanh", "hoan tat", "da xong", "da don xong")

# Khóa chống chạy đối soát trùng lặp đồng thời trên cùng một quy trình
_reconcile_locks: Dict[str, asyncio.Lock] = {app: asyncio.Lock() for app in VALID_APPS}
_cleaning_lock = asyncio.Lock()


def _is_recent(ts, now: datetime) -> bool:
    """True nếu mốc thời gian nằm trong GRACE_PERIOD. Không đọc được thời gian -> coi là mới (an toàn)."""
    if not ts:
        return False
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (now - dt) < GRACE_PERIOD
    except Exception:
        return True


def _job_id_column(app_name: str) -> str:
    if app_name == "storage":
        return "storage_job_id"
    if app_name == "delivery":
        return "delivery_job_id"
    return "base_job_id"


def _target_job_id(ticket: dict, app_name: str):
    """Trả về job_id của phiếu trong đúng quy trình app_name, hoặc None nếu phiếu không thuộc quy trình đó."""
    curr_proc = str(ticket.get("current_process") or "").strip().lower()

    if app_name == "storage":
        if curr_proc != "storage":
            return None
        return str(ticket.get("storage_job_id") or "").strip() or None

    if app_name == "delivery":
        if curr_proc != "delivery":
            return None
        return str(ticket.get("delivery_job_id") or "").strip() or None

    # Mặc định là repair. Phiếu đang ở Storage/Delivery thì bỏ qua.
    if curr_proc in {"storage", "delivery"}:
        return None
    return str(ticket.get("base_job_id") or "").strip() or None


async def _reconcile_core(app_name: str) -> dict:
    app_name = (app_name or "repair").strip().lower()
    if app_name not in VALID_APPS:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"app_name không hợp lệ: {app_name}"
        )

    lock = _reconcile_locks[app_name]
    if lock.locked():
        return {
            "status": "skipped",
            "app_name": app_name,
            "cleaned_count": 0,
            "message": f"Tiến trình đối soát [{app_name}] đang chạy, bỏ qua lượt gọi trùng.",
        }

    async with lock:
        token, wf_id = await base_client.get_token_and_wf(app_name)
        if not token or not wf_id:
            return {
                "status": "skipped",
                "app_name": app_name,
                "cleaned_count": 0,
                "message": f"Chưa cấu hình Token hoặc Workflow ID cho [{app_name}], bỏ qua đối soát.",
            }

        # 1. Lấy danh sách Jobs của quy trình hiện tại từ Base
        base_jobs = await base_client.fetch_jobs(app_name)

        if base_jobs is None:
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=f"Không thể kết nối đến Base API ({app_name}) để lấy danh sách công việc"
            )

        # Tập job còn "sống" trên Base (bỏ job đã xóa / lưu trữ)
        valid_base_job_ids = set()
        alive_code_to_job_id: Dict[str, str] = {}
        raw_jobs_by_id = {}

        for j in base_jobs:
            job_id = str(j.get("id") or "").strip()
            if not job_id:
                continue
            raw_jobs_by_id[job_id] = j
            state = str(j.get("state") or "").strip().lower()
            is_archive = str(j.get("is_archive") or "0").strip().lower()
            if is_archive in {"1", "true"} or state in ARCHIVED_STATES:
                continue
            valid_base_job_ids.add(job_id)

            job_name = str(j.get("name") or j.get("title") or "")
            try:
                code_in_name, _ = extract_identifier_code_or_phone(job_name)
            except Exception:
                code_in_name = None
            if code_in_name:
                alive_code_to_job_id[str(code_in_name).strip().lower()] = job_id

        # 2. Lấy toàn bộ phiếu đang hoạt động (phân trang tránh Supabase cắt ngầm ở 1.000 dòng)
        def _fetch_active_tickets() -> List[dict]:
            rows: List[dict] = []
            offset = 0
            while True:
                batch = (
                    supabase.table("repairs")
                    .select("id, code, status, base_job_id, storage_job_id, delivery_job_id, current_process, updated_at")
                    .not_.in_("status", INACTIVE_STATUSES)
                    .order("id")
                    .range(offset, offset + SUPABASE_PAGE_SIZE - 1)
                    .execute()
                ).data or []
                rows.extend(batch)
                if len(batch) < SUPABASE_PAGE_SIZE:
                    break
                offset += SUPABASE_PAGE_SIZE
            return rows

        db_tickets = await asyncio.to_thread(_fetch_active_tickets)

        if not db_tickets:
            return {
                "status": "success",
                "app_name": app_name,
                "message": "Không có phiếu nào đang hoạt động cần đối soát.",
                "cleaned_count": 0,
            }

        # 3. Chỉ đối soát phiếu thuộc đúng quy trình app_name
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        job_col = _job_id_column(app_name)

        checked = 0
        skipped_recent = 0
        skipped_manual = 0
        relinked_count = 0
        missing: List[dict] = []

        for ticket in db_tickets:
            target_job_id = _target_job_id(ticket, app_name)
            if not target_job_id:
                continue

            checked += 1

            if target_job_id in valid_base_job_ids:
                continue

            # Job cũ không còn nhưng Base đã tạo job mới mang cùng mã phiếu (chuyển ngược quy trình)
            # -> giữ nguyên phiếu và tự cập nhật lại job_id mới
            ticket_code_norm = str(ticket.get("code") or "").strip().lower()
            if ticket_code_norm and ticket_code_norm in alive_code_to_job_id:
                new_alive_job_id = alive_code_to_job_id[ticket_code_norm]
                logger.info(
                    f"🔁 [RECONCILE-{app_name.upper()}] Phiếu {ticket.get('code')}: cập nhật {job_col} "
                    f"'{target_job_id}' -> '{new_alive_job_id}'"
                )
                try:
                    await asyncio.to_thread(
                        lambda tid=ticket["id"], jid=new_alive_job_id: supabase.table("repairs")
                        .update({job_col: jid, "updated_at": now_iso})
                        .eq("id", tid)
                        .execute()
                    )
                    relinked_count += 1
                except Exception as relink_err:
                    logger.warning(f"Không thể cập nhật lại {job_col} cho phiếu {ticket.get('code')}: {relink_err}")
                continue

            # Phiếu tạo tay nội bộ (MANUAL-...) không tồn tại trên Base -> không được tự hủy nhầm
            # (đặt sau bước alive_code_to_job_id để vẫn tự relink nếu Base đã có job trùng mã)
            if app_name == "repair" and target_job_id.upper().startswith("MANUAL-"):
                skipped_manual += 1
                continue

            # Phiếu vừa được webhook cập nhật -> có thể Base chưa kịp đồng bộ danh sách, bỏ qua
            if _is_recent(ticket.get("updated_at"), now):
                skipped_recent += 1
                continue

            raw = raw_jobs_by_id.get(target_job_id)
            if raw is not None:
                detail = f"CÓ trong danh sách nhưng bị lọc (state={raw.get('state')!r}, is_archive={raw.get('is_archive')!r})"
            else:
                detail = f"KHÔNG có trong danh sách Base ({len(base_jobs)} job)"
            logger.warning(
                f"🔎 [RECONCILE-{app_name.upper()}] Phiếu {ticket.get('code')} (job {target_job_id}) {detail}"
            )

            missing.append(ticket)

        # 3a. Base không trả về job hợp lệ nào nhưng DB có phiếu -> bỏ qua để tránh hủy nhầm
        if checked > 0 and not valid_base_job_ids:
            logger.warning(
                f"⚠️ [RECONCILE-{app_name.upper()}] Base trả về 0 job hợp lệ nhưng DB có {checked} phiếu. "
                f"Bỏ qua đối soát để tránh hủy nhầm."
            )
            return {
                "status": "skipped",
                "app_name": app_name,
                "checked_total": checked,
                "cleaned_count": 0,
                "message": "Base không trả về job hợp lệ nào, bỏ qua đối soát để an toàn.",
            }

        # 3b. Chặn hủy hàng loạt
        max_allowed = max(MAX_CANCEL_ABSOLUTE, int(checked * MAX_CANCEL_RATIO))
        if len(missing) > max_allowed:
            logger.warning(
                f"⚠️ [RECONCILE-{app_name.upper()}] Định hủy {len(missing)}/{checked} phiếu (ngưỡng {max_allowed}). "
                f"Nghi danh sách Base bị thiếu (phân trang/lọc stage). Không hủy phiếu nào. "
                f"Mã phiếu: {[t.get('code') for t in missing]}"
            )
            return {
                "status": "skipped",
                "app_name": app_name,
                "checked_total": checked,
                "cleaned_count": 0,
                "message": f"Số phiếu định hủy ({len(missing)}) vượt ngưỡng an toàn ({max_allowed}), đã bỏ qua.",
            }

        # 4. Hủy phiếu rác theo lô (đồng bộ đầy đủ trường trạng thái với webhook.py)
        ids_to_cancel = [t["id"] for t in missing]
        cleaned_count = len(ids_to_cancel)

        if ids_to_cancel:
            reason = f"Công việc đã bị xóa khỏi Base Workflow ({app_name})"

            def _cancel_chunk(chunk: list):
                return (
                    supabase.table("repairs")
                    .update({
                        "status": "cancelled",
                        "is_fixed": False,
                        "repair_result": "failed",
                        "failure_reason": reason,
                        "updated_at": now_iso,
                    })
                    .in_("id", chunk)
                    .not_.in_("status", INACTIVE_STATUSES)
                    .execute()
                )

            for i in range(0, len(ids_to_cancel), UPDATE_CHUNK_SIZE):
                chunk = ids_to_cancel[i:i + UPDATE_CHUNK_SIZE]
                await asyncio.to_thread(_cancel_chunk, chunk)

            logger.info(
                f"🧹 [RECONCILE-{app_name.upper()}] Đã dọn dẹp {cleaned_count} phiếu rác: "
                f"{[t.get('code') for t in missing]}"
            )

        return {
            "status": "success",
            "app_name": app_name,
            "checked_total": checked,
            "skipped_recent": skipped_recent,
            "skipped_manual": skipped_manual,
            "relinked_count": relinked_count,
            "cleaned_count": cleaned_count,
            "message": f"Đối soát [{app_name}] thành công. Đã làm sạch {cleaned_count} phiếu rác.",
        }


@router.post("/reconcile", dependencies=[Depends(get_current_user)])
async def reconcile_tickets(app_name: str = "repair"):
    """
    Đối soát dữ liệu giữa Base.vn và Web App theo đúng ứng dụng/quy trình.
    Giữ nguyên tên và chữ ký để webhook (safe_background_reconcile) vẫn import/gọi trực tiếp được.
    """
    try:
        return await _reconcile_core(app_name)
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[Sync Error] Lỗi đối soát dữ liệu với Base: {str(e)}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Lỗi hệ thống khi đối soát"
        )

#BỔ SUNG NGÀY 11/12
def _extract_job_wf_id(job_obj: dict) -> str:
    if not isinstance(job_obj, dict):
        return ""
    wf_obj = job_obj.get("workflow") if isinstance(job_obj.get("workflow"), dict) else {}
    return str(
        job_obj.get("_verified_workflow_id")
        or job_obj.get("workflow_id")
        or job_obj.get("wf_id")
        or wf_obj.get("id")
        or job_obj.get("container_id")
        or ""
    ).strip()


def _merge_base_job_detail(job: dict, detail: Optional[dict], merge_fn) -> dict:
    """Ưu tiên dữ liệu thực mới nhất từ /job/get, không để chuỗi rỗng ghi đè giá trị hợp lệ."""
    if not isinstance(detail, dict):
        return dict(job)
    merged = merge_fn(job, detail)
    fetched_wf_id = _extract_job_wf_id(detail)
    if fetched_wf_id:
        merged["_verified_workflow_id"] = fetched_wf_id
    if isinstance(detail.get("stage"), dict):
        merged["stage"] = detail["stage"]
    if detail.get("status") is not None and str(detail.get("status")).strip() != "":
        merged["status"] = detail["status"]
    if detail.get("state") is not None and str(detail.get("state")).strip() != "":
        merged["state"] = detail["state"]
    if detail.get("is_archive") is not None:
        merged["is_archive"] = detail["is_archive"]
    return merged


def _extract_safe_custom_fields(full_job: dict, extract_form_fn, merge_fn) -> dict:
    raw_cf = full_job.get("custom_fields")
    if isinstance(raw_cf, str) and raw_cf.strip().startswith("{"):
        try:
            raw_cf = json.loads(raw_cf)
        except Exception:
            raw_cf = {}
    return merge_fn(
        extract_form_fn(full_job),
        raw_cf if isinstance(raw_cf, dict) else {},
    )


def _is_cleaning_job_archived_or_failed(job_obj: dict, norm_vn_fn) -> bool:
    is_archive = str(job_obj.get("is_archive") or "0").strip().lower()
    state = str(job_obj.get("state") or "").strip().lower()
    job_status = str(job_obj.get("status") or "").strip().lower()
    stage_obj = job_obj.get("stage") if isinstance(job_obj.get("stage"), dict) else {}
    metatype = str(
        stage_obj["metatype"]
        if "metatype" in stage_obj and stage_obj.get("metatype") is not None
        else (job_obj.get("metatype") or "")
    ).strip().lower()
    stage_norm = norm_vn_fn(str(stage_obj.get("name") or job_obj.get("stage_name") or "").strip())

    return (
        is_archive in {"1", "true"}
        or state in CLEANING_FAILED_STATES
        or metatype in {"failed", "cancelled"}
        or job_status in {"failed", "cancelled"}
        or any(neg in stage_norm for neg in CLEANING_FAILED_PHRASES)
    )


def _is_cleaning_job_explicitly_not_done(job_obj: dict, norm_vn_fn) -> bool:
    stage_obj = job_obj.get("stage") if isinstance(job_obj.get("stage"), dict) else {}
    stage_norm = norm_vn_fn(str(stage_obj.get("name") or job_obj.get("stage_name") or "").strip())
    if any(p in stage_norm for p in CLEANING_INCOMPLETE_PHRASES):
        return True

    state = str(job_obj.get("state") or "").strip().lower()
    job_status = str(job_obj.get("status") or "").strip().lower()
    metatype = str(
        stage_obj["metatype"]
        if "metatype" in stage_obj and stage_obj.get("metatype") is not None
        else (job_obj.get("metatype") or "")
    ).strip().lower()
    finish_at = str(job_obj.get("finish_at") or "0").strip()

    has_done_marker = (
        metatype in {"done", "finished", "success"}
        or state in {"done", "finished", "success"}
        or job_status in {"done", "completed", "finished", "success"}
        or any(k in stage_norm for k in CLEANING_DONE_PHRASES)
        or bool(re.search(r"\bdone\b", stage_norm))
    )
    return (
        state == "active"
        and finish_at in {"", "0", "none", "null"}
        and not has_done_marker
    )


def _fetch_all_refurbished_job_ids() -> set:
    """Phân trang lấy đầy đủ base_job_ids (tương thích cả cột text[] lẫn jsonb, không kẹt trần 1.000 dòng)."""
    ids: set = set()
    offset = 0
    while True:
        rows = (
            supabase.table("refurbished_machines")
            .select("base_job_ids")
            .order("id")
            .range(offset, offset + SUPABASE_PAGE_SIZE - 1)
            .execute()
        ).data or []
        for row in rows:
            for jid in (row.get("base_job_ids") or []):
                s = str(jid).strip()
                if s:
                    ids.add(s)
        if len(rows) < SUPABASE_PAGE_SIZE:
            break
        offset += SUPABASE_PAGE_SIZE
    return ids


@router.post("/cleaning-completed", dependencies=[Depends(get_current_user)])
async def sync_cleaning_completed_jobs(limit: int = 20):
    """Kéo bù N thẻ gần nhất (5 - 100) đã Hoàn thành trên Base Workflow #19844 về bảng refurbished_machines."""
    from routers.webhook import (
        _extract_form_custom_fields,
        _merge_non_empty,
        _norm_vn_text,
        sync_base_cleaning_job_to_refurbished,
    )

    if _cleaning_lock.locked():
        return {
            "status": "skipped",
            "synced_count": 0,
            "message": "Tiến trình đồng bộ quy trình Dọn máy đang chạy, bỏ qua lượt gọi trùng.",
        }

    async with _cleaning_lock:
        try:
            token, wf_id = await base_client.get_token_and_wf("cleaning")
            if not token or not wf_id:
                return {
                    "status": "skipped",
                    "synced_count": 0,
                    "message": "Chưa cấu hình Token hoặc Workflow ID cho quy trình Dọn máy (cleaning).",
                }
            expected_wf_id = str(wf_id).strip()

            safe_limit = max(5, min(100, int(limit or 20)))
            base_jobs = await base_client.fetch_jobs("cleaning", max_items=safe_limit)
            if base_jobs is None:
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail="Không thể kết nối Base API (cleaning) để lấy danh sách máy đã dọn.",
                )

            already_synced_ids = await asyncio.to_thread(_fetch_all_refurbished_job_ids)

            pending_jobs: List[dict] = []
            skipped_existing = 0
            ignored_count = 0

            for job in base_jobs:
                job_id = str(job.get("id") or "").strip()
                if not job_id:
                    ignored_count += 1
                    continue

                if _is_cleaning_job_archived_or_failed(job, _norm_vn_text):
                    ignored_count += 1
                    continue

                actual_list_wf_id = _extract_job_wf_id(job)
                if actual_list_wf_id and actual_list_wf_id != expected_wf_id:
                    logger.warning(
                        f"⛔ [CLEANING-SYNC-BLOCKED] Job={job_id} thuộc WF='{actual_list_wf_id}', không phải '{expected_wf_id}'."
                    )
                    ignored_count += 1
                    continue

                if job_id in already_synced_ids:
                    skipped_existing += 1
                    continue

                if _is_cleaning_job_explicitly_not_done(job, _norm_vn_text):
                    ignored_count += 1
                    continue

                pending_jobs.append(job)

            synced_count = 0
            linked_count = 0
            error_count = 0
            sem = asyncio.Semaphore(5)

            async def _enrich_and_sync(job: dict) -> dict:
                job_id = str(job.get("id") or "").strip()
                try:
                    async with sem:
                        detail = await base_client.fetch_job_detail(job_id, preferred_apps=["cleaning"])
                    if not isinstance(detail, dict):
                        logger.warning(
                            f"⚠️ [CLEANING-SYNC] Không lấy được /job/get cho Job={job_id}, bỏ qua để thử lại lượt sau."
                        )
                        return {"status": "error", "job_id": job_id}

                    full_job = _merge_base_job_detail(job, detail, _merge_non_empty)
                    stage_obj = full_job.get("stage") if isinstance(full_job.get("stage"), dict) else {}
                    stage_name = str(stage_obj.get("name") or full_job.get("stage_name") or "").strip()
                    metatype = str(
                        stage_obj["metatype"]
                        if "metatype" in stage_obj and stage_obj.get("metatype") is not None
                        else (full_job.get("metatype") or "")
                    ).strip().lower()
                    state = str(full_job.get("state") or "").strip().lower()
                    task_name = str(full_job.get("name") or full_job.get("title") or "").strip()
                    cf_data = _extract_safe_custom_fields(full_job, _extract_form_custom_fields, _merge_non_empty)

                    return await sync_base_cleaning_job_to_refurbished(
                        payload=full_job,
                        job_data=full_job,
                        job_id=job_id,
                        task_name=task_name,
                        stage_name=stage_name,
                        metatype=metatype,
                        state=state,
                        custom_fields_data=cf_data,
                        expected_workflow_id=expected_wf_id,
                    )
                except Exception as job_err:
                    logger.warning(f"⚠️ [CLEANING-SYNC] Lỗi xử lý Job={job_id}: {job_err}")
                    return {"status": "error", "job_id": job_id}

            if pending_jobs:
                results = await asyncio.gather(
                    *[_enrich_and_sync(j) for j in pending_jobs],
                    return_exceptions=True,
                )
                for res in results:
                    if isinstance(res, Exception) or not isinstance(res, dict):
                        error_count += 1
                        continue
                    st_res = res.get("status")
                    if st_res == "success":
                        synced_count += 1
                    elif st_res == "linked":
                        linked_count += 1
                    elif st_res == "error":
                        error_count += 1
                    else:
                        ignored_count += 1

            return {
                "status": "success",
                "limit": safe_limit,
                "total_fetched": len(base_jobs),
                "synced_count": synced_count,
                "linked_count": linked_count,
                "skipped_existing": skipped_existing,
                "ignored_count": ignored_count,
                "error_count": error_count,
                "message": (
                    f"Đã quét {len(base_jobs)} phiếu gần nhất: đồng bộ mới {synced_count} thẻ "
                    f"(liên kết kho {linked_count}, bỏ qua {skipped_existing} đã có, lỗi {error_count})."
                ),
            }
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"[Cleaning Sync Error] Lỗi đồng bộ máy đã dọn: {e}", exc_info=True)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Lỗi hệ thống khi đồng bộ máy đã dọn",
            )


@router.post("/cleaning-inventory", dependencies=[Depends(get_current_user)])
async def sync_cleaning_jobs_to_inventory(limit: Optional[int] = None):
    """
    Quét bù các thẻ trên Base #19844 (kể cả tạo tay / import Excel) để liên kết ngược về
    inventory_base_sync và nâng inventory_serials pending -> verified.
    Dùng chung lõi với /api/inventory-admin/reconcile-base; `limit` (nếu có) chỉ giới hạn số thẻ quét.
    Tuyệt đối KHÔNG đẩy sang refurbished_machines (Kanban).
    """
    from services.inventory_reconcile import (
        MAX_SCAN_JOBS,
        BaseScanError,
        ReconcileBusy,
        reconcile_inventory_with_base,
    )
    from database import supabase_admin

    max_jobs = max(10, min(MAX_SCAN_JOBS, int(limit))) if limit else MAX_SCAN_JOBS
    try:
        res = await reconcile_inventory_with_base(
            supabase_admin, actor="Hệ thống", max_jobs=max_jobs
        )
    except ReconcileBusy:
        return {
            "status": "skipped",
            "linked_count": 0,
            "message": "Tiến trình đồng bộ quy trình Dọn máy đang chạy, bỏ qua lượt gọi trùng.",
        }
    except BaseScanError as exc:
        if exc.unavailable:
            return {"status": "skipped", "linked_count": 0, "message": str(exc)}
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc))
    except Exception as e:
        logger.error(f"[Inventory Sync Error] Lỗi đối soát Base -> kho: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Lỗi hệ thống khi đối soát Base về kho",
        )

    return {
        "status": "success",
        "limit": max_jobs,
        "total_fetched": res["scanned_jobs"],
        "linked_count": res["matched_jobs"],
        "skipped_existing": res["already_linked"],
        "ignored_count": res["unmatched_serials"],
        "error_count": res["failed_jobs"],
        "message": (
            f"Đã quét {res['scanned_jobs']} thẻ Base #19844: liên kết mới {res['matched_jobs']} thẻ "
            f"({res['linked_serials']} serial kho; bỏ qua {res['already_linked']} đã có, lỗi {res['failed_jobs']})."
        ),
    }
