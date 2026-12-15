import asyncio
import logging
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel, ConfigDict, Field

from database import supabase, supabase_admin
from routers.auth import get_current_user
from routers.permissions import can_access

try:
    from websocket_manager import manager
except ImportError:
    manager = None

logger = logging.getLogger("uvicorn.error")

TABLE_REFURBISHED = "refurbished_machines"
TABLE_INVENTORY_SERIALS = "inventory_serials"
TABLE_PRINTERS = "list_printer"

ALLOWED_STAGES = {"cleaned", "ready_to_sell", "sold"}
ALLOWED_SOLD_SOURCES = {"manual", "installation", "warranty"}

DEFAULT_MACHINE_GRADE_PRESETS = [
    "Máy 95%",
    "Máy nâng cấp main L1300",
    "Máy không đầu",
    "Máy cơ zin",
    "Máy thay đầu phun mới",
    "Đã reset counter",
]

DEFAULT_SALE_TAG_PRESETS = [
    "Máy đang tắm vỏ",
    "Máy đầu thiếu tia / thiếu nét",
    "Máy màu trắng",
    "Máy màu đen",
    "Đang chờ test bản in",
    "Sẵn sàng giao ngay",
]

router = APIRouter(prefix="/api/refurbished-machines", tags=["Refurbished Machines"])
_cache_lock = threading.Lock()
_printers_cache: Dict[str, Any] = {"data": [], "expires_at": 0.0}
_presets_cache: Dict[str, Any] = {"grade": [], "sale": [], "expires_at": 0.0}


# ==================== SCHEMAS ====================
class StandardizeMachineRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    model_name: str = Field(..., min_length=1, max_length=255)
    serial_number: Optional[str] = Field(default=None, max_length=120)
    actual_counter: Optional[int] = Field(default=None, ge=0)
    machine_grade: List[str] = Field(default_factory=list)
    part_status_summary: Optional[str] = Field(default=None, max_length=2000)
    tech_note: Optional[str] = Field(default=None, max_length=2000)
    confirm_ready: bool = Field(default=True)


class UpdateSalesInfoRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    sale_tags: List[str] = Field(default_factory=list)
    sale_note: Optional[str] = Field(default=None, max_length=2000)


class UpdateMachineStageRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    kanban_stage: str = Field(..., min_length=1, max_length=40)
    sold_ref_id: Optional[str] = Field(default=None, max_length=120)


# ==================== HELPERS ====================
def _db():
    return supabase_admin if supabase_admin is not None else supabase


def _normalize_serial(raw_serial: Optional[str]) -> str:
    if not raw_serial:
        return ""
    return re.sub(r"\s+", "", str(raw_serial)).upper().strip()
def _escape_ilike(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

def _clean_tag_list(raw_tags: Optional[List[str]]) -> List[str]:
    if not raw_tags:
        return []
    cleaned: List[str] = []
    seen = set()
    for item in raw_tags:
        val = re.sub(r"\s+", " ", str(item or "").strip())
        if not val:
            continue
        key = val.lower()
        if key not in seen:
            seen.add(key)
            cleaned.append(val)
    return cleaned


def _get_actor_name(user: Optional[dict]) -> str:
    if not user or not isinstance(user, dict):
        return "Hệ thống"
    return str(
        user.get("ho_ten")
        or user.get("name")
        or user.get("display_name")
        or user.get("full_name")
        or user.get("username")
        or user.get("email")
        or "Nhân viên"
    ).strip()


def _get_user_dept_upper(user: Optional[dict]) -> str:
    if not user or not isinstance(user, dict):
        return ""
    return str(user.get("department") or "").strip().upper()


def _is_admin_user(user: Optional[dict]) -> bool:
    if not user or not isinstance(user, dict):
        return False
    role = str(user.get("role") or "").strip().lower()
    return role in {"admin", "super admin", "system admin"}


def _can_edit_refurbished(user: Optional[dict]) -> bool:
    if not user or not isinstance(user, dict):
        return False
    if _is_admin_user(user):
        return True
    dept = _get_user_dept_upper(user)
    if dept in {"KTDM", "ALL"}:
        return True
    return bool(
        can_access("ktdm", user)
        or can_access("refurbished_machines", user)
        or can_access("refurbished_machines_edit", user)
    )


def _can_view_refurbished(user: Optional[dict]) -> bool:
    if _can_edit_refurbished(user):
        return True
    dept = _get_user_dept_upper(user)
    if dept in {"KD", "KTLD", "KTSC", "CSKH"}:
        return True
    return bool(can_access("reception", user))


def _validate_uuid(raw_id: str, label: str = "ID") -> str:
    try:
        return str(UUID(str(raw_id).strip()))
    except (ValueError, TypeError):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"{label} không hợp lệ.",
        )


async def _broadcast_refurbished_event(event_type: str, machine_id: Optional[str] = None) -> None:
    if manager is None:
        return
    try:
        await manager.broadcast(
            {
                "type": "refurbished_machines_updated",
                "action": event_type,
                "machine_id": machine_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
        )
    except Exception as exc:
        logger.debug(f"[REFURBISHED-WS] Bỏ qua lỗi broadcast: {exc}")


# ==================== AUTO-SOLD HOOK FOR INSTALLATION & WARRANTY ====================
async def mark_refurbished_machines_sold_by_serial(
    serial_numbers: Any,
    sold_source: str,
    sold_ref_id: Optional[str] = None,
    actor_name: str = "Hệ thống",
) -> List[str]:
    """
    Tự động chuyển các thẻ máy ở Cột 1 (cleaned) hoặc Cột 2 (ready_to_sell)
    sang Cột 3 (sold) khi KTLĐ hoặc Bảo hành điện tử xuất phiếu trùng serial_number.
    """
    source = (sold_source or "").strip().lower()
    if source not in {"installation", "warranty"}:
        source = "installation"

    raw_items: List[str] = []
    if isinstance(serial_numbers, str):
        raw_items = re.split(r"[,;\n]+", serial_numbers)
    elif isinstance(serial_numbers, (list, tuple, set)):
        for entry in serial_numbers:
            raw_items.extend(re.split(r"[,;\n]+", str(entry or "")))

    norm_targets = {_normalize_serial(s) for s in raw_items if _normalize_serial(s)}
    if not norm_targets:
        return []

    def _run_mark() -> List[str]:
        db = _db()
        res = (
            db.table(TABLE_REFURBISHED)
            .select("id, serial_number")
            .in_("kanban_stage", ["cleaned", "ready_to_sell"])
            .not_.is_("serial_number", "null")
            .execute()
        )
        matched_ids: List[str] = []
        matched_serials: List[str] = []
        for row in res.data or []:
            sn_norm = _normalize_serial(row.get("serial_number"))
            if sn_norm and sn_norm in norm_targets:
                matched_ids.append(row["id"])
                matched_serials.append(sn_norm)

        if not matched_ids:
            return []

        now_iso = datetime.now(timezone.utc).isoformat()
        (
            db.table(TABLE_REFURBISHED)
            .update(
                {
                    "kanban_stage": "sold",
                    "sold_at": now_iso,
                    "sold_source": source,
                    "sold_ref_id": str(sold_ref_id).strip() if sold_ref_id else None,
                    "updated_by": actor_name,
                    "updated_at": now_iso,
                }
            )
            .in_("id", matched_ids)
            .execute()
        )
        return matched_serials

    try:
        updated_serials = await asyncio.to_thread(_run_mark)
        if updated_serials:
            logger.info(
                f"✅ [REFURBISHED-AUTO-SOLD] Chuyển sang sold ({source}, ref={sold_ref_id}): {updated_serials}"
            )
            await _broadcast_refurbished_event("auto_sold")
        return updated_serials
    except Exception as exc:
        logger.warning(f"[REFURBISHED-AUTO-SOLD] Lỗi đối soát gạch tồn serial {norm_targets}: {exc}")
        return []


# ==================== ENDPOINTS ====================
@router.get("/options")
def _append_presets_to_cache(new_grades: List[str], new_sale_tags: List[str]) -> None:
    with _cache_lock:
        if _presets_cache["expires_at"] <= time.time():
            return
        for g in new_grades:
            if g and g not in _presets_cache["grade"]:
                _presets_cache["grade"].append(g)
        for s in new_sale_tags:
            if s and s not in _presets_cache["sale"]:
                _presets_cache["sale"].append(s)


@router.get("/options")
async def get_refurbished_options(user: dict = Depends(get_current_user)):
    if not _can_view_refurbished(user):
        raise HTTPException(status_code=403, detail="Bạn không có quyền xem dữ liệu Kỹ Thuật Định Mức.")

    def _fetch():
        with _cache_lock:
            now = time.time()
            need_printers = _printers_cache["expires_at"] <= now
            need_presets = _presets_cache["expires_at"] <= now
            printers = list(_printers_cache["data"]) if not need_printers else []
            grade_presets = list(_presets_cache["grade"]) if not need_presets else []
            sale_presets = list(_presets_cache["sale"]) if not need_presets else []

        if need_printers:
            try:
                res = _db().table(TABLE_PRINTERS).select("*").limit(500).execute()
                loaded_printers = []
                for row in res.data or []:
                    brand_model = f"{row.get('brand_name') or ''} {row.get('model_code') or ''}".strip()
                    label = (
                        row.get("name")
                        or row.get("model_name")
                        or row.get("ten_may")
                        or row.get("title")
                        or brand_model
                    ).strip()
                    if label:
                        loaded_printers.append({"id": row.get("id"), "name": label})
                loaded_printers.sort(key=lambda x: x["name"].lower())
                with _cache_lock:
                    _printers_cache["data"] = list(loaded_printers)
                    _printers_cache["expires_at"] = time.time() + 300.0
                printers = loaded_printers
            except Exception as exc:
                logger.warning(f"Không tải được danh mục {TABLE_PRINTERS}: {exc}")
                with _cache_lock:
                    printers = list(_printers_cache["data"])

        if need_presets:
            loaded_grades = list(DEFAULT_MACHINE_GRADE_PRESETS)
            loaded_sales = list(DEFAULT_SALE_TAG_PRESETS)
            try:
                tag_res = (
                    _db()
                    .table(TABLE_REFURBISHED)
                    .select("machine_grade, sale_tags")
                    .order("updated_at", desc=True)
                    .limit(200)
                    .execute()
                )
                for row in tag_res.data or []:
                    for g in row.get("machine_grade") or []:
                        g_clean = str(g or "").strip()
                        if g_clean and g_clean not in loaded_grades:
                            loaded_grades.append(g_clean)
                    for s in row.get("sale_tags") or []:
                        s_clean = str(s or "").strip()
                        if s_clean and s_clean not in loaded_sales:
                            loaded_sales.append(s_clean)
                with _cache_lock:
                    _presets_cache["grade"] = list(loaded_grades)
                    _presets_cache["sale"] = list(loaded_sales)
                    _presets_cache["expires_at"] = time.time() + 180.0
            except Exception as exc:
                logger.debug(f"Không tải được tags mở rộng từ {TABLE_REFURBISHED}: {exc}")
            grade_presets = loaded_grades
            sale_presets = loaded_sales

        return {
            "printers": printers,
            "machine_grade_presets": grade_presets,
            "sale_tag_presets": sale_presets,
        }

    data = await asyncio.to_thread(_fetch)
    return {"ok": True, **data}

@router.get("")
async def list_refurbished_machines(
    q: Optional[str] = Query(default=None),
    stage: Optional[str] = Query(default=None),
    grade: Optional[str] = Query(default=None),
    sale_tag: Optional[str] = Query(default=None),
    limit: int = Query(default=300, ge=1, le=1000),
    user: dict = Depends(get_current_user),
):

    stage_filter = (stage or "").strip().lower()
    if stage_filter and stage_filter not in ALLOWED_STAGES:
        raise HTTPException(status_code=400, detail=f"Trạng thái Kanban không hợp lệ: {stage_filter}")

    q_norm = (q or "").strip().lower()
    grade_norm = (grade or "").strip().lower()
    sale_tag_norm = (sale_tag or "").strip().lower()

    def _fetch_by_stage() -> List[dict]:
        res = (
            _db()
            .table(TABLE_REFURBISHED)
            .select("*")
            .eq("kanban_stage", stage_filter)
            .order("updated_at", desc=True)
            .limit(limit)
            .execute()
        )
        return res.data or []

    def _fetch_active() -> List[dict]:
        res = (
            _db()
            .table(TABLE_REFURBISHED)
            .select("*")
            .in_("kanban_stage", ["cleaned", "ready_to_sell"])
            .order("updated_at", desc=True)
            .limit(500)
            .execute()
        )
        return res.data or []

    def _fetch_sold() -> List[dict]:
        res = (
            _db()
            .table(TABLE_REFURBISHED)
            .select("*")
            .eq("kanban_stage", "sold")
            .order("sold_at", desc=True)
            .limit(min(limit, 200))
            .execute()
        )
        return res.data or []

    if stage_filter:
        rows = await asyncio.to_thread(_fetch_by_stage)
    else:
        active_rows, sold_rows = await asyncio.gather(
            asyncio.to_thread(_fetch_active),
            asyncio.to_thread(_fetch_sold),
        )
        rows = active_rows + sold_rows

    counts = {"cleaned": 0, "ready_to_sell": 0, "sold": 0, "total": 0}
    filtered: List[dict] = []

    for row in rows:
        st = str(row.get("kanban_stage") or "cleaned").strip().lower()
        if st in counts:
            counts[st] += 1
        counts["total"] += 1

        if stage_filter and st != stage_filter:
            continue

        if grade_norm:
            row_grades = [str(x).strip().lower() for x in (row.get("machine_grade") or [])]
            if grade_norm not in row_grades:
                continue

        if sale_tag_norm:
            row_sale_tags = [str(x).strip().lower() for x in (row.get("sale_tags") or [])]
            if sale_tag_norm not in row_sale_tags:
                continue

        if q_norm:
            haystack = " ".join(
                str(part or "")
                for part in (
                    row.get("model_name"),
                    row.get("serial_number"),
                    row.get("part_status_summary"),
                    row.get("tech_note"),
                    row.get("sale_note"),
                    row.get("technician_name"),
                    " ".join(row.get("machine_grade") or []),
                    " ".join(row.get("sale_tags") or []),
                )
            ).lower()
            if q_norm not in haystack:
                continue

        filtered.append(row)

    can_edit, can_delete = await asyncio.gather(
        asyncio.to_thread(_can_edit_refurbished, user),
        asyncio.to_thread(
            lambda: _is_admin_user(user) or bool(can_access("reception_delete", user))
        ),
    )

    return {
        "ok": True,
        "items": filtered,
        "counts": counts,
        "permissions": {
            "can_view": True,
            "can_edit": bool(can_edit),
            "can_delete": bool(can_delete),
        },
    }

@router.post("/sync-base")
async def trigger_sync_cleaning_from_base(
    limit: int = Query(default=20, ge=5, le=100),
    user: dict = Depends(get_current_user),
):
    if not _can_edit_refurbished(user):
        raise HTTPException(status_code=403, detail="Bạn không có quyền đồng bộ dữ liệu KTDM từ Base.")

    from routers.sync import sync_cleaning_completed_jobs

    sync_result = await sync_cleaning_completed_jobs(limit=limit)
    if sync_result.get("synced_count", 0) > 0:
        await _broadcast_refurbished_event("sync_base")
    return {"ok": True, **sync_result}

@router.patch("/{machine_id}/standardize")
async def standardize_refurbished_machine(
    machine_id: str,
    body: StandardizeMachineRequest,
    user: dict = Depends(get_current_user),
):
    if not _can_edit_refurbished(user):
        raise HTTPException(status_code=403, detail="Chỉ KTDM hoặc Quản trị viên mới có quyền chuẩn hóa máy.")

    valid_id = _validate_uuid(machine_id, "ID thẻ máy")
    actor = _get_actor_name(user)
    clean_model = re.sub(r"\s+", " ", (body.model_name or "")).strip()
    if not clean_model:
        raise HTTPException(status_code=400, detail="Vui lòng nhập Model máy chuẩn.")

    clean_serial = _normalize_serial(body.serial_number)
    if body.confirm_ready and not clean_serial:
        raise HTTPException(status_code=400, detail="Vui lòng nhập Số Serial trước khi đẩy sang Sẵn sàng bán.")

    clean_grades = _clean_tag_list(body.machine_grade)
    clean_tech_note = (body.tech_note or "").strip() or None
    now_iso = datetime.now(timezone.utc).isoformat()

    def _update():
        db = _db()
        curr_res = (
            db.table(TABLE_REFURBISHED)
            .select("id, inventory_serial_id, part_status_summary, kanban_stage")
            .eq("id", valid_id)
            .limit(1)
            .execute()
        )
        if not curr_res.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy thẻ máy cần chuẩn hóa.")
        curr = curr_res.data[0]

        if clean_serial:
            dup_res = (
                db.table(TABLE_REFURBISHED)
                .select("id, model_name, serial_number, kanban_stage")
                .in_("kanban_stage", ["cleaned", "ready_to_sell"])
                .neq("id", valid_id)
                .not_.is_("serial_number", "null")
                .execute()
            )
            for other in dup_res.data or []:
                if _normalize_serial(other.get("serial_number")) == clean_serial:
                    raise HTTPException(
                        status_code=409,
                        detail=f"Serial '{clean_serial}' đang tồn tại trên thẻ '{other.get('model_name')}' ({other.get('kanban_stage')}).",
                    )

        inv_serial_id = curr.get("inventory_serial_id")
        if not inv_serial_id and clean_serial:
            inv_res = (
                db.table(TABLE_INVENTORY_SERIALS)
                .select("id")
                .ilike("serial_number", _escape_ilike(clean_serial))
                .limit(1)
                .execute()
            )
            if inv_res.data:
                inv_serial_id = inv_res.data[0]["id"]

        if inv_serial_id and clean_model:
            db.table(TABLE_INVENTORY_SERIALS).update({"model_name": clean_model}).eq("id", inv_serial_id).execute()

        clean_part_summary = (
            (body.part_status_summary.strip() or None)
            if body.part_status_summary is not None
            else curr.get("part_status_summary")
        )

        update_payload: Dict[str, Any] = {
            "inventory_serial_id": inv_serial_id,
            "model_name": clean_model,
            "serial_number": clean_serial or None,
            "actual_counter": body.actual_counter,
            "machine_grade": clean_grades,
            "part_status_summary": clean_part_summary,
            "tech_note": clean_tech_note,
            "updated_by": actor,
            "updated_at": now_iso,
        }

        if curr.get("kanban_stage") != "sold":
            if body.confirm_ready:
                update_payload["kanban_confirmed"] = True
                update_payload["kanban_stage"] = "ready_to_sell"
                update_payload["confirmed_by"] = actor
                update_payload["confirmed_at"] = now_iso
            else:
                update_payload["kanban_confirmed"] = False
                update_payload["kanban_stage"] = "cleaned"

        upd_res = db.table(TABLE_REFURBISHED).update(update_payload).eq("id", valid_id).execute()
        return (upd_res.data or [None])[0]

    updated_row = await asyncio.to_thread(_update)
    await _broadcast_refurbished_event("standardized", valid_id)
    _append_presets_to_cache(clean_grades, [])
    return {
        "ok": True,
        "message": "Đã xác nhận chuẩn hóa và chuyển sang Máy có thể bán."
        if body.confirm_ready
        else "Đã lưu thông tin chuẩn hóa kỹ thuật.",
        "item": updated_row,
    }


@router.patch("/{machine_id}/sales-info")
async def update_refurbished_sales_info(
    machine_id: str,
    body: UpdateSalesInfoRequest,
    user: dict = Depends(get_current_user),
):
    if not _can_edit_refurbished(user):
        raise HTTPException(status_code=403, detail="Chỉ KTDM hoặc Quản trị viên mới có quyền cập nhật trạng thái bán hàng.")

    valid_id = _validate_uuid(machine_id, "ID thẻ máy")
    actor = _get_actor_name(user)
    clean_sale_tags = _clean_tag_list(body.sale_tags)
    clean_sale_note = (body.sale_note or "").strip() or None
    now_iso = datetime.now(timezone.utc).isoformat()

    def _update():
        db = _db()
        curr_res = db.table(TABLE_REFURBISHED).select("id").eq("id", valid_id).limit(1).execute()
        if not curr_res.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy thẻ máy.")

        upd_res = (
            db.table(TABLE_REFURBISHED)
            .update(
                {
                    "sale_tags": clean_sale_tags,
                    "sale_note": clean_sale_note,
                    "updated_by": actor,
                    "updated_at": now_iso,
                }
            )
            .eq("id", valid_id)
            .execute()
        )
        return (upd_res.data or [None])[0]

    updated_row = await asyncio.to_thread(_update)
    await _broadcast_refurbished_event("sales_info_updated", valid_id)
    _append_presets_to_cache([], clean_sale_tags)
    return {
        "ok": True,
        "message": "Đã cập nhật trạng thái bán hàng cho Kinh doanh.",
        "item": updated_row,
    }


@router.patch("/{machine_id}/stage")
async def move_refurbished_machine_stage(
    machine_id: str,
    body: UpdateMachineStageRequest,
    user: dict = Depends(get_current_user),
):
    if not _can_edit_refurbished(user):
        raise HTTPException(status_code=403, detail="Chỉ KTDM hoặc Quản trị viên mới có quyền chuyển cột Kanban.")

    valid_id = _validate_uuid(machine_id, "ID thẻ máy")
    target_stage = body.kanban_stage.strip().lower()
    if target_stage not in ALLOWED_STAGES:
        raise HTTPException(status_code=400, detail=f"Cột Kanban không hợp lệ: {target_stage}")

    actor = _get_actor_name(user)
    now_iso = datetime.now(timezone.utc).isoformat()

    def _move():
        db = _db()
        curr_res = db.table(TABLE_REFURBISHED).select("*").eq("id", valid_id).limit(1).execute()
        if not curr_res.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy thẻ máy.")
        curr = curr_res.data[0]

        update_payload: Dict[str, Any] = {
            "kanban_stage": target_stage,
            "updated_by": actor,
            "updated_at": now_iso,
        }

        if target_stage == "sold":
            update_payload["sold_at"] = now_iso
            update_payload["sold_source"] = "manual"
            update_payload["sold_ref_id"] = (body.sold_ref_id or "").strip() or None
        elif target_stage == "ready_to_sell":
            update_payload["kanban_confirmed"] = True
            update_payload["sold_at"] = None
            update_payload["sold_source"] = None
            update_payload["sold_ref_id"] = None
            if not curr.get("confirmed_at"):
                update_payload["confirmed_by"] = actor
                update_payload["confirmed_at"] = now_iso
        elif target_stage == "cleaned":
            update_payload["kanban_confirmed"] = False
            update_payload["sold_at"] = None
            update_payload["sold_source"] = None
            update_payload["sold_ref_id"] = None

        upd_res = db.table(TABLE_REFURBISHED).update(update_payload).eq("id", valid_id).execute()
        return (upd_res.data or [None])[0]

    updated_row = await asyncio.to_thread(_move)
    await _broadcast_refurbished_event("stage_moved", valid_id)
    return {
        "ok": True,
        "message": f"Đã chuyển thẻ sang cột '{target_stage}'.",
        "item": updated_row,
    }


@router.delete("/{machine_id}")
async def delete_refurbished_machine(machine_id: str, user: dict = Depends(get_current_user)):
    if not (_is_admin_user(user) or can_access("reception_delete", user)):
        raise HTTPException(status_code=403, detail="Chỉ Quản trị viên mới có quyền xóa thẻ máy.")

    valid_id = _validate_uuid(machine_id, "ID thẻ máy")

    def _delete():
        db = _db()
        res = db.table(TABLE_REFURBISHED).delete().eq("id", valid_id).execute()
        if not res.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy thẻ máy cần xóa.")

    await asyncio.to_thread(_delete)
    await _broadcast_refurbished_event("deleted", valid_id)
    return {"ok": True, "message": "Đã xóa thẻ máy thành công."}
