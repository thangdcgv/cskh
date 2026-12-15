import logging
import re
import threading
import time
from typing import Optional, Dict, Any, List
import uuid
import asyncio

from fastapi import APIRouter, Request, Query, HTTPException, Depends, status, Path as FastAPIPath
from fastapi.responses import HTMLResponse, RedirectResponse
from pydantic import BaseModel, Field, field_validator

from database import supabase, supabase_admin
from templates_config import templates
from routers.auth import get_current_user, get_current_user_or_redirect
from routers.permissions import can_access


# ==========================================
# CẤU HÌNH LOGGING & HẰNG SỐ
# ==========================================
logger = logging.getLogger("uvicorn.error")

DEFAULT_PAGE_SIZE = 20
MAX_PAGE_SIZE = 1000
MAX_SERIAL_LENGTH = 100
MIN_SERIAL_LENGTH = 1
MAX_MODEL_NAME_LENGTH = 150
MAX_BATCH_CODE_LENGTH = 50
MAX_SCAN_SOURCE_LENGTH = 30
MAX_CREATED_BY_NAME_LENGTH = 150

SERIAL_ALLOWED_PATTERN = re.compile(r"^[A-Za-z0-9\-\_\.\/\+\#\:\s]+$")
VALID_STATUSES = ("pending", "verified", "rejected", "completed")
VALID_SCAN_SOURCES = ("scanner", "camera", "manual", "import")

SELECT_COLUMNS = (
    "id, serial_number, model_name, printer_id, batch_code, status, "
    "scan_source, created_by, created_by_name, created_at, updated_at, "
    "list_printer(brand_name, model_code)"
)

router = APIRouter(prefix="/inventory", tags=["Quản Lý Kho & Seri Thiết Bị"])
api_router = APIRouter(prefix="/api/inventory", tags=["API Kiểm Kê Seri Thiết Bị"])

# --- Ngay dưới api_router (sau dòng 42): thêm helper cache list_printer ---
_printer_cache_lock = threading.Lock()
_printer_cache: Dict[str, Any] = {"by_id": {}, "list": [], "expires_at": 0.0}


def _get_cached_printers() -> Dict[str, Any]:
    now = time.time()
    with _printer_cache_lock:
        if _printer_cache["expires_at"] > now:
            return {"by_id": _printer_cache["by_id"], "list": _printer_cache["list"]}

    res = (
        supabase.table("list_printer")
        .select("id, brand_name, model_code")
        .order("brand_name")
        .order("model_code")
        .limit(1000)
        .execute()
    )
    rows = res.data or []
    by_id = {row["id"]: row for row in rows if row.get("id") is not None}
    with _printer_cache_lock:
        _printer_cache["by_id"] = by_id
        _printer_cache["list"] = rows
        _printer_cache["expires_at"] = time.time() + 300.0
    return {"by_id": by_id, "list": rows}

# ==========================================
# HÀM CHUẨN HÓA & TRÍCH XUẤT USER
# ==========================================
def normalize_serial_value(v: str) -> str:
    normalized = " ".join(v.strip().split()).upper()
    if not normalized:
        raise ValueError("Số seri không được để trống")
    if len(normalized) > MAX_SERIAL_LENGTH:
        raise ValueError(f"Số seri tối đa {MAX_SERIAL_LENGTH} ký tự")
    if not SERIAL_ALLOWED_PATTERN.match(normalized):
        raise ValueError("Số seri chứa ký tự không hợp lệ")
    return normalized


def normalize_model_name(v: Optional[str]) -> Optional[str]:
    if not v:
        return None
    cleaned = " ".join(v.strip().split())
    return cleaned[:MAX_MODEL_NAME_LENGTH] if cleaned else None


def normalize_batch_code(v: Optional[str]) -> Optional[str]:
    if not v:
        return None
    cleaned = " ".join(v.strip().split())
    return cleaned[:MAX_BATCH_CODE_LENGTH] if cleaned else None


def normalize_scan_source(v: Optional[str]) -> str:
    if not v:
        return "scanner"
    cleaned = v.strip().lower()[:MAX_SCAN_SOURCE_LENGTH]
    return cleaned if cleaned in VALID_SCAN_SOURCES else "scanner"


def validate_uuid(val: Any) -> bool:
    if not val:
        return False
    try:
        uuid.UUID(str(val))
        return True
    except ValueError:
        return False


def extract_user_id(current_user: Any) -> Optional[str]:
    uid = current_user.get("id") if isinstance(current_user, dict) else getattr(current_user, "id", None)
    if uid and validate_uuid(uid):
        return str(uid)
    return None


def extract_user_name(current_user: Any) -> Optional[str]:
    fields = ("full_name", "ho_ten", "name", "username", "email")
    for key in fields:
        val = current_user.get(key) if isinstance(current_user, dict) else getattr(current_user, key, None)
        if val and str(val).strip():
            return str(val).strip()[:MAX_CREATED_BY_NAME_LENGTH]
    return None


def is_admin_user(current_user: Any) -> bool:
    if isinstance(current_user, dict):
        role = current_user.get("role", "") or current_user.get("user_role", "")
        is_admin_flag = current_user.get("is_admin", False)
    else:
        role = getattr(current_user, "role", "") or getattr(current_user, "user_role", "")
        is_admin_flag = getattr(current_user, "is_admin", False)
    return bool(is_admin_flag) or str(role).lower() in (
        "admin", "administrator", "manager", "quanly", "super admin", "system admin"
    )


# ==========================================
# PYDANTIC SCHEMAS (KHỚP SCHEMA DB MỚI)
# ==========================================
class SerialScanRequest(BaseModel):
    serial_number: str = Field(..., min_length=MIN_SERIAL_LENGTH, max_length=MAX_SERIAL_LENGTH)
    model_name: Optional[str] = Field(None, max_length=MAX_MODEL_NAME_LENGTH)
    printer_id: Optional[int] = Field(None)
    batch_code: Optional[str] = Field(None, max_length=MAX_BATCH_CODE_LENGTH)
    scan_source: Optional[str] = Field("scanner", max_length=MAX_SCAN_SOURCE_LENGTH)

    @field_validator("serial_number")
    @classmethod
    def validate_serial(cls, v: str) -> str:
        return normalize_serial_value(v)

    @field_validator("model_name")
    @classmethod
    def validate_mname(cls, v: Optional[str]) -> Optional[str]:
        return normalize_model_name(v)

    @field_validator("printer_id")
    @classmethod
    def validate_pid(cls, v: Optional[int]) -> Optional[int]:
        return v if (v is not None and v > 0) else None

    @field_validator("batch_code")
    @classmethod
    def validate_batch(cls, v: Optional[str]) -> Optional[str]:
        return normalize_batch_code(v)

    @field_validator("scan_source")
    @classmethod
    def validate_source(cls, v: Optional[str]) -> str:
        return normalize_scan_source(v)


class BatchSerialItem(BaseModel):
    serial_number: str = Field(..., min_length=MIN_SERIAL_LENGTH, max_length=MAX_SERIAL_LENGTH)
    model_name: Optional[str] = Field(None, max_length=MAX_MODEL_NAME_LENGTH)
    printer_id: Optional[int] = Field(None)
    scan_source: Optional[str] = Field("scanner", max_length=MAX_SCAN_SOURCE_LENGTH)

    @field_validator("serial_number")
    @classmethod
    def validate_item_serial(cls, v: str) -> str:
        return normalize_serial_value(v)

    @field_validator("model_name")
    @classmethod
    def validate_item_mname(cls, v: Optional[str]) -> Optional[str]:
        return normalize_model_name(v)

    @field_validator("printer_id")
    @classmethod
    def validate_item_pid(cls, v: Optional[int]) -> Optional[int]:
        return v if (v is not None and v > 0) else None

    @field_validator("scan_source")
    @classmethod
    def validate_item_source(cls, v: Optional[str]) -> str:
        return normalize_scan_source(v)


class BatchSerialScanRequest(BaseModel):
    batch_code: Optional[str] = Field(None, max_length=MAX_BATCH_CODE_LENGTH)
    items: List[BatchSerialItem] = Field(..., min_length=1, max_length=1000)

    @field_validator("batch_code")
    @classmethod
    def validate_batch(cls, v: Optional[str]) -> Optional[str]:
        return normalize_batch_code(v)


class StatusUpdateRequest(BaseModel):
    status: str

    @field_validator("status")
    @classmethod
    def validate_status(cls, v: str) -> str:
        normalized = v.strip().lower()
        if normalized not in VALID_STATUSES:
            raise ValueError(f"Trạng thái không hợp lệ. Cho phép: {', '.join(VALID_STATUSES)}")
        return normalized


class BatchStatusRequest(BaseModel):
    ids: List[str] = Field(..., min_length=1, max_length=5000)
    status: str

    @field_validator("status")
    @classmethod
    def validate_batch_status(cls, v: str) -> str:
        normalized = v.strip().lower()
        if normalized not in VALID_STATUSES:
            raise ValueError("Trạng thái batch không hợp lệ.")
        return normalized


class BatchDeleteRequest(BaseModel):
    ids: List[str] = Field(..., min_length=1, max_length=5000)


# ==========================================
# 1. HTML ROUTERS
# ==========================================
@router.get("/scan", response_class=HTMLResponse)
async def get_scan_page(request: Request, user: dict = Depends(get_current_user_or_redirect)):
    if not await asyncio.to_thread(can_access, "inventory_scan", user):
        return HTMLResponse(
            "⛔ Bạn không có quyền truy cập chức năng Nhập hàng!",
            status_code=status.HTTP_403_FORBIDDEN,
        )
    can_review = await asyncio.to_thread(can_access, "inventory_review", user)
    return templates.TemplateResponse(
        request=request,
        name="scan_inventory.html",
        context={
            "current_user": user,
            "user": user,
            "is_admin": bool(can_review),
            "page_title": "Barcode To Sheet · Nhập Hàng",
        },
    )


@router.get("/admin/review", response_class=HTMLResponse)
async def get_admin_review_page(request: Request, current_user: dict = Depends(get_current_user_or_redirect)):
    can_review = await asyncio.to_thread(can_access, "inventory_review", current_user)
    if not is_admin_user(current_user) and not can_review:
        return RedirectResponse(url="/", status_code=303)
    return templates.TemplateResponse(
        request=request,
        name="admin/admin_inventory_review.html",
        context={"current_user": current_user}
    )


# ==========================================
# 2. API ROUTERS
# ==========================================
@api_router.get("/printers", status_code=status.HTTP_200_OK)
def get_printer_list(
    q: Optional[str] = Query(None, max_length=100),
    page: int = Query(1, ge=1),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
    current_user: dict = Depends(get_current_user)
):
    try:
        rows = _get_cached_printers()["list"]
        if q and q.strip():
            kw = q.strip().lower()
            rows = [
                r for r in rows
                if kw in (r.get("brand_name") or "").lower() or kw in (r.get("model_code") or "").lower()
            ]

        total = len(rows)
        offset = (page - 1) * page_size
        paged_rows = rows[offset: offset + page_size]

        return {
            "status": "success",
            "data": paged_rows,
            "pagination": {
                "page": page,
                "page_size": page_size,
                "total": total,
                "total_pages": (total + page_size - 1) // page_size if page_size else 1
            }
        }
    except Exception as e:
        logger.exception("Lỗi khi tải danh sách máy in: %s", str(e))
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi tải danh sách máy in.")


@api_router.post("/scan-serial", status_code=status.HTTP_201_CREATED)
def create_serial_record(payload: SerialScanRequest, current_user: dict = Depends(get_current_user)):
    user_id = extract_user_id(current_user)
    user_name = extract_user_name(current_user)
    serial = payload.serial_number

    try:
        resolved_pid: Optional[int] = None
        resolved_model_name: Optional[str] = payload.model_name
        printer_info = None

        if payload.printer_id:
            printer_info = _get_cached_printers()["by_id"].get(payload.printer_id)
            if printer_info:
                resolved_pid = printer_info["id"]
                if not resolved_model_name:
                    resolved_model_name = f"{printer_info.get('brand_name', '')} {printer_info.get('model_code', '')}".strip()

        data_to_insert: Dict[str, Any] = {
            "serial_number": serial,
            "model_name": resolved_model_name,
            "printer_id": resolved_pid,
            "batch_code": payload.batch_code,
            "status": "pending",
            "scan_source": payload.scan_source,
            "created_by": user_id,
            "created_by_name": user_name
        }

        response = supabase_admin.table("inventory_serials").insert(data_to_insert).execute()
        if not response.data:
            raise HTTPException(status_code=400, detail="Không thể lưu dữ liệu.")

        return {
            "status": "success",
            "message": f"Đã lưu thành công Seri: {serial}",
            "data": response.data[0],
            "printer_info": printer_info
        }
    except HTTPException:
        raise
    except Exception as e:
        error_msg = str(e)
        if "duplicate key" in error_msg or "23505" in error_msg:
            raise HTTPException(status_code=409, detail=f"Mã Seri '{serial}' đã tồn tại trong hệ thống!")
        logger.exception("Lỗi lưu serial đơn lẻ: %s", error_msg)
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi lưu dữ liệu.")


@api_router.post("/scan-serial/batch", status_code=status.HTTP_200_OK)
def create_serial_records_batch(payload: BatchSerialScanRequest, current_user: dict = Depends(get_current_user)):
    """Đồng bộ hàng loạt 1 phiếu (batch_code) lên public.inventory_serials (hỗ trợ mọi loại thiết bị)."""
    user_id = extract_user_id(current_user)
    user_name = extract_user_name(current_user)

    unique_items: Dict[str, BatchSerialItem] = {}
    duplicate_in_payload: List[str] = []
    for item in payload.items:
        if item.serial_number in unique_items:
            duplicate_in_payload.append(item.serial_number)
        else:
            unique_items[item.serial_number] = item

    serials = list(unique_items.keys())
    printer_ids = list({item.printer_id for item in unique_items.values() if item.printer_id})

    try:
        valid_printers_map: Dict[int, Dict[str, Any]] = _get_cached_printers()["by_id"] if printer_ids else {}

        existing_serials = set()
        for i in range(0, len(serials), 200):
            chunk_sn = serials[i:i + 200]
            existing_res = supabase_admin.table("inventory_serials").select("serial_number").in_("serial_number", chunk_sn).execute()
            for row in (existing_res.data or []):
                existing_serials.add(row["serial_number"])

        rows_to_insert: List[Dict[str, Any]] = []
        results: List[Dict[str, Any]] = []

        for dup in duplicate_in_payload:
            results.append({"serial_number": dup, "status": "duplicate", "reason": "Trùng lặp trong phiếu"})

        for serial, item in unique_items.items():
            if serial in existing_serials:
                results.append({"serial_number": serial, "status": "duplicate", "reason": "Đã tồn tại trên hệ thống"})
                continue

            matched_printer = valid_printers_map.get(item.printer_id) if item.printer_id else None
            resolved_pid = matched_printer["id"] if matched_printer else None
            resolved_model_name = item.model_name
            if not resolved_model_name and matched_printer:
                resolved_model_name = f"{matched_printer.get('brand_name', '')} {matched_printer.get('model_code', '')}".strip()

            rows_to_insert.append({
                "serial_number": serial,
                "model_name": resolved_model_name,
                "printer_id": resolved_pid,
                "batch_code": payload.batch_code,
                "status": "pending",
                "scan_source": item.scan_source,
                "created_by": user_id,
                "created_by_name": user_name
            })

        saved_map: Dict[str, Any] = {}
        for i in range(0, len(rows_to_insert), 200):
            chunk_rows = rows_to_insert[i:i + 200]
            insert_res = supabase_admin.table("inventory_serials").insert(chunk_rows).execute()
            for r in (insert_res.data or []):
                saved_map[r["serial_number"]] = r.get("id")

        for row in rows_to_insert:
            sn = row["serial_number"]
            if sn in saved_map:
                results.append({"serial_number": sn, "status": "saved", "id": saved_map[sn]})
            else:
                results.append({"serial_number": sn, "status": "error", "reason": "Không thể ghi vào DB"})

        saved_count = sum(1 for r in results if r["status"] == "saved")
        dup_count = sum(1 for r in results if r["status"] == "duplicate")
        err_count = sum(1 for r in results if r["status"] == "error")

        return {
            "status": "success",
            "batch_code": payload.batch_code,
            "summary": {
                "total": len(payload.items),
                "saved": saved_count,
                "duplicate": dup_count,
                "error": err_count
            },
            "results": results
        }
    except Exception as e:
        logger.exception("Lỗi đồng bộ batch serial: %s", str(e))
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi đồng bộ phiếu quét.")


@api_router.get("/history", status_code=status.HTTP_200_OK)
def get_scan_history(
    page: int = Query(1, ge=1),
    page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
    status_filter: Optional[str] = Query(None),
    serial_search: Optional[str] = Query(None, max_length=100),
    batch_code: Optional[str] = Query(None, max_length=MAX_BATCH_CODE_LENGTH),
    current_user: dict = Depends(get_current_user)
):
    user_id = extract_user_id(current_user)
    admin_mode = is_admin_user(current_user)

    if not admin_mode and not user_id:
        raise HTTPException(status_code=401, detail="Không xác định được người dùng.")

    try:
        query = supabase_admin.table("inventory_serials").select(SELECT_COLUMNS, count="exact")
        if not admin_mode:
            query = query.eq("created_by", user_id)

        if status_filter:
            status_clean = status_filter.strip().lower()
            if status_clean in VALID_STATUSES:
                query = query.eq("status", status_clean)

        if batch_code and batch_code.strip():
            escaped_batch = batch_code.strip().replace("%", "\\%").replace("_", "\\_")
            query = query.ilike("batch_code", f"%{escaped_batch}%")

        if serial_search and serial_search.strip():
            escaped = serial_search.strip().replace("%", "\\%").replace("_", "\\_")
            query = query.ilike("serial_number", f"%{escaped}%")

        offset = (page - 1) * page_size
        response = query.order("created_at", desc=True).range(offset, offset + page_size - 1).execute()
        total = response.count if response.count is not None else len(response.data or [])

        return {
            "status": "success",
            "data": response.data or [],
            "is_admin": admin_mode,
            "pagination": {
                "page": page,
                "page_size": page_size,
                "total": total,
                "total_pages": (total + page_size - 1) // page_size if page_size else 1
            }
        }
    except Exception:
        logger.exception("Lỗi tải lịch sử kiểm kê")
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi lấy lịch sử.")


@api_router.get("/records/{record_id}", status_code=status.HTTP_200_OK)
def get_serial_record_detail(record_id: str = FastAPIPath(...), current_user: dict = Depends(get_current_user)):
    if not validate_uuid(record_id):
        raise HTTPException(status_code=400, detail="ID bản ghi không hợp lệ (Phải là UUID).")

    user_id = extract_user_id(current_user)
    try:
        response = supabase_admin.table("inventory_serials").select(SELECT_COLUMNS).eq("id", record_id).limit(1).execute()

        if not response.data:
            raise HTTPException(status_code=404, detail=f"Không tìm thấy bản ghi ID {record_id}.")

        record = response.data[0]
        if not is_admin_user(current_user) and record.get("created_by") != user_id:
            raise HTTPException(status_code=403, detail="Bạn không có quyền xem bản ghi này.")

        return {"status": "success", "data": record}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=500, detail="Lỗi hệ thống.")


@api_router.patch("/records/{record_id}/status", status_code=status.HTTP_200_OK)
@api_router.patch("/records/{record_id}/status", status_code=status.HTTP_200_OK)
def update_record_status(record_id: str, payload: StatusUpdateRequest, current_user: dict = Depends(get_current_user)):
    if not is_admin_user(current_user):
        raise HTTPException(status_code=403, detail="Yêu cầu quyền quản trị.")
    if not validate_uuid(record_id):
        raise HTTPException(status_code=400, detail="ID bản ghi không hợp lệ.")

    try:
        response = supabase_admin.table("inventory_serials").update({"status": payload.status}).eq("id", record_id).execute()
        if not response.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy bản ghi.")
        return {"status": "success", "message": "Đã cập nhật trạng thái", "data": response.data[0]}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=500, detail="Lỗi hệ thống.")


@api_router.delete("/records/{record_id}", status_code=status.HTTP_200_OK)
def delete_record(record_id: str, current_user: dict = Depends(get_current_user)):
    if not is_admin_user(current_user):
        raise HTTPException(status_code=403, detail="Yêu cầu quyền quản trị.")
    if not validate_uuid(record_id):
        raise HTTPException(status_code=400, detail="ID bản ghi không hợp lệ.")

    try:
        response = supabase_admin.table("inventory_serials").delete().eq("id", record_id).execute()
        if not response.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy bản ghi.")
        return {"status": "success", "message": f"Đã xóa Seri: {response.data[0].get('serial_number')}"}
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi xóa.")


@api_router.get("/stats", status_code=status.HTTP_200_OK)
async def get_inventory_stats(current_user: dict = Depends(get_current_user)):
    user_id = extract_user_id(current_user)
    admin_mode = is_admin_user(current_user)

    def _count_by_status(st: str) -> int:
        query = supabase_admin.table("inventory_serials").select("id", count="exact").eq("status", st)
        if not admin_mode and user_id:
            query = query.eq("created_by", user_id)
        res = query.limit(1).execute()
        return res.count or 0

    try:
        results = await asyncio.gather(*(asyncio.to_thread(_count_by_status, st) for st in VALID_STATUSES))
        counts: Dict[str, int] = dict(zip(VALID_STATUSES, results))
        total = sum(counts.values())

        return {"status": "success", "data": {"total": total, "by_status": counts, "is_admin": admin_mode}}
    except Exception:
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi lấy thống kê.")


@api_router.patch("/records/batch-status", status_code=status.HTTP_200_OK)
def batch_update_status(payload: BatchStatusRequest, current_user: dict = Depends(get_current_user)):
    if not is_admin_user(current_user):
        raise HTTPException(status_code=403, detail="Yêu cầu quyền quản trị.")

    invalid_ids = [uid for uid in payload.ids if not validate_uuid(uid)]
    if invalid_ids:
        raise HTTPException(status_code=400, detail=f"Có {len(invalid_ids)} ID không hợp lệ (không phải UUID).")

    try:
        updated_count = 0
        for i in range(0, len(payload.ids), 200):
            chunk_ids = payload.ids[i:i + 200]
            response = supabase_admin.table("inventory_serials").update({"status": payload.status}).in_("id", chunk_ids).execute()
            updated_count += len(response.data or [])

        return {
            "status": "success",
            "message": f"Đã cập nhật {updated_count}/{len(payload.ids)} bản ghi",
            "updated": updated_count,
            "requested": len(payload.ids)
        }
    except Exception as e:
        logger.exception("Lỗi batch update status: %s", str(e))
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi cập nhật hàng loạt.")


@api_router.post("/records/batch-delete", status_code=status.HTTP_200_OK)
def batch_delete_records(payload: BatchDeleteRequest, current_user: dict = Depends(get_current_user)):
    if not is_admin_user(current_user):
        raise HTTPException(status_code=403, detail="Yêu cầu quyền quản trị.")

    invalid_ids = [uid for uid in payload.ids if not validate_uuid(uid)]
    if invalid_ids:
        raise HTTPException(status_code=400, detail=f"Có {len(invalid_ids)} ID không hợp lệ.")

    try:
        deleted_count = 0
        for i in range(0, len(payload.ids), 200):
            chunk_ids = payload.ids[i:i + 200]
            del_res = supabase_admin.table("inventory_serials").delete().in_("id", chunk_ids).execute()
            deleted_count += len(del_res.data or [])

        missing = len(payload.ids) - deleted_count
        return {
            "status": "success",
            "message": f"Đã xóa {deleted_count} bản ghi" + (f", {missing} ID không tồn tại" if missing else ""),
            "deleted": deleted_count,
            "requested": len(payload.ids),
            "missing": missing
        }
    except Exception as e:
        logger.exception("Lỗi batch delete: %s", str(e))
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi xóa hàng loạt.")
