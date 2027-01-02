import asyncio
import hashlib
import logging
import json
import re
import time
import unicodedata
import urllib.parse
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional
from uuid import UUID, uuid4

from concurrent.futures import ThreadPoolExecutor
from fastapi import APIRouter, BackgroundTasks, Body, Depends, HTTPException, Query, Request, status, File, Form, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from database import settings, supabase, supabase_admin
from routers.auth import get_current_user, get_current_user_or_redirect
from routers.permissions import can_access, can_access_workflow, get_workflow_permissions
from routers.refurbished_machines import mark_refurbished_machines_sold_by_serial
from templates_config import templates
from websocket_manager import manager
try:
    from PIL import Image, ImageOps
except ImportError:
    Image = None
    ImageOps = None

logger = logging.getLogger("uvicorn.error")
VN_TZ = timezone(timedelta(hours=7))
TABLE = "repairs"
MAX_CODE_RETRY = 5
ALLOWED_STATUSES = {"received", "processing", "fixed", "returned", "cancelled"}

router = APIRouter(prefix="/api/reception", tags=["Reception"])

_settings_cache = {"data": {}, "expires_at": 0}

# Pool dùng chung cho các truy vấn con chạy song song (không tạo pool mới mỗi request).
# Chỉ submit tác vụ "lá" (không tự submit tiếp vào pool này) để tránh deadlock.
_db_pool = ThreadPoolExecutor(max_workers=32, thread_name_prefix="reception-db")


# ==================== SCHEMAS ====================
class ReceiveItemRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    customer_name: str = Field(..., min_length=1, max_length=200)
    phone: str = Field(..., min_length=8, max_length=20)
    address: Optional[str] = Field(None, max_length=500)
    note: Optional[str] = Field(None, max_length=1000)
    received_note: Optional[str] = Field(None, max_length=1000)
    base_job_id: Optional[str] = Field(None, max_length=100)


class UpdateItemRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    customer_name: Optional[str] = Field(None, min_length=1, max_length=200)
    phone: Optional[str] = Field(None, min_length=8, max_length=20)
    address: Optional[str] = Field(None, max_length=500)
    note: Optional[str] = Field(None, max_length=1000)
    received_note: Optional[str] = Field(None, max_length=1000)
    status: Optional[str] = None


class ReturnItemRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    received_note: Optional[str] = Field(None, max_length=1000)
    returned_note: Optional[str] = Field(None, max_length=1000)
    returned_method: Optional[str] = Field(None, max_length=100)
    is_fixed: Optional[bool] = None


# ==================== HELPERS ====================
def normalize_phone(phone: str) -> str:
    """Chuẩn hóa SĐT về dạng 0xxxxxxxxx (chỉ số, 10 ký tự) — khớp CHECK constraint"""
    digits = re.sub(r"\D", "", phone or "")
    if digits.startswith("84") and len(digits) == 11:
        return "0" + digits[2:]
    if digits.startswith("0") and len(digits) == 10:
        return digits
    if len(digits) == 9 and digits[0] in "35789":
        return "0" + digits
    return digits[:11] if digits else ""


def escape_postgrest(value: str) -> str:
    return (
        value.replace("\\", "\\\\")
        .replace("%", "\\%")
        .replace("_", "\\_")
        .replace(",", "\\,")
        .replace("(", "\\(")
        .replace(")", "\\)")
    )

CHAM_CONG_DEFAULT_CFG = {
    "price_may_lon": 80000,
    "price_may_ep": 50000,
    "moc_km_1": 30000,
    "moc_km_2": 50000,
    "moc_km_3": 70000,
    "moc_km_4": 80000,
    "phi_vuot_50km": 5000,
    "phu_cap_di_tinh": 500000,
    "phu_cap_dem_ks": 350000,
    "phu_cap_ngay_an": 200000,
    "phu_cap_tho_phu": 80000,
    "phu_cap_ngoai_gio": 200000,
}

INSTALLATION_KEYWORDS = ("ghld", "giao hang lap dat", "lap dat")

EMPTY_NOTE_VALUES = {
    "",
    "chưa ghi chú",
    "chua ghi chu",
    "chưa ghi nhận",
    "chua ghi nhan",
    "bình thường",
    "binh thuong",
    "no value",
    "null",
    "none",
}


def _to_ascii_sms(text: str) -> str:
    """Chuyển tiếng Việt có dấu sang không dấu để SMS giữ chuẩn 160 ký tự/tin."""
    if not text:
        return ""
    text = text.replace("đ", "d").replace("Đ", "D")
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(c for c in nfkd if not unicodedata.combining(c))


_SMS_FALLBACK = {
    "sms_hotline": "0938580406",
    "tracking_domain": "cskh-nu.vercel.app",
    "company_name": "May in Dai Thanh",
}


def _get_sms_settings() -> dict:
    now = time.time()
    if _settings_cache["data"] and now < _settings_cache["expires_at"]:
        return _settings_cache["data"]

    try:
        res = (
            supabase_admin.table("system_settings")
            .select("key, value")
            .in_("key", list(_SMS_FALLBACK.keys()))
            .execute()
        )
        data = {item["key"]: (item["value"] or "").strip() for item in (res.data or [])}
        missing = [k for k in _SMS_FALLBACK if not data.get(k)]
        if missing:
            logger.error(f"system_settings thiếu hoặc rỗng: {missing} - dùng giá trị mặc định")
        for key, value in _SMS_FALLBACK.items():
            data.setdefault(key, value)
    except Exception as e:
        logger.error(f"Không đọc được cấu hình SMS: {e} - dùng mặc định, KHÔNG cache")
        return dict(_SMS_FALLBACK)

    logger.info(f"SMS config: hotline={data['sms_hotline']}")
    _settings_cache["data"] = data
    _settings_cache["expires_at"] = now + 60
    return data



def generate_sms_info(phone, customer_name, code, note, msg_type) -> Optional[dict]:
    if not phone:
        return None

    phone_clean = normalize_phone(phone)
    if not phone_clean:
        return None

    cfg = _get_sms_settings()
    hotline = cfg["sms_hotline"]
    company = _to_ascii_sms(cfg["company_name"])
    name_clean = _to_ascii_sms((customer_name or "Khach le").strip())
    now_str = datetime.now(VN_TZ).strftime("%H:%M %d/%m/%Y")

    raw_note = (note or "").strip()
    has_real_note = raw_note.lower() not in EMPTY_NOTE_VALUES
    note_segment = f" Ghi chu: {_to_ascii_sms(raw_note)}." if has_real_note else ""

    if msg_type == "receive":
        sms_text = (
            f"{company} tao phieu [{code}] tiep nhan thiet bi KH {name_clean} "
            f"luc {now_str}.{note_segment} LH: {hotline}"
        )
    else:
        sms_text = (
            f"{company} da hoan tra thiet bi [{code}] cho KH {name_clean} "
            f"luc {now_str}. Cam on Quy khach! LH: {hotline}"
        )

    encoded_text = urllib.parse.quote(sms_text)
    return {
        "phone": phone_clean,
        "text": sms_text,
        "sms_link": f"sms:{phone_clean}?body={encoded_text}",
        "sms_link_ios": f"sms:{phone_clean}&body={encoded_text}",
    }

@router.get("/share-link")
async def get_share_link(
    phone: str,
    code: str = "",
    customer_name: str = "",
    msg_type: str = "receive",
    user: dict = Depends(get_current_user),
):
    if not await asyncio.to_thread(can_access, "reception", user, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền truy cập quy trình tiếp nhận.")
    """Server sinh text + link SMS/Zalo; client chỉ copy và mở link."""
    info = await asyncio.to_thread(
        generate_sms_info, phone, customer_name, code, "", msg_type
    )
    if not info:
        raise HTTPException(status_code=400, detail="Số điện thoại không hợp lệ")
    return {
        **info,
        "zalo_link": f"https://zalo.me/{info['phone']}",
    }


async def get_next_code() -> tuple[str, int]:
    now_vn = datetime.now(VN_TZ)
    prefix = f"NT-{now_vn.strftime('%m%d')}-"
    today_start_utc = (
        now_vn.replace(hour=0, minute=0, second=0, microsecond=0)
        .astimezone(timezone.utc)
        .isoformat()
    )
    query = (
        supabase.table(TABLE)
        .select("code")
        .gte("created_at", today_start_utc)
        .like("code", f"{prefix}%")
        .order("code", desc=True)
        .limit(1)
    )
    res = await asyncio.to_thread(query.execute)
    next_num = 1
    if res.data and res.data[0].get("code"):
        parts = res.data[0]["code"].split("-")
        if len(parts) >= 3:
            try:
                next_num = int(parts[-1]) + 1
            except (ValueError, IndexError):
                pass
    return prefix, next_num


async def safe_broadcast(message: dict) -> None:
    try:
        await manager.broadcast(message)
    except Exception as e:
        logger.warning(f"WebSocket broadcast failed: {e}")

def _get_actor_name(user: Optional[dict]) -> str:
    if not user or not isinstance(user, dict):
        return ""
    return str(
        user.get("ho_ten")
        or user.get("display_name")
        or user.get("full_name")
        or user.get("username")
        or user.get("email")
        or ""
    ).strip()


# Cột chưa tồn tại trong DB: nhớ 10 phút để không tốn 1 request lỗi ở mỗi lần ghi
_missing_cols: Dict[str, Dict[str, float]] = {}
_MISSING_COL_TTL = 600


def _safe_table_write(table_name: str, payload: dict, run):
    data = dict(payload)
    known = _missing_cols.setdefault(table_name, {})
    now = time.time()
    for col, expires_at in list(known.items()):
        if now < expires_at:
            data.pop(col, None)
        else:
            known.pop(col, None)

    for _ in range(8):
        try:
            return run(data)
        except Exception as exc:
            msg = str(exc)
            m = re.search(r"['\"]([a-zA-Z0-9_]+)['\"] column", msg) or re.search(
                r'column "([a-zA-Z0-9_]+)"', msg
            )
            if m and m.group(1) in data:
                bad_col = m.group(1)
                logger.warning(f"Bỏ qua cột chưa tồn tại {table_name}.{bad_col}")
                data.pop(bad_col, None)
                # Chỉ ghi nhớ khi chắc chắn là lỗi thiếu cột (không phải lỗi ràng buộc dữ liệu)
                if "schema cache" in msg or "does not exist" in msg:
                    known[bad_col] = time.time() + _MISSING_COL_TTL
                continue
            raise
    return run(data)


def _safe_table_update(client, table_name: str, payload: dict, match_col: str, match_val: Any):
    """Cập nhật bảng và tự bỏ qua cột audit nếu DB chưa chạy ALTER TABLE."""
    return _safe_table_write(
        table_name,
        payload,
        lambda data: client.table(table_name).update(data).eq(match_col, match_val).execute(),
    )


def _safe_table_insert(client, table_name: str, payload: dict):
    """Insert bảng và tự bỏ qua cột audit nếu DB chưa chạy ALTER TABLE."""
    return _safe_table_write(
        table_name,
        payload,
        lambda data: client.table(table_name).insert(data).execute(),
    )

# ==================== TRANG GIAO DIỆN ====================
@router.get("/page", response_class=HTMLResponse)
async def reception_page(request: Request, user: dict = Depends(get_current_user_or_redirect)):
    allowed = await asyncio.to_thread(can_access, "reception", user, True)
    if not allowed:
        return HTMLResponse(
            "⛔ Bạn không có quyền truy cập trang Lễ tân tiếp nhận!",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    async def _resolve_page_perms() -> dict:
        async def _check_cc() -> bool:
            return bool(
                await asyncio.to_thread(can_access, "installation_cham_cong", user, True)
                or await asyncio.to_thread(can_access, "danh_sach_cham_cong", user, True)
            )

        can_delete, can_w_create, can_w_edit, can_w_delete, can_cc, workflow_permissions = await asyncio.gather(
            asyncio.to_thread(can_access, "reception_delete", user, True),
            asyncio.to_thread(can_access, "installation_warranty_create", user, True),
            asyncio.to_thread(can_access, "installation_warranty_edit", user, True),
            asyncio.to_thread(can_access, "installation_warranty_delete", user, True),
            _check_cc(),
            asyncio.to_thread(get_workflow_permissions, user),
        )
        return {
            "can_delete": bool(can_delete),
            "can_edit": True,
            "workflow_permissions": workflow_permissions,
            # Keep order actions tied to the same evaluated permissions that
            # drive the warranty controls for the KTLD workflow.
            "can_delete_installation_order": bool(can_w_delete),
            "can_edit_installation_order": bool(can_w_edit),
            "can_install_warranty": bool(can_w_create or can_w_edit or can_w_delete),
            "can_install_warranty_create": bool(can_w_create),
            "can_install_warranty_edit": bool(can_w_edit),
            "can_install_warranty_delete": bool(can_w_delete),
            "can_install_cham_cong": can_cc,
        }

    user_perms, cham_cong_cfg, sms_cfg = await asyncio.gather(
        _resolve_page_perms(),
        asyncio.to_thread(_get_cham_cong_config),
        asyncio.to_thread(_get_sms_settings),
    )

    return templates.TemplateResponse(
        request=request,
        name="reception.html",
        headers={"Cache-Control": "no-store"},
        context={
            "current_user": user,
            "user_perms": user_perms,
            "cham_cong_config": cham_cong_cfg,
            "sms_hotline": sms_cfg.get("sms_hotline", ""),
            "tracking_domain": sms_cfg.get("tracking_domain", ""),
            "session": request.session,
            "supabase_url": getattr(settings, "SUPABASE_URL", ""),
            "supabase_anon_key": getattr(
                settings, "SUPABASE_ANON_KEY", getattr(settings, "SUPABASE_KEY", "")
            ),
        },
    )


# ==================== 1. TIẾP NHẬN MÁY ====================
@router.post("/receive")
async def create_reception_record(
    data: ReceiveItemRequest,
    background_tasks: BackgroundTasks,
    user: dict = Depends(get_current_user),
):
    if not await asyncio.to_thread(can_access_workflow, user, "repair"):
        raise HTTPException(status_code=403, detail="Bạn không được cấp quyền thao tác quy trình sửa chữa.")

    phone_clean = normalize_phone(data.phone)
    if not phone_clean:
        raise HTTPException(status_code=400, detail="Số điện thoại không hợp lệ")

    now_utc = datetime.now(timezone.utc).isoformat()
    creator_name = (
        user.get("ho_ten")
        or user.get("username")
        or user.get("email")
        or ""
    ).strip()
    record = None
    final_code = None

    for attempt in range(MAX_CODE_RETRY):
        prefix, next_num = await get_next_code()
        next_num += attempt
        final_code = f"{prefix}{next_num:03d}"

        base_job_id = data.base_job_id or f"MANUAL-{final_code}-{uuid4().hex[:6]}"

        payload = {
            "code": final_code,
            "base_job_id": base_job_id,
            "customer_name": data.customer_name,
            "phone": phone_clean,
            "address": data.address,
            "note": data.note or "Chưa ghi nhận",
            "received_note": data.received_note,
            "status": "received",
            "current_process": "repair",
            "created_by": creator_name or None,
            "updated_at": now_utc,
        }
        try:
            insert_res = await asyncio.to_thread(
                supabase.table(TABLE).insert(payload).execute
            )
            if insert_res.data:
                record = insert_res.data[0]
                break
        except Exception as e:
            err_msg = str(e).lower()
            if "duplicate" in err_msg and "base_job_id" in err_msg:
                raise HTTPException(status_code=400, detail="Mã công việc (base_job_id) đã tồn tại")
            if "duplicate" in err_msg and attempt < MAX_CODE_RETRY - 1:
                await asyncio.sleep(0.05 * (attempt + 1))
                continue
            logger.error(f"Lỗi insert phiếu tiếp nhận: {e}", exc_info=True)
            raise HTTPException(status_code=500, detail="Không thể lưu phiếu, vui lòng thử lại")

    if not record:
        raise HTTPException(status_code=500, detail="Không thể tạo mã phiếu, vui lòng thử lại")

    background_tasks.add_task(safe_broadcast, {"type": "reception_new", "record": record})
    sms_note = data.received_note or data.note
    sms_info = await asyncio.to_thread(
        generate_sms_info, phone_clean, data.customer_name, final_code, sms_note, "receive"
    )
    return {"success": True, "message": "Đã tạo phiếu tiếp nhận!", "data": record, "sms_info": sms_info}


# ==================== 2. TRA CỨU & LỌC ====================
@router.get("/search")
async def search_reception_records(
    query_str: Optional[str] = Query(None),
    status: Optional[str] = Query("all"),
    workflow: Optional[str] = Query("all"),
    staff_name: Optional[str] = Query(None),
    staff_role: Optional[str] = Query("all"),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(100, ge=1, le=200),
    user: dict = Depends(get_current_user),
):
    if not await asyncio.to_thread(can_access, "reception", user, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền xem quy trình tiếp nhận.")

    q = (query_str or "").strip()
    db_query = supabase.table(TABLE).select("*", count="exact")

    if workflow and workflow.strip().lower() in {"repair", "storage", "delivery"}:
        db_query = db_query.eq("current_process", workflow.strip().lower())

    if q:
        q_esc = escape_postgrest(q)
        db_query = db_query.or_(
            f"phone.ilike.%{q_esc}%,customer_name.ilike.%{q_esc}%,code.ilike.%{q_esc}%"
        )

    if status and status.strip().lower() != "all":
        st = status.strip().lower()
        if st == "received":
            db_query = db_query.eq("status", "received").eq("current_process", "repair")
        elif st in ("processing", "repairing"):
            db_query = db_query.in_("status", ["processing", "repairing"]).eq("current_process", "repair")
        elif st == "fixed":
            db_query = db_query.eq("status", "fixed").eq("current_process", "repair")
        elif st == "storage":
            db_query = (
                db_query.eq("current_process", "storage")
                .neq("status", "cancelled")
                .or_("storage_status.is.null,storage_status.neq.dispatched")
            )
        elif st == "delivery":
            db_query = (
                db_query.eq("current_process", "delivery")
                .neq("status", "cancelled")
                .or_("delivery_status.is.null,delivery_status.neq.delivered")
            )
        elif st == "returned":
            db_query = db_query.or_("status.eq.returned,storage_status.eq.dispatched,delivery_status.eq.delivered")
        elif st == "cancelled":
            db_query = db_query.eq("status", "cancelled")
        else:
            db_query = db_query.eq("status", st)
    if date_from and re.match(r"^\d{4}-\d{2}-\d{2}$", date_from.strip()):
        db_query = db_query.gte("created_at", f"{date_from.strip()}T00:00:00+07:00")
    if date_to and re.match(r"^\d{4}-\d{2}-\d{2}$", date_to.strip()):
        db_query = db_query.lte("created_at", f"{date_to.strip()}T23:59:59+07:00")

    s_name = (staff_name or "").strip()
    s_role = (staff_role or "all").strip().lower()
    if s_name:
        s_esc = escape_postgrest(s_name)
        role_cols = {
            "creator": ["created_by"],
            "updater": ["updated_by"],
            "responder": ["returned_by", "sms_sent_by", "link_sent_by"],
            "all": ["created_by", "updated_by", "returned_by", "sms_sent_by", "link_sent_by"],
        }.get(s_role, ["created_by", "updated_by", "returned_by", "sms_sent_by", "link_sent_by"])
        or_expr = ",".join(f"{col}.ilike.%{s_esc}%" for col in role_cols)
        db_query = db_query.or_(or_expr)
    start = (page - 1) * limit
    end = start + limit - 1
    try:
        res = await asyncio.to_thread(
            lambda: db_query.order("created_at", desc=True).range(start, end).execute()
        )
    except Exception as e:
        logger.error(f"Lỗi tra cứu: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Lỗi tra cứu dữ liệu")

    total = res.count if res.count is not None else len(res.data or [])
    total_pages = (total + limit - 1) // limit if total > 0 else 1
    return {
        "success": True,
        "data": res.data or [],
        "pagination": {"page": page, "limit": limit, "total": total, "total_pages": total_pages},
    }

# ==================== 3. QUY TRÌNH KỸ THUẬT LẮP ĐẶT (KTLĐ) ====================
# LƯU Ý: Toàn bộ route /installations và các Schema phải đặt TRƯỚC route động /{record_id}
class InstallationNormalizePayload(BaseModel):
    customer_name: str
    phone: Optional[str] = ""
    address: Optional[str] = ""
    model_hint: Optional[str] = ""
    serial_number: Optional[str] = ""
    note: Optional[str] = ""


def _normalize_warranty_phone(phone: Any) -> str:
    digits = re.sub(r"\D", "", str(phone or ""))
    if digits.startswith("84") and len(digits) == 11:
        digits = "0" + digits[2:]
    elif digits and not digits.startswith("0") and len(digits) in (9, 10):
        digits = "0" + digits
    return digits


def _validate_warranty_condition(cond: Any) -> str:
    val = str(cond or "").strip().lower()
    if any(k in val for k in ("qua sử dụng", "cũ", "used")):
        return "Đã qua sử dụng"
    return "Máy mới"


def _fetch_order_warranty_records(order: dict) -> List[dict]:
    """Lấy tất cả phiếu bảo hành thuộc 1 đơn KTLĐ (hỗ trợ đơn nhiều máy)."""
    found_map: Dict[str, dict] = {}
    first_id = str(order.get("warranty_record_id") or "").strip()
    serials = [
        s.strip().upper()
        for s in str(order.get("serial_number") or "").split(",")
        if s.strip()
    ]

    queries = []
    if first_id:
        queries.append(
            supabase_admin.table("warranty_records").select("*").eq("id", first_id).limit(1)
        )
    if serials:
        queries.append(
            supabase_admin.table("warranty_records").select("*").in_("serial_number", serials)
        )

    for res in _db_pool.map(lambda query: query.execute(), queries):
        for row in (res.data or []):
            found_map[str(row["id"])] = row

    rows = list(found_map.values())
    rows.sort(key=lambda r: str(r.get("created_at") or ""))
    return rows


def _extract_latest_editor_from_log(edit_log: str) -> str:
    """Trích tên người sửa gần nhất từ dòng log 'SỬA PHIẾU BH' hoặc 'CẬP NHẬT'."""
    if not edit_log:
        return ""
    for line in reversed(str(edit_log).splitlines()):
        m = re.search(
            r"\]\s*([^:]+):\s*(?:SỬA PHIẾU BH|CẬP NHẬT|CHỈNH SỬA)",
            line,
            flags=re.IGNORECASE,
        )
        if m:
            return m.group(1).strip()
    return ""


_syncing_ids: Dict[Any, float] = {}  # id đơn -> thời điểm bắt đầu đồng bộ


def _sync_external_warranties_bg(sync_items: List[dict]) -> None:
    """Đồng bộ liên kết warranty_record_id vào installation_orders sau khi đã gửi response."""
    for item in sync_items:
        try:
            _safe_table_update(
                supabase_admin,
                "installation_orders",
                item["patch"],
                "id",
                item["id"],
            )
        except Exception as sync_err:
            logger.warning(f"Không đồng bộ ngược warranty_record_id cho đơn {item.get('id')}: {sync_err}")
        finally:
            _syncing_ids.pop(item["id"], None)


# Cache ngắn hạn cho danh sách KTLĐ (riêng từng instance)
_INSTALL_CACHE_TTL = 15
_install_cache: Dict[tuple, tuple] = {}
_install_cache_gen = 0


def _invalidate_installations() -> None:
    global _install_cache_gen
    _install_cache_gen += 1
    _install_cache.clear()


_rpc_retry_at = 0.0


def _load_installation_rpc(q: str, date_from: str, date_to: str, limit: int) -> Optional[dict]:
    """Lấy toàn bộ dữ liệu trong 1 round-trip (xem reception_rpc.sql). None nếu không dùng được."""
    global _rpc_retry_at
    if time.time() < _rpc_retry_at:
        return None

    def _day(value: str, clock: str) -> Optional[str]:
        value = (value or "").strip()
        return f"{value}T{clock}+07:00" if re.match(r"^\d{4}-\d{2}-\d{2}$", value) else None

    try:
        res = supabase_admin.rpc(
            "reception_installations",
            {
                "p_q": q.replace(",", " ").replace("(", " ").replace(")", " ") if q else None,
                "p_from": _day(date_from, "00:00:00"),
                "p_to": _day(date_to, "23:59:59"),
                "p_limit": limit,
            },
        ).execute()
        raw = res.data
        if isinstance(raw, list):
            return raw[0] if raw else None
        return raw if isinstance(raw, dict) else None
    except Exception as e:
        # Chưa tạo hàm hoặc hàm lỗi: dùng cách cũ, 10 phút sau thử lại
        logger.warning(f"Không gọi được reception_installations, dùng truy vấn thường: {e}")
        _rpc_retry_at = time.time() + 600
        return None


@router.get("/installations")
async def list_installation_orders(
    background_tasks: BackgroundTasks,
    query_str: str = "",
    staff_name: str = "",
    staff_role: str = "all",
    date_from: str = "",
    date_to: str = "",
    limit: int = Query(80, ge=1, le=200),
    refresh: bool = Query(False),
    current_user: dict = Depends(get_current_user),
):
    if not await asyncio.to_thread(can_access, "reception", current_user, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền xem quy trình tiếp nhận.")

    q = (query_str or "").strip()

    cache_key = (q, staff_name.strip().lower(), staff_role.strip().lower(), date_from.strip(), date_to.strip(), limit)
    cached = _install_cache.get(cache_key)
    if not refresh and cached and time.time() < cached[0]:
        return {"success": True, "data": cached[1]}
    generation = _install_cache_gen

    def _fetch_separately():
        req = supabase_admin.table("installation_orders").select("*").order("created_at", desc=True).limit(limit)
        if date_from and re.match(r"^\d{4}-\d{2}-\d{2}$", date_from.strip()):
            req = req.gte("created_at", f"{date_from.strip()}T00:00:00+07:00")
        if date_to and re.match(r"^\d{4}-\d{2}-\d{2}$", date_to.strip()):
            req = req.lte("created_at", f"{date_to.strip()}T23:59:59+07:00")
        if q:
            safe_q = q.replace(",", " ").replace("(", " ").replace(")", " ")
            req = req.or_(
                f"customer_name.ilike.%{safe_q}%,phone.ilike.%{safe_q}%,invoice_code.ilike.%{safe_q}%,"
                f"serial_number.ilike.%{safe_q}%,model_hint.ilike.%{safe_q}%,assignee_name.ilike.%{safe_q}%"
            )
        orders = req.execute().data or []
        if not orders:
            return [], [], [], [], []

        w_select_cols = (
            "id, policy_id, customer_name, phone_number, purchase_date, "
            "category, condition, brand_name, model_name, ink_type, serial_number, "
            "initial_counter, current_counter, staff_name, edit_log, updated_by, created_at"
        )

        w_ids = list({str(o["warranty_record_id"]) for o in orders if o.get("warranty_record_id")})
        all_sns_set = set()
        unlinked_phones = set()
        hd_candidates = set()

        for o in orders:
            sns = [s.strip().upper() for s in str(o.get("serial_number") or "").split(",") if s.strip()]
            if sns:
                all_sns_set.update(sns)
            elif not o.get("warranty_record_id"):
                clean_p = _normalize_warranty_phone(o.get("phone"))
                if clean_p and len(clean_p) >= 9:
                    unlinked_phones.add(clean_p)

            raw_hd = re.sub(r"\s+", "", str(o.get("invoice_code") or "").strip().upper())
            if raw_hd:
                hd_candidates.add(raw_hd)
                hd_candidates.add(raw_hd if raw_hd.startswith("HD") else f"HD{raw_hd}")

        def _fetch_w_by_ids():
            if not w_ids:
                return []
            return (
                supabase_admin.table("warranty_records")
                .select(w_select_cols)
                .in_("id", w_ids)
                .execute()
                .data
                or []
            )

        def _fetch_w_by_sns():
            if not all_sns_set:
                return []
            return (
                supabase_admin.table("warranty_records")
                .select(w_select_cols)
                .in_("serial_number", list(all_sns_set))
                .execute()
                .data
                or []
            )

        def _fetch_w_by_phones():
            if not unlinked_phones:
                return []
            return (
                supabase_admin.table("warranty_records")
                .select(w_select_cols)
                .in_("phone_number", list(unlinked_phones))
                .execute()
                .data
                or []
            )

        def _fetch_cham_cong():
            if not hd_candidates:
                return []
            try:
                return (
                    supabase_admin.table("cham_cong")
                    .select("id, username, ten, so_hoa_don, thanh_tien, trang_thai, thoi_gian")
                    .in_("so_hoa_don", list(hd_candidates))
                    .execute()
                    .data
                    or []
                )
            except Exception as cc_err:
                logger.warning(f"Không đọc được trạng thái cham_cong: {cc_err}")
                return []

        # Chạy song song 4 truy vấn phụ thay vì đợi nối tiếp nhau
        futures = [
            _db_pool.submit(fn)
            for fn in (_fetch_w_by_ids, _fetch_w_by_sns, _fetch_w_by_phones, _fetch_cham_cong)
        ]
        rows_by_id, rows_by_sn, rows_by_phone, cc_rows = [f.result() for f in futures]
        return orders, rows_by_id, rows_by_sn, rows_by_phone, cc_rows

    def _run():
        data = _load_installation_rpc(q, date_from, date_to, limit)
        if data is None:
            orders, rows_by_id, rows_by_sn, rows_by_phone, cc_rows = _fetch_separately()
        else:
            orders = data.get("orders") or []
            rows_by_id = data.get("by_id") or []
            rows_by_sn = data.get("by_sn") or []
            rows_by_phone = data.get("by_phone") or []
            cc_rows = data.get("cham_cong") or []
        if not orders:
            return [], []

        w_by_id: Dict[str, dict] = {}
        w_by_sn: Dict[str, dict] = {}
        w_by_phone: Dict[str, List[dict]] = {}

        for wr in rows_by_id + rows_by_sn:
            w_by_id[str(wr["id"])] = wr
            if wr.get("serial_number"):
                w_by_sn[str(wr["serial_number"]).upper()] = wr

        for wr in rows_by_phone:
            p_key = _normalize_warranty_phone(wr.get("phone_number"))
            if p_key:
                w_by_phone.setdefault(p_key, []).append(wr)

        cc_by_hd: Dict[str, dict] = {}
        for row in cc_rows:
            key_hd = str(row.get("so_hoa_don") or "").strip().upper()
            if key_hd:
                cc_by_hd[key_hd] = row

        pending_syncs: List[dict] = []

        for o in orders:
            linked_w = []
            seen_w_ids = set()
            had_link_before = bool(o.get("warranty_record_id"))
            wid = str(o.get("warranty_record_id") or "")
            if wid and wid in w_by_id:
                linked_w.append(w_by_id[wid])
                seen_w_ids.add(wid)

            order_sns = [s.strip().upper() for s in str(o.get("serial_number") or "").split(",") if s.strip()]
            for clean_sn in order_sns:
                wr = w_by_sn.get(clean_sn)
                if wr and str(wr["id"]) not in seen_w_ids:
                    linked_w.append(wr)
                    seen_w_ids.add(str(wr["id"]))

            if not linked_w and not order_sns:
                p_key = _normalize_warranty_phone(o.get("phone"))
                order_date_str = str(o.get("created_at") or "")[:10]
                for wr in w_by_phone.get(p_key, []):
                    p_date = str(wr.get("purchase_date") or "")[:10]
                    if (not order_date_str or not p_date or p_date >= order_date_str) and str(wr["id"]) not in seen_w_ids:
                        linked_w.append(wr)
                        seen_w_ids.add(str(wr["id"]))

            linked_w.sort(key=lambda r: str(r.get("created_at") or ""))
            o["warranty_records"] = linked_w

            if linked_w:
                first_w = linked_w[0]
                is_external = not had_link_before
                o["is_external_warranty"] = is_external
                if not o.get("warranty_record_id"):
                    o["warranty_record_id"] = first_w["id"]
                if not o.get("warranty_created_by"):
                    o["warranty_created_by"] = first_w.get("staff_name") or ""
                if not o.get("warranty_updated_by"):
                    latest_ed = ""
                    for wr in linked_w:
                        latest_ed = (
                            wr.get("updated_by")
                            or _extract_latest_editor_from_log(wr.get("edit_log") or "")
                            or latest_ed
                        )
                    o["warranty_updated_by"] = latest_ed
                logs = [str(wr.get("edit_log") or "").strip() for wr in linked_w if wr.get("edit_log")]
                o["warranty_edit_log"] = "\n".join(logs)

                # Gom danh sách đồng bộ ngược để chạy ngầm sau khi trả response
                if is_external and o.get("id"):
                    merged_sns = ", ".join(
                        dict.fromkeys(
                            order_sns
                            + [
                                str(r.get("serial_number") or "").strip().upper()
                                for r in linked_w
                                if r.get("serial_number")
                            ]
                        )
                    )
                    if merged_sns:
                        o["serial_number"] = merged_sns
                    pending_syncs.append({
                        "id": o["id"],
                        "patch": {
                            "warranty_record_id": first_w["id"],
                            "warranty_created_by": o["warranty_created_by"] or None,
                            "serial_number": merged_sns or o.get("serial_number"),
                        },
                    })

            raw_hd = re.sub(r"\s+", "", str(o.get("invoice_code") or "").strip().upper())
            norm_hd = (raw_hd if raw_hd.startswith("HD") else f"HD{raw_hd}") if raw_hd else ""
            o["cham_cong_record"] = cc_by_hd.get(norm_hd) or cc_by_hd.get(raw_hd) or None

        s_kw = (staff_name or "").strip().lower()
        s_role = (staff_role or "all").strip().lower()
        if s_kw or s_role != "all":
            filtered_orders = []
            for o in orders:
                pools = {
                    "creator": [o.get("warranty_created_by")],
                    "updater": [o.get("warranty_updated_by"), o.get("updated_by")],
                    "assignee": [o.get("assignee_name")],
                    "all": [
                        o.get("warranty_created_by"),
                        o.get("warranty_updated_by"),
                        o.get("updated_by"),
                        o.get("assignee_name"),
                    ],
                }
                vals = [str(v).strip() for v in (pools.get(s_role) or pools["all"]) if v]
                if s_role != "all" and not s_kw and not vals:
                    continue
                if s_kw and not any(s_kw in v.lower() for v in vals):
                    continue
                filtered_orders.append(o)
            return filtered_orders, pending_syncs

        return orders, pending_syncs

    orders_data, pending_syncs = await asyncio.to_thread(_run)

    # Không lưu nếu trong lúc đang đọc đã có thao tác ghi
    if generation == _install_cache_gen:
        if len(_install_cache) >= 50:
            _install_cache.clear()
        _install_cache[cache_key] = (time.time() + _INSTALL_CACHE_TTL, orders_data)

    # Bỏ các đơn đang được đồng bộ dở để nhiều lượt tải không ghi trùng
    now = time.time()
    pending_syncs = [p for p in pending_syncs if now - _syncing_ids.get(p["id"], 0) > 60]
    if pending_syncs:
        _syncing_ids.update({p["id"]: now for p in pending_syncs})
        # Chạy sau khi gửi response nhưng vẫn nằm trong vòng đời request (không bị bỏ rơi)
        background_tasks.add_task(_sync_external_warranties_bg, pending_syncs)

    return {"success": True, "data": orders_data}


_warranty_options_cache = {"data": None, "expires_at": 0.0}


@router.get("/installations/warranty-options")
async def get_installation_warranty_options(
    refresh: bool = Query(False),
    current_user: dict = Depends(get_current_user),
):
    """Lấy danh sách chính sách bảo hành active và danh mục máy in (có cache TTL 10 phút)."""
    def _can_view_options() -> bool:
        return (
            can_access("installation_warranty_create", current_user, True)
            or can_access("installation_warranty_edit", current_user, True)
            or can_access("installation_warranty_delete", current_user, True)
        )

    if not await asyncio.to_thread(_can_view_options):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="⛔ Bạn hoặc phòng ban của bạn không có quyền tạo/sửa/xóa phiếu bảo hành từ đơn KTLĐ!",
        )

    now = time.time()
    if (
        not refresh
        and _warranty_options_cache["data"] is not None
        and now < _warranty_options_cache["expires_at"]
    ):
        return {"success": True, "status": "success", **_warranty_options_cache["data"]}

    def _fetch():
        policies_res = (
            supabase_admin.table("warranty_policy")
            .select(
                "id, policy_name, category, brand_name, condition, "
                "warranty_months, head_warranty_months, cartridge_warranty_months, "
                "page_limit_body, page_limit_head, no_page_limit, "
                "meter_limit_body, meter_limit_head, no_meter_limit, is_active"
            )
            .eq("is_active", True)
            .order("created_at", desc=True)
            .execute()
        )
        policies = policies_res.data or []

        printers = []
        for tbl in ("list_printer", "printer_models", "printers"):
            try:
                p_res = supabase_admin.table(tbl).select("brand_name, model_code, category").execute()
                if p_res.data:
                    printers = p_res.data
                    break
            except Exception:
                continue

        if not printers:
            rec_res = (
                supabase_admin.table("warranty_records")
                .select("brand_name, model_name, category")
                .limit(500)
                .execute()
            )
            seen = set()
            for r in (rec_res.data or []):
                b = str(r.get("brand_name") or "").strip().upper()
                m = re.sub(r"\s*-\s*Đầu phun mới\s*$", "", str(r.get("model_name") or "").strip(), flags=re.I)
                c = str(r.get("category") or "In phun").strip()
                key = f"{b}|{m}".lower()
                if b and m and key not in seen:
                    seen.add(key)
                    printers.append({"brand_name": b, "model_code": m, "category": c})

        return {"policies": policies, "printers": printers}

    data = await asyncio.to_thread(_fetch)
    _warranty_options_cache["data"] = data
    _warranty_options_cache["expires_at"] = now + 600
    return {"success": True, "status": "success", **data}


@router.put("/installations/{install_id}")
async def update_installation_order(
    install_id: str,
    body: InstallationNormalizePayload,
    current_user: dict = Depends(get_current_user),
):
    if not await asyncio.to_thread(can_access, "installation_warranty_edit", current_user, True):
        raise HTTPException(status_code=403, detail="Bạn không thuộc phòng ban được phép sửa đơn KTLD!")

    clean_name = (body.customer_name or "").strip()
    if not clean_name:
        raise HTTPException(status_code=400, detail="Tên khách hàng không được để trống")

    clean_phone = re.sub(r"\D", "", body.phone or "")
    if clean_phone.startswith("84") and len(clean_phone) >= 11:
        clean_phone = "0" + clean_phone[2:]

    now_utc = datetime.now(timezone.utc).isoformat()
    actor_name = _get_actor_name(current_user)

    update_data = {
        "customer_name": clean_name,
        "phone": clean_phone or None,
        "address": (body.address or "").strip() or None,
        "model_hint": (body.model_hint or "").strip().upper() or None,
        "serial_number": (body.serial_number or "").strip().upper() or None,
        "note": (body.note or "").strip() or None,
        "updated_by": actor_name or None,
        "updated_by_at": now_utc,
        "updated_at": now_utc,
    }

    try:
        res = await asyncio.to_thread(
            lambda: _safe_table_update(supabase, "installation_orders", update_data, "id", install_id)
        )
    finally:
        _invalidate_installations()
    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy đơn lắp đặt")
    return {"success": True, "data": res.data[0]}


@router.get("/installations/{order_id}/warranties")
async def get_installation_warranties(
    order_id: str,
    user: dict = Depends(get_current_user),
):
    """Lấy toàn bộ phiếu bảo hành đã tạo từ đơn KTLĐ để xem/chỉnh sửa."""
    def _can_view_warranties() -> bool:
        return (
            can_access("installation_warranty_create", user, True)
            or can_access("installation_warranty_edit", user, True)
            or can_access("installation_warranty_delete", user, True)
        )

    if not await asyncio.to_thread(_can_view_warranties):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="⛔ Bạn hoặc phòng ban của bạn không có quyền xem/sửa phiếu bảo hành từ đơn KTLĐ!",
        )

    def _fetch():
        order_res = (
            supabase_admin.table("installation_orders")
            .select("*")
            .eq("id", order_id)
            .limit(1)
            .execute()
        )
        if not order_res.data:
            return None, []
        order = order_res.data[0]
        records = _fetch_order_warranty_records(order)
        return order, records

    order, records = await asyncio.to_thread(_fetch)
    if not order:
        raise HTTPException(status_code=404, detail="Không tìm thấy đơn lắp đặt")

    return {"success": True, "order": order, "records": records}


@router.post("/installations/{order_id}/create-warranties")
async def create_installation_warranties(
    order_id: str,
    request: Request,
    user: dict = Depends(get_current_user),
):
    """Tạo 1 hoặc nhiều phiếu bảo hành vào bảng warranty_records từ đơn Kỹ Thuật Lắp Đặt."""
    allowed = await asyncio.to_thread(
        can_access, "installation_warranty_create", user, True
    )
    if not allowed:
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={
                "success": False,
                "status": "error",
                "message": "⛔ Bạn hoặc phòng ban của bạn không có quyền cấp phiếu bảo hành từ đơn KTLĐ!",
            },
        )

    body = await request.json()
    customer_name = str(body.get("customer_name") or "").strip().title()
    phone_number = _normalize_warranty_phone(body.get("phone_number"))
    purchase_date = str(body.get("purchase_date") or "").strip() or datetime.now().strftime("%Y-%m-%d")
    items = body.get("items") or []

    if not customer_name:
        return JSONResponse(status_code=400, content={"status": "error", "message": "Vui lòng nhập tên khách hàng!"})
    if not phone_number or not phone_number.isdigit() or not (9 <= len(phone_number) <= 11):
        return JSONResponse(status_code=400, content={"status": "error", "message": "Số điện thoại phải gồm 9 - 11 chữ số!"})
    if not items:
        return JSONResponse(status_code=400, content={"status": "error", "message": "Chưa có thiết bị nào để tạo phiếu bảo hành!"})

    input_sns = [str(it.get("serial_number") or "").strip().upper() for it in items]
    if any(not sn for sn in input_sns):
        return JSONResponse(status_code=400, content={"status": "error", "message": "Số Serial (S/N) không được để trống!"})
    if len(input_sns) != len(set(input_sns)):
        return JSONResponse(status_code=400, content={"status": "error", "message": "Có số Serial bị trùng lặp trong cùng đơn!"})

    staff_display = _get_actor_name(user) or "Kỹ thuật"

    def _execute():
        f_order = _db_pool.submit(
            lambda: supabase_admin.table("installation_orders").select("*").eq("id", order_id).limit(1).execute().data
        )
        f_exist = _db_pool.submit(
            lambda: supabase_admin.table("warranty_records").select("*").in_("serial_number", input_sns).execute().data
        )
        # Luôn đọc gói BH mới nhất (không dùng cache) vì thời hạn BH được ghi cố định vào phiếu
        f_pol = _db_pool.submit(
            lambda: supabase_admin.table("warranty_policy").select("*").eq("is_active", True).execute().data
        )

        order_rows = f_order.result() or []
        exist_rows = f_exist.result() or []
        policy_rows = f_pol.result() or []

        if not order_rows:
            return {"error": (404, "Không tìm thấy đơn lắp đặt!")}
        order = order_rows[0]

        if exist_rows:
            first_exist = exist_rows[0]
            creator_name = first_exist.get("staff_name") or "KTV khác"
            _safe_table_update(
                supabase_admin,
                "installation_orders",
                {
                    "warranty_record_id": first_exist["id"],
                    "warranty_created_by": creator_name,
                    "serial_number": ", ".join(r["serial_number"] for r in exist_rows),
                },
                "id",
                order_id,
            )
            return {
                "already_exists": True,
                "records": exist_rows,
                "created_by": creator_name,
                "message": f"Serial đã được tạo phiếu BH trước đó bởi {creator_name}!",
            }

        policy_map = {str(p["id"]): p for p in policy_rows if p.get("id")}

        now_dt = datetime.now()
        now_utc_iso = datetime.now(timezone.utc).isoformat()
        now_str = now_dt.strftime("%H:%M %d/%m/%Y")
        invoice_ref = f" | ĐH: {order.get('invoice_code')}" if order.get("invoice_code") else ""

        records_to_insert = []
        for idx, it in enumerate(items, start=1):
            sn = str(it.get("serial_number") or "").strip().upper()
            brand = str(it.get("brand_name") or "").strip().upper()
            model = str(it.get("model_name") or "").strip()
            category = str(it.get("category") or "In phun").strip()
            condition = _validate_warranty_condition(it.get("condition"))
            ink_type = str(it.get("ink_type") or "").strip()
            policy_id = str(it.get("policy_id") or "").strip()

            if not brand or not model:
                return {"error": (400, f"Máy #{idx} ({sn}): Vui lòng nhập đầy đủ Hãng và Model!")}
            if not ink_type:
                return {"error": (400, f"Máy #{idx} ({sn}): Vui lòng chọn Loại mực!")}
            if not policy_id or policy_id not in policy_map:
                return {"error": (400, f"Máy #{idx} ({sn}): Vui lòng chọn Gói bảo hành hợp lệ!")}

            if condition == "Đã qua sử dụng" and it.get("new_head") and "đầu phun mới" not in model.lower():
                model = f"{model} - Đầu phun mới"
            elif condition == "Máy mới":
                model = re.sub(r"\s*-\s*Đầu phun mới\s*$", "", model, flags=re.I).strip()

            try:
                init_counter = max(0, int(it.get("initial_counter") or 0))
            except (ValueError, TypeError):
                init_counter = 0

            p_info = policy_map[policy_id]
            p_name = p_info.get("policy_name", "N/A")

            w_months = int(p_info.get("warranty_months") or 0)
            h_months = int(p_info.get("head_warranty_months") or 0) if category != "In Laser" else 0
            c_months = int(p_info.get("cartridge_warranty_months") or 0) if category == "In Laser" else 0
            p_body = int(p_info.get("page_limit_body") or 0)
            p_head = int(p_info.get("page_limit_head") or 0)
            m_body = int(p_info.get("meter_limit_body") or 0)
            m_head = int(p_info.get("meter_limit_head") or 0)
            is_no_meter_limit = bool(p_info.get("no_meter_limit", False))
            is_no_limit = bool(p_info.get("no_page_limit", False))

            log_entry = (
                f"• [{now_str}] {staff_display}: KHỞI TẠO (Gói: {p_name}) | "
                f"Máy: {brand} {model} ({ink_type}) | S/N: {sn}{invoice_ref}"
            )

            records_to_insert.append({
                "policy_id": policy_id,
                "customer_name": customer_name,
                "phone_number": phone_number,
                "purchase_date": purchase_date,
                "category": category,
                "condition": condition,
                "brand_name": brand,
                "model_name": model,
                "ink_type": ink_type,
                "serial_number": sn,
                "warranty_months": w_months,
                "head_warranty_months": h_months,
                "cartridge_warranty_months": c_months,
                "initial_counter": init_counter,
                "current_counter": init_counter,
                "page_limit_body": p_body,
                "meter_limit_body": m_body,
                "page_limit_head": p_head,
                "meter_limit_head": m_head,
                "no_page_limit": is_no_limit,
                "no_meter_limit": is_no_meter_limit,
                "staff_name": staff_display,
                "edit_log": log_entry,
                "pages_updated_at": now_dt.isoformat(),
            })

        ins_res = supabase_admin.table("warranty_records").insert(records_to_insert).execute()
        created_rows = ins_res.data or []
        if not created_rows:
            return {"error": (500, "Không thể ghi phiếu bảo hành vào Supabase!")}

        first_id = created_rows[0].get("id")
        all_sns_str = ", ".join(r["serial_number"] for r in created_rows)

        _safe_table_update(
            supabase_admin,
            "installation_orders",
            {
                "customer_name": customer_name,
                "phone": phone_number,
                "serial_number": all_sns_str,
                "warranty_record_id": first_id,
                "warranty_created_by": staff_display,
                "warranty_created_at": now_utc_iso,
                "updated_at": now_utc_iso,
            },
            "id",
            order_id,
        )

        return {"created": created_rows, "created_by": staff_display}

    try:
        result = await asyncio.to_thread(_execute)
    finally:
        _invalidate_installations()
    if "error" in result:
        code, msg = result["error"]
        return JSONResponse(status_code=code, content={"status": "error", "message": msg})

    created_or_updated = result.get("created") or result.get("records") or []
    sold_serials = [r.get("serial_number") for r in created_or_updated if r.get("serial_number")]
    if sold_serials:
        await mark_refurbished_machines_sold_by_serial(
            serial_numbers=sold_serials,
            sold_source="warranty",
            sold_ref_id=order_id,
            actor_name=result.get("created_by") or result.get("updated_by") or "Hệ thống",
        )

    if result.get("already_exists"):
        return {
            "success": True,
            "status": "success",
            "already_exists": True,
            "message": result["message"],
            "records": result["records"],
            "warranty_created_by": result["created_by"],
        }

    return {
        "success": True,
        "status": "success",
        "message": f"Đã tạo thành công {len(result['created'])} phiếu bảo hành!",
        "records": result["created"],
        "warranty_created_by": result["created_by"],
    }


@router.put("/installations/{order_id}/warranties")
async def update_installation_warranties(
    order_id: str,
    request: Request,
    user: dict = Depends(get_current_user),
):
    """Chỉnh sửa lại phiếu bảo hành đã tạo từ đơn KTLĐ (hỗ trợ sửa nhiều máy & bổ sung máy)."""
    allowed = await asyncio.to_thread(
        can_access, "installation_warranty_edit", user, True
    )
    if not allowed:
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={
                "success": False,
                "status": "error",
                "message": "⛔ Bạn hoặc phòng ban của bạn không có quyền chỉnh sửa phiếu bảo hành từ đơn KTLĐ!",
            },
        )

    body = await request.json()
    customer_name = str(body.get("customer_name") or "").strip().title()
    phone_number = _normalize_warranty_phone(body.get("phone_number"))
    purchase_date = str(body.get("purchase_date") or "").strip() or datetime.now().strftime("%Y-%m-%d")
    items = body.get("items") or []

    if not customer_name:
        return JSONResponse(status_code=400, content={"status": "error", "message": "Vui lòng nhập tên khách hàng!"})
    if not phone_number or not phone_number.isdigit() or not (9 <= len(phone_number) <= 11):
        return JSONResponse(status_code=400, content={"status": "error", "message": "Số điện thoại phải gồm 9 - 11 chữ số!"})
    if not items:
        return JSONResponse(status_code=400, content={"status": "error", "message": "Phải có ít nhất 1 thiết bị bảo hành!"})

    input_sns = [str(it.get("serial_number") or "").strip().upper() for it in items]
    if any(not sn for sn in input_sns):
        return JSONResponse(status_code=400, content={"status": "error", "message": "Số Serial (S/N) không được để trống!"})
    if len(input_sns) != len(set(input_sns)):
        return JSONResponse(status_code=400, content={"status": "error", "message": "Có số Serial bị trùng lặp trong cùng đơn!"})

    editor_display = _get_actor_name(user) or "Kỹ thuật"

    def _execute():
        order_res = (
            supabase_admin.table("installation_orders")
            .select("*")
            .eq("id", order_id)
            .limit(1)
            .execute()
        )
        if not order_res.data:
            return {"error": (404, "Không tìm thấy đơn lắp đặt!")}
        order = order_res.data[0]

        f_exist_sn = _db_pool.submit(
            lambda: supabase_admin.table("warranty_records")
            .select("id, serial_number")
            .in_("serial_number", input_sns)
            .execute()
        )
        f_pol = _db_pool.submit(
            lambda: supabase_admin.table("warranty_policy").select("*").execute()
        )
        existing_records = _fetch_order_warranty_records(order)
        existing_by_id = {str(r["id"]): r for r in existing_records}
        owned_ids = set(existing_by_id.keys())
        exist_sn_res = f_exist_sn.result()

        conflict_sns = [
            r["serial_number"]
            for r in (exist_sn_res.data or [])
            if str(r.get("id")) not in owned_ids
        ]
        if conflict_sns:
            return {
                "error": (
                    400,
                    f"Số Serial đã tồn tại ở phiếu bảo hành khác: {', '.join(conflict_sns)}",
                )
            }

        pol_res = f_pol.result()
        policy_map = {str(p["id"]): p for p in (pol_res.data or []) if p.get("id")}

        now_dt = datetime.now()
        now_utc_iso = datetime.now(timezone.utc).isoformat()
        now_str = now_dt.strftime("%H:%M %d/%m/%Y")
        invoice_ref = f" | ĐH: {order.get('invoice_code')}" if order.get("invoice_code") else ""

        final_rows = []
        for idx, it in enumerate(items, start=1):
            rec_id = str(it.get("id") or "").strip()
            sn = str(it.get("serial_number") or "").strip().upper()
            brand = str(it.get("brand_name") or "").strip().upper()
            model = str(it.get("model_name") or "").strip()
            category = str(it.get("category") or "In phun").strip()
            condition = _validate_warranty_condition(it.get("condition"))
            ink_type = str(it.get("ink_type") or "").strip()
            policy_id = str(it.get("policy_id") or "").strip()

            if not brand or not model:
                return {"error": (400, f"Máy #{idx} ({sn}): Vui lòng nhập đầy đủ Hãng và Model!")}
            if not ink_type:
                return {"error": (400, f"Máy #{idx} ({sn}): Vui lòng chọn Loại mực!")}
            if not policy_id or policy_id not in policy_map:
                return {"error": (400, f"Máy #{idx} ({sn}): Vui lòng chọn Gói bảo hành hợp lệ!")}

            if condition == "Đã qua sử dụng" and it.get("new_head") and "đầu phun mới" not in model.lower():
                model = f"{model} - Đầu phun mới"
            elif condition == "Máy mới":
                model = re.sub(r"\s*-\s*Đầu phun mới\s*$", "", model, flags=re.I).strip()

            try:
                init_counter = max(0, int(it.get("initial_counter") or 0))
            except (ValueError, TypeError):
                init_counter = 0

            p_info = policy_map[policy_id]
            p_name = p_info.get("policy_name", "N/A")
            w_months = int(p_info.get("warranty_months") or 0)
            h_months = int(p_info.get("head_warranty_months") or 0) if category != "In Laser" else 0
            c_months = int(p_info.get("cartridge_warranty_months") or 0) if category == "In Laser" else 0
            p_body = int(p_info.get("page_limit_body") or 0)
            p_head = int(p_info.get("page_limit_head") or 0)
            is_no_limit = bool(p_info.get("no_page_limit", False))

            if rec_id and rec_id in existing_by_id:
                old_rec = existing_by_id[rec_id]
                diffs = []
                if (old_rec.get("customer_name") or "") != customer_name:
                    diffs.append(f"KH: {old_rec.get('customer_name')} → {customer_name}")
                if (old_rec.get("phone_number") or "") != phone_number:
                    diffs.append(f"SĐT: {old_rec.get('phone_number')} → {phone_number}")
                if str(old_rec.get("purchase_date") or "")[:10] != purchase_date:
                    diffs.append(f"Ngày BH: {str(old_rec.get('purchase_date') or '')[:10]} → {purchase_date}")
                if (old_rec.get("serial_number") or "").upper() != sn:
                    diffs.append(f"S/N: {old_rec.get('serial_number')} → {sn}")
                if (old_rec.get("brand_name") or "").upper() != brand or (old_rec.get("model_name") or "") != model:
                    diffs.append(f"Máy: {old_rec.get('brand_name')} {old_rec.get('model_name')} → {brand} {model}")
                if (old_rec.get("ink_type") or "") != ink_type:
                    diffs.append(f"Mực: {old_rec.get('ink_type')} → {ink_type}")
                if str(old_rec.get("policy_id") or "") != policy_id:
                    diffs.append(f"Gói BH: {p_name}")

                diff_text = "; ".join(diffs) if diffs else "Cập nhật thông tin phiếu"
                old_log = str(old_rec.get("edit_log") or "").strip()
                new_log_line = f"• [{now_str}] {editor_display}: SỬA PHIẾU BH ({diff_text})"
                combined_log = f"{old_log}\n{new_log_line}".strip()

                old_init = int(old_rec.get("initial_counter") or 0)
                old_curr = int(old_rec.get("current_counter") or 0)
                next_curr = init_counter if old_curr == old_init else max(old_curr, init_counter)

                upd_payload = {
                    "policy_id": policy_id,
                    "customer_name": customer_name,
                    "phone_number": phone_number,
                    "purchase_date": purchase_date,
                    "category": category,
                    "condition": condition,
                    "brand_name": brand,
                    "model_name": model,
                    "ink_type": ink_type,
                    "serial_number": sn,
                    "warranty_months": w_months,
                    "head_warranty_months": h_months,
                    "cartridge_warranty_months": c_months,
                    "initial_counter": init_counter,
                    "current_counter": next_curr,
                    "page_limit_body": p_body,
                    "page_limit_head": p_head,
                    "no_page_limit": is_no_limit,
                    "updated_by": editor_display,
                    "edit_log": combined_log,
                }
                upd_res = _safe_table_update(supabase_admin, "warranty_records", upd_payload, "id", rec_id)
                if upd_res.data:
                    final_rows.append(upd_res.data[0])
            else:
                log_entry = (
                    f"• [{now_str}] {editor_display}: BỔ SUNG MÁY BH (Gói: {p_name}) | "
                    f"Máy: {brand} {model} ({ink_type}) | S/N: {sn}{invoice_ref}"
                )
                ins_payload = {
                    "policy_id": policy_id,
                    "customer_name": customer_name,
                    "phone_number": phone_number,
                    "purchase_date": purchase_date,
                    "category": category,
                    "condition": condition,
                    "brand_name": brand,
                    "model_name": model,
                    "ink_type": ink_type,
                    "serial_number": sn,
                    "warranty_months": w_months,
                    "head_warranty_months": h_months,
                    "cartridge_warranty_months": c_months,
                    "initial_counter": init_counter,
                    "current_counter": init_counter,
                    "page_limit_body": p_body,
                    "page_limit_head": p_head,
                    "no_page_limit": is_no_limit,
                    "staff_name": editor_display,
                    "updated_by": editor_display,
                    "edit_log": log_entry,
                    "pages_updated_at": now_dt.isoformat(),
                }
                ins_res = _safe_table_insert(supabase_admin, "warranty_records", ins_payload)
                if ins_res.data:
                    final_rows.append(ins_res.data[0])

        first_id = final_rows[0].get("id") if final_rows else order.get("warranty_record_id")
        all_sns_str = ", ".join(r["serial_number"] for r in final_rows)
        all_logs = "\n".join(str(r.get("edit_log") or "").strip() for r in final_rows if r.get("edit_log"))

        _safe_table_update(
            supabase_admin,
            "installation_orders",
            {
                "customer_name": customer_name,
                "phone": phone_number,
                "serial_number": all_sns_str,
                "warranty_record_id": first_id,
                "warranty_updated_by": editor_display,
                "warranty_updated_at": now_utc_iso,
                "updated_at": now_utc_iso,
            },
            "id",
            order_id,
        )

        return {
            "records": final_rows,
            "updated_by": editor_display,
            "edit_log": all_logs,
        }

    try:
        result = await asyncio.to_thread(_execute)
    finally:
        _invalidate_installations()
    if "error" in result:
        code, msg = result["error"]
        return JSONResponse(status_code=code, content={"status": "error", "message": msg})
    created_or_updated = result.get("created") or result.get("records") or []
    sold_serials = [r.get("serial_number") for r in created_or_updated if r.get("serial_number")]
    if sold_serials:
        await mark_refurbished_machines_sold_by_serial(
            serial_numbers=sold_serials,
            sold_source="warranty",
            sold_ref_id=order_id,
            actor_name=result.get("created_by") or result.get("updated_by") or "Hệ thống",
        )
    return {
        "success": True,
        "status": "success",
        "message": f"Đã cập nhật thành công {len(result['records'])} phiếu bảo hành!",
        "records": result["records"],
        "warranty_updated_by": result["updated_by"],
        "warranty_edit_log": result["edit_log"],
    }


@router.delete("/installations/{order_id}/warranties/{warranty_id}")
async def delete_installation_warranty_record(
    order_id: str,
    warranty_id: str,
    user: dict = Depends(get_current_user),
):
    allowed = await asyncio.to_thread(
        can_access, "installation_warranty_delete", user, True
    )
    if not allowed:
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"status": "error", "message": "⛔ Bạn không có quyền xóa phiếu bảo hành KTLĐ!"},
        )

    def _delete_warranty():
        order_res = (
            supabase_admin.table("installation_orders")
            .select("*")
            .eq("id", order_id)
            .limit(1)
            .execute()
        )
        if not order_res.data:
            return {"error": (404, "Không tìm thấy đơn lắp đặt!")}
        order = order_res.data[0]

        records = _fetch_order_warranty_records(order)
        target = next((r for r in records if str(r.get("id")) == str(warranty_id)), None)
        if not target:
            return {"error": (404, "Phiếu bảo hành không thuộc đơn lắp đặt này!")}

        supabase_admin.table("warranty_records").delete().eq("id", warranty_id).execute()

        remaining = [r for r in records if str(r.get("id")) != str(warranty_id)]
        now_utc_iso = datetime.now(timezone.utc).isoformat()
        order_patch = {
            "warranty_record_id": remaining[0]["id"] if remaining else None,
            "serial_number": ", ".join(r["serial_number"] for r in remaining) if remaining else None,
            "updated_by": _get_actor_name(user) or None,
            "updated_at": now_utc_iso,
        }
        if not remaining:
            order_patch["warranty_created_by"] = None
            order_patch["warranty_created_at"] = None

        _safe_table_update(
            supabase_admin,
            "installation_orders",
            order_patch,
            "id",
            order_id,
        )
        return {"deleted_sn": target.get("serial_number"), "remaining": remaining}

    try:
        result = await asyncio.to_thread(_delete_warranty)
    finally:
        _invalidate_installations()
    if "error" in result:
        code, msg = result["error"]
        return JSONResponse(status_code=code, content={"status": "error", "message": msg})

    return {
        "success": True,
        "status": "success",
        "message": f"Đã xóa phiếu bảo hành S/N: {result['deleted_sn']}",
        "records": result["remaining"],
    }


@router.delete("/installations/{order_id}")
async def delete_installation_order(order_id: str, user: dict = Depends(get_current_user)):
    # This action belongs to the KTLD installation flow, not reception ticket
    # deletion. Reuse the configured KTLD delete permission and enforce its dept.
    allowed = await asyncio.to_thread(can_access, "installation_warranty_delete", user, True)
    if not allowed:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Bạn không có quyền xóa đơn lắp đặt theo phân quyền hệ thống!",
        )

    def _delete_tx():
        res = (
            supabase_admin.table("installation_orders")
            .select("id, status, warranty_record_id, invoice_code, base_job_id, customer_name, serial_number, assignee_name")
            .eq("id", order_id)
            .limit(1)
            .execute()
        )
        if not res.data:
            return {"error": (404, "Không tìm thấy đơn kỹ thuật lắp đặt!")}

        order = res.data[0]
        st = str(order.get("status") or "pending").strip().lower()
        code_label = order.get("invoice_code") or f"#{order.get('base_job_id')}"

        # 2. Chặn xóa nếu đơn đã hoàn thành, thất bại hoặc đã tạo phiếu bảo hành
        if st == "completed":
            return {"error": (400, "Đơn đã hoàn thành, không được phép xóa!")}
        if st not in ("pending", "processing"):
            return {
                "error": (
                    400,
                    "Chỉ được phép xóa đơn đang ở trạng thái Thông tin đơn hoặc Xử lý đơn!",
                )
            }
        if order.get("warranty_record_id") or _fetch_order_warranty_records(order):
            return {"error": (400, "Đơn này đã tạo phiếu bảo hành, không được phép xóa!")}

        # Members with the configured installation delete permission can remove Base-synced information-stage
        # orders regardless of their own process-management department.

        # 3. Thực hiện xóa đơn khỏi bảng installation_orders
        supabase_admin.table("installation_orders").delete().eq("id", order_id).execute()
        return {"code_label": code_label}

    try:
        result = await asyncio.to_thread(_delete_tx)
    finally:
        _invalidate_installations()
    if "error" in result:
        code, msg = result["error"]
        raise HTTPException(status_code=code, detail=msg)

    return {
        "success": True,
        "message": f"Đã xóa đơn lắp đặt [{result['code_label']}]!",
    }

#==== CÁC PHẦN DÀNH CHO NÚT CHẤM CÔNG ===== #

def _is_ghld_order(order: dict) -> bool:
    """Kiểm tra tiêu đề/mã/ghi chú đơn có chứa từ khóa GHLĐ / Giao hàng lắp đặt / Lắp đặt."""
    raw_blob = " ".join(
        str(order.get(k) or "")
        for k in ("task_name", "title", "job_title", "job_name", "invoice_code", "note")
    )
    norm = _to_ascii_sms(raw_blob).lower()
    norm = re.sub(r"[^a-z0-9\s]", " ", norm)
    norm = re.sub(r"\s+", " ", norm).strip()
    return any(kw in norm for kw in INSTALLATION_KEYWORDS)

_cham_cong_cfg_cache = {"data": None, "expires_at": 0.0}

def _get_cham_cong_config(force_refresh: bool = False) -> dict:
    now = time.time()
    if (
        not force_refresh
        and _cham_cong_cfg_cache["data"] is not None
        and now < _cham_cong_cfg_cache["expires_at"]
    ):
        return _cham_cong_cfg_cache["data"].copy()

    cfg = CHAM_CONG_DEFAULT_CFG.copy()
    try:
        res = supabase_admin.table("config_cham_cong").select("*").execute()
        data = res.data or []
        if data:
            first = data[0]
            if "key_name" in first and "value_num" in first:
                for item in data:
                    k, v = item.get("key_name"), item.get("value_num")
                    if k and v is not None:
                        try:
                            cfg[k] = float(v)
                        except (ValueError, TypeError):
                            cfg[k] = v
            else:
                for k, v in first.items():
                    if k != "id" and v is not None:
                        try:
                            cfg[k] = float(v)
                        except (ValueError, TypeError):
                            cfg[k] = v
    except Exception as e:
        logger.warning(f"Dùng cấu hình chấm công mặc định: {e}")

    _cham_cong_cfg_cache["data"] = cfg.copy()
    _cham_cong_cfg_cache["expires_at"] = now + 300
    return cfg


def _calc_cham_cong_cost(
    quang_duong: float,
    so_may_lon: int,
    so_may_nho: int,
    so_may_ep: int,
    so_nguoi_di_cung: int,
    so_ngay_an: int,
    so_dem_ks: int,
    is_di_tinh: bool,
    is_ngoai_gio: bool,
    gia_thuong_luong: float,
    phu_phi_phat_sinh: float,
    cfg: dict,
) -> dict:
    device_cost = 0.0
    distance_cost = 0.0
    tho_phu_cost = 0.0
    di_tinh_cost = 0.0

    if is_di_tinh:
        base_self = (
            cfg.get("phu_cap_di_tinh", 500000)
            + so_ngay_an * cfg.get("phu_cap_ngay_an", 200000)
            + so_dem_ks * cfg.get("phu_cap_dem_ks", 350000)
        )
        di_tinh_cost = float(base_self + so_nguoi_di_cung * base_self)
        tong_chinh = di_tinh_cost
    else:
        if quang_duong <= 0:
            don_gia_km = 0
        elif quang_duong <= 20:
            don_gia_km = cfg.get("moc_km_1", 30000)
        elif quang_duong <= 30:
            don_gia_km = cfg.get("moc_km_2", 50000)
        elif quang_duong <= 40:
            don_gia_km = cfg.get("moc_km_3", 70000)
        elif quang_duong <= 50:
            don_gia_km = cfg.get("moc_km_4", 80000)
        else:
            don_gia_km = cfg.get("moc_km_4", 80000) + (quang_duong - 50) * cfg.get("phi_vuot_50km", 5000)

        tong_may = so_may_lon + so_may_nho + so_may_ep
        he_so_km = max(1, so_may_nho) if tong_may > 0 else 0
        distance_cost = float(he_so_km * don_gia_km)
        device_cost = float(
            so_may_lon * cfg.get("price_may_lon", 80000)
            + so_may_ep * cfg.get("price_may_ep", 50000)
        )
        tho_phu_cost = float(so_nguoi_di_cung * cfg.get("phu_cap_tho_phu", 80000))
        tong_chinh = distance_cost + device_cost + tho_phu_cost

    tien_ngoai_gio = (
        float(gia_thuong_luong) if gia_thuong_luong > 0 else float(cfg.get("phu_cap_ngoai_gio", 200000))
    ) if is_ngoai_gio else 0.0
    phu_phi = float(phu_phi_phat_sinh)

    return {
        "device_cost": device_cost,
        "distance_cost": distance_cost,
        "tho_phu_cost": tho_phu_cost,
        "di_tinh_cost": di_tinh_cost,
        "tien_ngoai_gio": tien_ngoai_gio,
        "phu_phi_phat_sinh": phu_phi,
        "tong_tien": float(tong_chinh + tien_ngoai_gio + phu_phi),
    }


# Cạnh dài tối đa của ảnh chứng từ lưu lên Storage (tăng lên nếu cần giữ độ phân giải cao hơn)
MAX_IMAGE_SIDE = 2560


def _upload_cham_cong_image(file_bytes: bytes, filename: str) -> Optional[str]:
    try:
        if Image is not None and ImageOps is not None:
            import io
            img = Image.open(io.BytesIO(file_bytes))
            if img.mode not in ("RGB", "L"):
                img = img.convert("RGB")
            # Thu nhỏ trước khi xoay: với JPEG, Pillow giải mã thẳng ở cỡ nhỏ nên nhanh hơn nhiều
            img.thumbnail((MAX_IMAGE_SIDE, MAX_IMAGE_SIDE))
            img = ImageOps.exif_transpose(img)
            if img.mode != "RGB":
                img = img.convert("RGB")
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=85)
            file_bytes = buf.getvalue()

        time_prefix = datetime.now(VN_TZ).strftime("%Y%m%d_%H%M%S")
        clean_name = re.sub(r"[^\w\.-]", "_", filename or "img").strip("_")
        storage_path = f"{time_prefix}_{uuid4().hex[:6]}_{clean_name}.jpg"

        supabase_admin.storage.from_("AnhChamCong").upload(
            path=storage_path,
            file=file_bytes,
            file_options={"content-type": "image/jpeg"},
        )
        return supabase_admin.storage.from_("AnhChamCong").get_public_url(storage_path)
    except Exception as e:
        logger.error(f"Lỗi upload ảnh AnhChamCong: {e}")
        return None


@router.post("/installations/{order_id}/cham-cong")
async def create_installation_cham_cong(
    order_id: str,
    user: dict = Depends(get_current_user),
    so_hoa_don: str = Form(...),
    noi_dung: str = Form(...),
    quang_duong: float = Form(0.0),
    combo_may_lon: int = Form(0),
    combo_may_nho: int = Form(0),
    combo_may_ep: int = Form(0),
    so_ngay_an: int = Form(0),
    so_dem_ks: int = Form(0),
    so_nguoi_di_cung: int = Form(0),
    phu_phi_phat_sinh: float = Form(0.0),
    gia_thuong_luong: float = Form(0.0),
    is_di_tinh: bool = Form(False),
    is_ngoai_gio: bool = Form(False),
    is_hotro_khac: bool = Form(False),
    files: List[UploadFile] = File(default=[]),
    selected_image_urls: Optional[str] = Form(default="[]"),
):
    """Tạo phiếu chấm công lắp đặt (bảng cham_cong) trực tiếp từ đơn GHLĐ trong modal bảo hành."""
    role = str(user.get("role") or "").strip().lower().replace("_", " ")
    is_system_admin = role == "system admin"

    def _can_cc() -> bool:
        return bool(
            is_system_admin
            or can_access("installation_cham_cong", user, True)
            or can_access("danh_sach_cham_cong", user, True)
        )
    if not await asyncio.to_thread(_can_cc):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Chỉ KTV Lắp đặt (KTLĐ) mới được tạo đơn chấm công!"},
        )

    clean_hd_raw = re.sub(r"\s+", "", (so_hoa_don or "").strip().upper()).lstrip("#")
    if len(clean_hd_raw) < 3:
        return JSONResponse(status_code=400, content={"success": False, "message": "Số hóa đơn phải từ 3 ký tự trở lên!"})
    final_hd = clean_hd_raw if clean_hd_raw.startswith("HD") else f"HD{clean_hd_raw}"

    clean_noi_dung = (noi_dung or "").strip()
    if len(clean_noi_dung) < 8:
        return JSONResponse(status_code=400, content={"success": False, "message": "Địa chỉ / Nội dung công việc tối thiểu 8 ký tự!"})

    if not is_di_tinh and (combo_may_lon + combo_may_nho + combo_may_ep) <= 0:
        return JSONResponse(status_code=400, content={"success": False, "message": "Vui lòng chọn ít nhất 1 thiết bị lắp đặt!"})

    if is_hotro_khac and so_nguoi_di_cung <= 0:
        return JSONResponse(status_code=400, content={"success": False, "message": "Vui lòng nhập số lượng thợ phụ!"})

    # Parse danh sách URL ảnh đã chọn sẵn từ payload Base
    parsed_selected_urls: List[str] = []
    try:
        raw_sel = json.loads(selected_image_urls or "[]")
        if isinstance(raw_sel, list):
            for u in raw_sel:
                clean_u = str(u or "").strip()
                if clean_u.startswith(("http://", "https://")) and clean_u not in parsed_selected_urls:
                    parsed_selected_urls.append(clean_u)
    except Exception:
        parsed_selected_urls = []

    has_uploaded_files = bool(files and any(f and f.filename for f in files))
    if not parsed_selected_urls and not has_uploaded_files:
        return JSONResponse(
            status_code=400,
            content={"success": False, "message": "Vui lòng chọn hoặc tải ít nhất 1 ảnh hóa đơn chứng từ!"},
        )

    username = str(
        user.get("username") or user.get("so_dien_thoai") or user.get("email") or "").strip()
    ho_ten = _get_actor_name(user) or username
    if not username:
        return JSONResponse(status_code=400, content={"success": False, "message": "Tài khoản chưa có username để liên kết bảng chấm công!"})

    # Đọc bytes các file ảnh trước khi vào thread đồng bộ
    file_items: List[tuple[bytes, str]] = []
    for f in files:
        if f and f.filename:
            if not (f.content_type or "").startswith("image/"):
                return JSONResponse(status_code=400, content={"success": False, "message": f"Tệp '{f.filename}' không phải định dạng ảnh!"})
            raw_bytes = await f.read()
            if len(raw_bytes) > 15 * 1024 * 1024:
                return JSONResponse(status_code=400, content={"success": False, "message": f"Ảnh '{f.filename}' vượt quá 15MB!"})
            file_items.append((raw_bytes, f.filename))

    # Do not upload the same picked image more than once (some browsers can
    # return duplicate entries after a user reopens the picker).
    unique_file_items: List[tuple[bytes, str]] = []
    seen_image_hashes = set()
    for raw_bytes, filename in file_items:
        image_hash = hashlib.sha256(raw_bytes).digest()
        if image_hash in seen_image_hashes:
            continue
        seen_image_hashes.add(image_hash)
        unique_file_items.append((raw_bytes, filename))
    file_items = unique_file_items

    def _process_tx():
        f_order = _db_pool.submit(
            lambda: supabase_admin.table("installation_orders").select("*").eq("id", order_id).limit(1).execute().data
        )
        f_dup = _db_pool.submit(
            lambda: supabase_admin.table("cham_cong").select("id, ten, trang_thai").eq("so_hoa_don", final_hd).limit(1).execute().data
        )
        order_rows = f_order.result() or []
        dup_rows = f_dup.result() or []

        if not order_rows:
            return {"error": (404, "Không tìm thấy đơn lắp đặt!")}
        order = order_rows[0]

        if str(order.get("status") or "").strip().lower() != "completed":
            return {"error": (400, "Đơn lắp đặt chưa hoàn thành, chưa thể chấm công!")}

        if not _is_ghld_order(order) and not is_system_admin:
            return {"error": (400, "Đơn này không thuộc nhóm Giao hàng lắp đặt (GHLĐ)!")}

        if dup_rows:
            ex = dup_rows[0]
            return {"error": (400, f"Hóa đơn {final_hd} đã được chấm công bởi {ex.get('ten')} ({ex.get('trang_thai')})!")}

        uploaded_urls = []
        if file_items:
            with ThreadPoolExecutor(max_workers=min(4, len(file_items))) as upload_pool:
                upload_futures = [
                    upload_pool.submit(_upload_cham_cong_image, raw_bytes, fname)
                    for raw_bytes, fname in file_items
                ]
                for (raw_bytes, fname), fut in zip(file_items, upload_futures):
                    url = fut.result()
                    if not url:
                        return {"error": (500, f"Lỗi tải ảnh '{fname}' lên kho lưu trữ!")}
                    uploaded_urls.append(url)

        final_image_urls = list(dict.fromkeys([*parsed_selected_urls, *uploaded_urls]))

        act_tho_phu = so_nguoi_di_cung if is_hotro_khac else 0
        act_ngay_an = so_ngay_an if is_di_tinh else 0
        act_dem_ks = so_dem_ks if is_di_tinh else 0

        cfg = _get_cham_cong_config()
        costs = _calc_cham_cong_cost(
            quang_duong=quang_duong,
            so_may_lon=combo_may_lon if not is_di_tinh else 0,
            so_may_nho=combo_may_nho if not is_di_tinh else 0,
            so_may_ep=combo_may_ep if not is_di_tinh else 0,
            so_nguoi_di_cung=act_tho_phu,
            so_ngay_an=act_ngay_an,
            so_dem_ks=act_dem_ks,
            is_di_tinh=is_di_tinh,
            is_ngoai_gio=is_ngoai_gio,
            gia_thuong_luong=gia_thuong_luong,
            phu_phi_phat_sinh=phu_phi_phat_sinh,
            cfg=cfg,
        )

        details = []
        if is_di_tinh:
            sub = []
            if act_ngay_an > 0:
                sub.append(f"{act_ngay_an} ngày ăn")
            if act_dem_ks > 0:
                sub.append(f"{act_dem_ks} đêm KS")
            details.append(f"Đi tỉnh ({', '.join(sub)})" if sub else "Đi tỉnh")
        if act_tho_phu > 0:
            details.append(f"+{act_tho_phu} người đi cùng")
        if is_ngoai_gio:
            val_ng = gia_thuong_luong if gia_thuong_luong > 0 else cfg.get("phu_cap_ngoai_gio", 200000)
            details.append(f"Ngoài giờ: {val_ng:,.0f}đ")
        if phu_phi_phat_sinh > 0:
            details.append(f"Phụ phí: {phu_phi_phat_sinh:,.0f}đ")
        noi_dung_final = f"{clean_noi_dung} [{', '.join(details)}]" if details else clean_noi_dung

        payload = {
            "username": username,
            "ten": ho_ten,
            "thoi_gian": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "so_hoa_don": final_hd,
            "noi_dung": noi_dung_final,
            "quang_duong": float(quang_duong),
            "combo": int(combo_may_lon + combo_may_nho + combo_may_ep),
            "thanh_tien": costs["tong_tien"],
            "device_cost": costs["device_cost"],
            "distance_cost": costs["distance_cost"],
            "tho_phu_cost": costs["tho_phu_cost"],
            "di_tinh_cost": costs["di_tinh_cost"],
            "tien_ngoai_gio": costs["tien_ngoai_gio"],
            "phu_phi_phat_sinh": costs["phu_phi_phat_sinh"],
            "hinh_anh": ",".join(final_image_urls),
            "trang_thai": "Chờ duyệt",
            "ghi_chu_duyet": None,
        }

        ins_res = _safe_table_insert(supabase_admin, "cham_cong", payload)
        if not ins_res.data:
            return {"error": (500, "Không thể ghi phiếu chấm công vào Supabase!")}

        # Nếu đơn trên Base chưa có invoice_code thì lưu lại final_hd để lần sau tải trang vẫn khớp trạng thái Đã CC
        if not str(order.get("invoice_code") or "").strip():
            _safe_table_update(
                supabase_admin,
                "installation_orders",
                {"invoice_code": final_hd, "updated_at": datetime.now(timezone.utc).isoformat()},
                "id",
                order_id,
            )

        return {"record": ins_res.data[0]}

    try:
        result = await asyncio.to_thread(_process_tx)
    finally:
        _invalidate_installations()
    if "error" in result:
        code, msg = result["error"]
        return JSONResponse(status_code=code, content={"success": False, "message": msg})

    rec = result["record"]
    return {
        "success": True,
        "message": f"Đã gửi chấm công lắp đặt {rec['so_hoa_don']} ({rec['thanh_tien']:,.0f}đ)!",
        "record": rec,
    }

# ==================== 4. CHI TIẾT PHIẾU (ROUTE ĐỘNG ĐẶT SAU CÙNG) ====================
@router.get("/sms-config")
async def get_sms_config(_: dict = Depends(get_current_user)):
    if not await asyncio.to_thread(can_access, "reception", _, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền truy cập quy trình tiếp nhận.")
    """Cấu hình SMS hiện hành, đọc qua cache 60s nhưng đã được invalidate khi admin lưu."""
    cfg = await asyncio.to_thread(_get_sms_settings)
    return {
        "sms_hotline": cfg["sms_hotline"],
        "tracking_domain": cfg["tracking_domain"],
    }

@router.get("/{record_id}")
async def get_reception_record(record_id: str, user: dict = Depends(get_current_user)):
    if not await asyncio.to_thread(can_access, "reception", user, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền xem quy trình tiếp nhận.")

    try:
        UUID(record_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="ID phiếu không hợp lệ")

    try:
        res = await asyncio.to_thread(
            supabase.table(TABLE).select("*").eq("id", record_id).limit(1).execute
        )
    except Exception as e:
        logger.error(f"Lỗi lấy chi tiết phiếu: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Lỗi hệ thống")
    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")
    return {"success": True, "data": res.data[0]}


# ==================== 5. CẬP NHẬT PHIẾU ====================
@router.put("/{record_id}")
async def update_reception_record(
    record_id: str,
    data: UpdateItemRequest,
    background_tasks: BackgroundTasks,
    user: dict = Depends(get_current_user),
):
    try:
        UUID(record_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="ID phiếu không hợp lệ")

    existing = await asyncio.to_thread(
        lambda: supabase.table(TABLE).select("id, current_process").eq("id", record_id).limit(1).execute()
    )
    if not existing.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")
    workflow = str(existing.data[0].get("current_process") or "repair").strip().lower()
    if workflow not in {"repair", "storage", "delivery", "installation"}:
        workflow = "repair"
    if not await asyncio.to_thread(can_access_workflow, user, workflow):
        raise HTTPException(status_code=403, detail="Bạn không được cấp quyền thao tác quy trình này.")

    now_utc = datetime.now(timezone.utc).isoformat()
    actor_name = _get_actor_name(user)
    update_payload = {"updated_at": now_utc, "updated_by": actor_name or None}
    if data.customer_name is not None:
        update_payload["customer_name"] = data.customer_name
    if data.phone is not None:
        phone_clean = normalize_phone(data.phone)
        if not phone_clean:
            raise HTTPException(status_code=400, detail="Số điện thoại không hợp lệ")
        update_payload["phone"] = phone_clean
    if data.address is not None:
        update_payload["address"] = data.address
    if data.note is not None:
        update_payload["note"] = data.note
    if data.received_note is not None:
        update_payload["received_note"] = data.received_note
    if data.status is not None:
        st_val = str(data.status).strip().lower()
        if st_val == "repairing":
            st_val = "processing"

        if st_val == "returned":
            raise HTTPException(
                status_code=400,
                detail="Không được phép chuyển trạng thái 'returned' qua API Cập nhật. Vui lòng sử dụng API Trả Máy riêng.",
            )

        if st_val not in ALLOWED_STATUSES:
            raise HTTPException(status_code=400, detail=f"Trạng thái không hợp lệ: {st_val}")
        update_payload["status"] = st_val

    try:
        res = await asyncio.to_thread(
            lambda: _safe_table_update(supabase, TABLE, update_payload, "id", record_id)
        )
    except Exception as e:
        logger.error(f"Lỗi cập nhật phiếu: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Không thể cập nhật thông tin phiếu")
    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")

    updated_record = res.data[0]
    background_tasks.add_task(safe_broadcast, {"type": "reception_updated", "record": updated_record})
    return {"success": True, "message": "Đã cập nhật thông tin phiếu!", "data": updated_record}


# ==================== 6. TRẢ MÁY ====================
@router.post("/{record_id}/return")
@router.post("/return/{record_id}")
async def return_item_to_customer(
    record_id: str,
    background_tasks: BackgroundTasks,
    data: ReturnItemRequest = Body(default_factory=ReturnItemRequest),
    user: dict = Depends(get_current_user),
):
    try:
        UUID(record_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="ID phiếu không hợp lệ")

    try:
        existing = await asyncio.to_thread(
            supabase.table(TABLE).select("*").eq("id", record_id).limit(1).execute
        )
    except Exception as e:
        logger.error(f"Lỗi truy vấn phiếu: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Lỗi hệ thống")
    if not existing.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")

    record = existing.data[0]
    current_status = str(record.get("status") or "").lower()
    current_process = str(record.get("current_process") or "repair").lower()
    if not await asyncio.to_thread(can_access_workflow, user, current_process):
        raise HTTPException(status_code=403, detail="Bạn không được cấp quyền thao tác quy trình này.")
    storage_status = str(record.get("storage_status") or "").lower()
    delivery_status = str(record.get("delivery_status") or "").lower()

    if storage_status == "destroyed":
        raise HTTPException(status_code=400, detail="Thiết bị đã được xác nhận tiêu hủy tại kho, không thể trả khách.")
    if delivery_status == "failed":
        raise HTTPException(status_code=400, detail="Đơn giao nhận đang ở trạng thái thất bại.")
    if current_process == "delivery":
        raise HTTPException(status_code=400, detail="Đơn đang thuộc Quy trình Giao nhận! Bàn giao do Shipper thực hiện.")
    if current_process == "repair" and current_status in {"processing", "repairing"}:
        raise HTTPException(status_code=400, detail="Thiết bị đang sửa chữa! Cần hoàn thành trước khi trả máy.")
    if current_status == "returned" or storage_status == "dispatched":
        raise HTTPException(status_code=400, detail="Phiếu này đã được xác nhận trả trước đó.")

    now_utc = datetime.now(timezone.utc).isoformat()
    actor_name = _get_actor_name(user)
    payload = {
        "status": "returned",
        "returned_date": now_utc,
        "returned_by": actor_name or None,
        "updated_by": actor_name or None,
        "updated_at": now_utc,
    }

    if current_process == "storage":
        payload["storage_status"] = "dispatched"
    if data.returned_note:
        payload["returned_note"] = data.returned_note
    if data.returned_method:
        payload["returned_method"] = data.returned_method
    if data.received_note:
        payload["received_note"] = data.received_note
    if data.is_fixed is not None:
        payload["is_fixed"] = data.is_fixed
        payload["repair_result"] = "fixed" if data.is_fixed else "failed"

    try:
        res = await asyncio.to_thread(
            lambda: _safe_table_update(supabase, TABLE, payload, "id", record_id)
        )
    except Exception as e:
        logger.error(f"Lỗi trả máy: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Không thể cập nhật trạng thái trả máy")
    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")

    updated = res.data[0]
    background_tasks.add_task(safe_broadcast, {"type": "reception_returned", "record": updated})
    sms_info = await asyncio.to_thread(
        generate_sms_info,
        updated.get("phone"),
        updated.get("customer_name"),
        updated.get("code"),
        data.returned_note,
        "return",
    )
    return {"success": True, "message": "Đã ghi nhận trả máy!", "data": updated, "sms_info": sms_info}


# ==================== 7. XÓA VĨNH VIỄN PHIẾU (Hard Delete) ====================
@router.delete("/{ticket_id}")
async def delete_reception_ticket(ticket_id: str, background_tasks: BackgroundTasks, user: dict = Depends(get_current_user)):
    try:
        UUID(ticket_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="ID phiếu không hợp lệ")

    allowed = await asyncio.to_thread(can_access, "reception_delete", user, True)
    if not allowed:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Bạn không có quyền xóa phiếu theo phân quyền hệ thống.",
        )

    try:
        current = await asyncio.to_thread(
            lambda: supabase.table(TABLE).select("id, current_process").eq("id", ticket_id).limit(1).execute()
        )
        if not current.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy phiếu cần xóa")
        workflow = str(current.data[0].get("current_process") or "repair").strip().lower()
        if workflow not in {"repair", "storage", "delivery", "installation"}:
            workflow = "repair"
        if not await asyncio.to_thread(can_access_workflow, user, workflow):
            raise HTTPException(status_code=403, detail="Bạn không được cấp quyền xóa phiếu trong quy trình này.")

        res = await asyncio.to_thread(
            lambda: supabase.table(TABLE).delete().eq("id", ticket_id).execute()
        )
    except Exception as e:
        logger.error(f"Lỗi khi xóa phiếu: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi xóa phiếu")

    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu cần xóa")

    deleted_record = res.data[0]
    background_tasks.add_task(safe_broadcast, {"type": "reception_deleted", "record": deleted_record})
    return {
        "success": True,
        "status": "success",
        "message": f"Đã xóa vĩnh viễn phiếu {deleted_record.get('code', ticket_id)}",
        "data": deleted_record,
    }


# ==================== 8. XỬ LÝ VẤN ĐỀ SMS ĐÃ GỬI - LINK ĐÃ GỬI ====================
@router.post("/{record_id}/sms-sent")
async def mark_reception_sms_sent(record_id: str, background_tasks: BackgroundTasks, user: dict = Depends(get_current_user)):
    if not await asyncio.to_thread(can_access, "reception", user, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền thao tác quy trình tiếp nhận.")
    try:
        UUID(record_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="ID phiếu không hợp lệ")

    now_utc = datetime.now(timezone.utc).isoformat()
    sender_name = (
        user.get("ho_ten")
        or user.get("username")
        or user.get("email")
        or ""
    ).strip()

    try:
        res = await asyncio.to_thread(
            lambda: supabase.table(TABLE)
            .update({
                "sms_sent_at": now_utc,
                "sms_sent_by": sender_name,
            })
            .eq("id", record_id)
            .execute()
        )
    except Exception as e:
        logger.error(f"Lỗi lưu trạng thái đã gửi SMS: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Không thể lưu trạng thái gửi SMS")

    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")

    updated_record = res.data[0]
    background_tasks.add_task(safe_broadcast, {"type": "reception_updated", "record": updated_record})
    return {"success": True, "data": updated_record}


@router.post("/{record_id}/link-sent")
async def mark_reception_link_sent(record_id: str, background_tasks: BackgroundTasks, user: dict = Depends(get_current_user)):
    if not await asyncio.to_thread(can_access, "reception", user, True):
        raise HTTPException(status_code=403, detail="Bạn không có quyền thao tác quy trình tiếp nhận.")
    try:
        UUID(record_id)
    except ValueError:
        raise HTTPException(status_code=400, detail="ID phiếu không hợp lệ")

    now_utc = datetime.now(timezone.utc).isoformat()
    sender_name = (
        user.get("ho_ten")
        or user.get("username")
        or user.get("email")
        or ""
    ).strip()

    try:
        res = await asyncio.to_thread(
            lambda: supabase.table(TABLE)
            .update({
                "link_sent_at": now_utc,
                "link_sent_by": sender_name,
            })
            .eq("id", record_id)
            .execute()
        )
    except Exception as e:
        logger.error(f"Lỗi lưu trạng thái đã gửi link: {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Không thể lưu trạng thái gửi link")

    if not res.data:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu")

    updated_record = res.data[0]
    background_tasks.add_task(safe_broadcast, {"type": "reception_updated", "record": updated_record})
    return {"success": True, "data": updated_record}
