import asyncio
import io
import json
import logging
import re
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse
from pydantic import BaseModel, ConfigDict, Field
import httpx
import threading

try:
    import certifi
except ImportError:
    certifi = None

try:
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
except ImportError:
    openpyxl = None

from database import settings, supabase, supabase_admin
from routers.auth import get_current_user, get_current_user_or_redirect
from routers.permissions import can_access
from services.base_client import base_client
from services.inventory_reconcile import (
    QUERY_CHUNK_SIZE,
    UNASSIGNED_BATCH_LABEL,
    WITHDRAW_CONFIRMATION,
    BaseScanError,
    ReconcileBusy,
    WithdrawError,
    chunked_in_select as _chunked_in_select,
    claim_serials,
    insert_sync_row as _insert_sync_row,
    is_duplicate_err as _is_duplicate_err,
    plan_batch_withdrawal,
    preview_payload,
    reconcile_inventory_with_base,
    release_serials,
    resolve_failed_reason,
    withdraw_batch,
)
from templates_config import templates

try:
    from websocket_manager import manager
except ImportError:
    manager = None

logger = logging.getLogger("uvicorn.error")
VN_TZ = timezone(timedelta(hours=7))

TABLE_SERIALS = "inventory_serials"
TABLE_SYNC = "inventory_base_sync"
TABLE_RULES = "inventory_model_rules"
TABLE_PRINTERS = "list_printer"
ALLOWED_STATUSES = {"pending", "verified", "rejected", "completed"}
BASE_WORKFLOW_API_URL = "https://workflow.base.vn/extapi/v1"
DEFAULT_WORKFLOW_ID = 19844

# Từ khóa nhận diện nhanh dòng máy in phun cần tách cụm (Đầu phun / Cơ máy) nếu chưa có rule trong DB
DEFAULT_SPLIT_KEYWORDS = (
    "px1vl",
    "px1v",
    "px-s",
    "px-m",
    "wf-c",
    "l18050",
    "l8050",
    "l1300",
    "sc-t",
    "sc-p",
    "pro-1000",
    "pro-2000",
    "ix6770",
    "ix6870",
    "đầu phun",
    "dau phun",
)

router = APIRouter(prefix="/api/inventory-admin", tags=["Inventory Admin"])
page_router = APIRouter(tags=["Inventory Admin Page"])

_config_cache: Dict[str, Any] = {"data": {}, "expires_at": 0.0}
_rules_cache: Dict[str, Any] = {"data": {}, "expires_at": 0.0}
_printers_cache: Dict[str, Any] = {"data": [], "expires_at": 0.0}
_counts_cache: Dict[str, Any] = {"data": None, "expires_at": 0.0}
_batches_cache: Dict[str, Any] = {"data": None, "expires_at": 0.0}
_scanners_cache: Dict[str, Any] = {"data": None, "expires_at": 0.0}
_fallback_tokens_cache: Dict[str, Any] = {"data": None, "expires_at": 0.0}
_working_token_cache: Dict[str, Any] = {"token": "", "key_name": "", "expires_at": 0.0}
_sync_table_has_synced_at: Optional[bool] = None

def _invalidate_inventory_caches(*, rules: bool = False, counts: bool = False, batches: bool = False) -> None:
    if rules:
        _rules_cache["expires_at"] = 0.0
    if counts:
        _counts_cache["expires_at"] = 0.0
    if batches:
        _batches_cache["expires_at"] = 0.0


# ==================== SCHEMAS ====================
class UpdateSingleItemRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    model_name: Optional[str] = Field(None, max_length=150)
    printer_id: Optional[int] = None
    clear_printer_id: bool = False
    batch_code: Optional[str] = Field(None, max_length=50)
    status: Optional[str] = None
    remember_split_rule: Optional[bool] = None


class BulkUpdateItemsRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    ids: List[str] = Field(..., min_length=1, max_length=500)
    model_name: Optional[str] = Field(None, max_length=150)
    printer_id: Optional[int] = None
    clear_printer_id: bool = False
    batch_code: Optional[str] = Field(None, max_length=50)
    status: Optional[str] = None
    is_split: Optional[bool] = None
    remember_split_rule: bool = True


class SyncBaseItemInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    serial_id: str = Field(..., min_length=1)
    model_name: Optional[str] = Field(None, max_length=150)
    printer_id: Optional[int] = None
    batch_code: Optional[str] = Field(None, max_length=50)
    is_split: bool = False
    counter_date: Optional[str] = Field(None, max_length=30)
    remember_split_rule: bool = True


class SyncBaseBatchRequest(BaseModel):
    items: List[SyncBaseItemInput] = Field(..., min_length=1, max_length=300)


class SyncPrecheckRequest(BaseModel):
    ids: Optional[List[str]] = None
    batch_code: Optional[str] = None


class ReconcileBaseRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    batch_code: Optional[str] = Field(default=None, max_length=50)


class WithdrawBatchRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    batch_code: str = Field(..., min_length=1, max_length=50)
    confirmation: str = Field(..., max_length=30)
    failed_reason_id: Optional[str] = Field(default=None, max_length=120)


class ExportExcelRequest(BaseModel):
    ids: Optional[List[str]] = Field(default=None, max_length=500)
    status: Optional[str] = "pending"
    batch_code: Optional[str] = None
    created_by_name: Optional[str] = None
    scan_source: Optional[str] = None
    date_from: Optional[str] = None
    date_to: Optional[str] = None
    q: Optional[str] = None
    split_map: Dict[str, bool] = Field(default_factory=dict)
    counter_map: Dict[str, str] = Field(default_factory=dict)
    model_map: Dict[str, str] = Field(default_factory=dict)


class BaseConfigUpdateRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)
    # Để trống = giữ nguyên token/URL đã lưu (API GET /config không trả token về trình duyệt)
    webhook_create_url: Optional[str] = Field(default=None, max_length=1000)
    workflow_id: int = Field(default=DEFAULT_WORKFLOW_ID, ge=1)
    shared_secret: Optional[str] = Field(default=None, max_length=255)
    creator_username: Optional[str] = Field(default=None, max_length=120)
    username: Optional[str] = Field(default=None, max_length=120)
    failed_reason_id: Optional[str] = Field(default=None, max_length=120)


# ==================== HELPERS ====================
def _db():
    return supabase_admin if supabase_admin is not None else supabase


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
        or "Quản trị viên"
    ).strip()


def _is_admin_user(user: Optional[dict]) -> bool:
    if not user or not isinstance(user, dict):
        return False
    role = str(user.get("role") or "").strip().lower()
    return role in {"admin", "super admin", "system admin"}


def _require_inventory_user(user: dict = Depends(get_current_user)) -> dict:
    allowed = (
        _is_admin_user(user)
        or can_access("inventory_scan", user)
        or can_access("inventory_admin", user)
    )
    if not allowed:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Bạn không có quyền truy cập phân hệ Quản lý Nhập Kho.",
        )
    return user


def _require_inventory_admin_user(user: dict = Depends(get_current_user)) -> dict:
    if not (_is_admin_user(user) or can_access("inventory_admin", user)):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Chỉ tài khoản có quyền quản lý nhập kho mới được thực hiện thao tác này.",
        )
    return user


def _validate_base_create_target(url_val: str) -> None:
    if url_val.lower().startswith(("http://", "https://")):
        parsed = urlparse(url_val)
        host = (parsed.hostname or "").lower()
        if parsed.scheme != "https":
            raise HTTPException(status_code=400, detail="Webhook URL bắt buộc dùng HTTPS.")
        if not (host == "base.vn" or host.endswith(".base.vn")):
            raise HTTPException(
                status_code=400,
                detail=f"Host webhook '{host}' không thuộc miền base.vn.",
            )


def _sanitize_excel_cell(val: Any) -> Any:
    if isinstance(val, str) and val and val[0] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + val
    return val


def _safe_search_token(raw: str) -> str:
    return re.sub(r"[,%()*\\\"']", "", raw.strip())[:100]


def _sort_key_dt(raw: Any) -> float:
    if not raw:
        return 0.0
    try:
        return _parse_vn_datetime(raw).timestamp()
    except Exception:
        return 0.0


def _has_blocking_sync(existing_parts: Dict[str, dict], part_type: str) -> Optional[dict]:
    if part_type in existing_parts:
        return existing_parts[part_type]
    if part_type in ("head", "body") and "full" in existing_parts:
        return existing_parts["full"]
    if part_type == "full":
        return existing_parts.get("head") or existing_parts.get("body")
    return None


_user_base_cache: Dict[str, tuple[str, float]] = {}


def _resolve_user_base_username(user: Optional[dict]) -> str:
    """Lấy base_username từ object user hiện tại; nếu session/JWT chưa có thì truy vấn trực tiếp bảng quan_tri_vien."""
    if not user or not isinstance(user, dict):
        return ""
    direct = str(user.get("base_username") or "").strip().lstrip("@")
    if direct:
        return direct

    uid = str(user.get("id") or "").strip()
    uname = str(user.get("username") or "").strip()
    cache_key = uid or uname
    if not cache_key:
        return ""

    now = time.time()
    cached = _user_base_cache.get(cache_key)
    if cached and cached[1] > now:
        return cached[0]

    resolved = ""
    try:
        q = _db().table("quan_tri_vien").select("base_username")
        if uid:
            q = q.eq("id", uid)
        else:
            q = q.eq("username", uname)
        res = q.limit(1).execute()
        if res.data:
            resolved = str(res.data[0].get("base_username") or "").strip().lstrip("@")
        _user_base_cache[cache_key] = (resolved, now + 60.0)
    except Exception as exc:
        logger.warning(f"[INVENTORY-BASE] Không đọc được base_username từ quan_tri_vien: {exc}")

    return resolved

def _normalize_model_key(model_name: Optional[str]) -> str:
    if not model_name:
        return ""
    return re.sub(r"\s+", " ", str(model_name).strip().lower())


def _parse_vn_datetime(raw_ts: Any) -> datetime:
    if isinstance(raw_ts, datetime):
        dt = raw_ts
    elif isinstance(raw_ts, str) and raw_ts.strip():
        cleaned = raw_ts.strip().replace("Z", "+00:00")
        try:
            dt = datetime.fromisoformat(cleaned)
        except ValueError:
            dt = datetime.now(VN_TZ)
    else:
        dt = datetime.now(VN_TZ)

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(VN_TZ)


def _format_entry_date_meta(raw_ts: Any) -> Dict[str, str]:
    dt_vn = _parse_vn_datetime(raw_ts)
    return {
        "entry_date_prefix": dt_vn.strftime("%d%m%y"),     # VD: 291026
        "created_at_vn": dt_vn.strftime("%d/%m/%Y %H:%M"), # Hiển thị trên UI
    }


def _detect_default_split(model_name: Optional[str], rules_map: Dict[str, bool]) -> bool:
    key = _normalize_model_key(model_name)
    if not key:
        return False
    if key in rules_map:
        return bool(rules_map[key])
    return any(kw in key for kw in DEFAULT_SPLIT_KEYWORDS)


def _get_base_cleaning_config(force_refresh: bool = False) -> Dict[str, Any]:
    now = time.time()
    if not force_refresh and _config_cache["expires_at"] > now and _config_cache["data"]:
        return dict(_config_cache["data"])

    cfg = {
        "webhook_create_url": (
            getattr(settings, "BASE_CLEANING_WEBHOOK_CREATE_URL", "")
            or os.getenv("BASE_CLEANING_WEBHOOK_CREATE_URL", "")
            or ""
        ).strip(),
        "workflow_id": int(
            getattr(settings, "BASE_CLEANING_WORKFLOW_ID", 0)
            or os.getenv("BASE_CLEANING_WORKFLOW_ID", "")
            or DEFAULT_WORKFLOW_ID
        ),
        "shared_secret": (
            getattr(settings, "BASE_CLEANING_SHARED_SECRET", "")
            or os.getenv("BASE_CLEANING_SHARED_SECRET", "")
            or ""
        ).strip(),
        "creator_username": (
            getattr(settings, "BASE_CLEANING_CREATOR_USERNAME", "")
            or os.getenv("BASE_CLEANING_CREATOR_USERNAME", "")
            or ""
        ).strip(),
        "username": (
            getattr(settings, "BASE_CLEANING_USERNAME", "")
            or os.getenv("BASE_CLEANING_USERNAME", "")
            or ""
        ).strip(),
        "failed_reason_id": (
            getattr(settings, "BASE_CLEANING_FAILED_REASON_ID", "")
            or os.getenv("BASE_CLEANING_FAILED_REASON_ID", "")
            or ""
        ).strip(),
    }
    db_ok = False
    try:
        res = (
            _db()
            .table("system_settings")
            .select("key, value")
            .in_(
                "key",
                [
                    "base_cleaning_webhook_create_url",
                    "base_cleaning_workflow_id",
                    "base_cleaning_shared_secret",
                    "base_cleaning_creator_username",
                    "base_cleaning_username",
                    "base_cleaning_failed_reason_id",
                ],
            )
            .execute()
        )
        for row in res.data or []:
            k = row.get("key")
            v = str(row.get("value") or "").strip()
            if k == "base_cleaning_webhook_create_url" and v:
                cfg["webhook_create_url"] = v
            elif k == "base_cleaning_workflow_id" and v.isdigit():
                cfg["workflow_id"] = int(v)
            elif k == "base_cleaning_shared_secret" and v:
                cfg["shared_secret"] = v
            elif k == "base_cleaning_creator_username" and v:
                cfg["creator_username"] = v
            elif k == "base_cleaning_username" and v:
                cfg["username"] = v
            elif k == "base_cleaning_failed_reason_id" and v:
                cfg["failed_reason_id"] = v
        db_ok = True
    except Exception as exc:
        logger.warning(f"Không đọc được cấu hình Base từ system_settings: {exc}")

    if db_ok or cfg["webhook_create_url"]:
        _config_cache["data"] = dict(cfg)
        _config_cache["expires_at"] = now + 30.0
    return cfg


def _resolve_base_create_target(cfg: Dict[str, Any]) -> str:
    direct = str(cfg.get("webhook_create_url") or "").strip()
    if direct:
        return direct
    fallbacks = _get_fallback_workflow_v1_tokens()
    return fallbacks[0][1] if fallbacks else ""


def _load_model_rules_map(force_refresh: bool = False) -> Dict[str, bool]:
    now = time.time()
    if not force_refresh and _rules_cache["expires_at"] > now and _rules_cache["data"]:
        return dict(_rules_cache["data"])

    rules_map: Dict[str, bool] = {}
    try:
        res = _db().table(TABLE_RULES).select("model_key, is_split").execute()
        for r in res.data or []:
            mk = _normalize_model_key(r.get("model_key"))
            if mk:
                rules_map[mk] = bool(r.get("is_split"))
    except Exception as exc:
        logger.warning(f"Bảng {TABLE_RULES} chưa sẵn sàng, dùng bộ nhận diện từ khóa mặc định: {exc}")

    _rules_cache["data"] = dict(rules_map)
    _rules_cache["expires_at"] = now + 60.0
    return rules_map


def _upsert_model_rule(model_name: str, is_split: bool, actor_name: str) -> None:
    mk = _normalize_model_key(model_name)
    if not mk:
        return
    try:
        _db().table(TABLE_RULES).upsert(
            {
                "model_key": mk,
                "model_label": model_name.strip(),
                "is_split": bool(is_split),
                "updated_by": actor_name,
                "updated_at": datetime.now(timezone.utc).isoformat(),
            },
            on_conflict="model_key",
        ).execute()
        _invalidate_inventory_caches(rules=True)
    except Exception as exc:
        logger.warning(f"Không lưu được quy tắc tách model '{model_name}': {exc}")

def _get_fallback_workflow_v1_tokens() -> List[tuple[str, str]]:
    """Đọc toàn bộ token cấu hình sẵn trong .env và system_settings (có cache 60s)."""
    now = time.time()
    if _fallback_tokens_cache["expires_at"] > now and _fallback_tokens_cache["data"] is not None:
        return list(_fallback_tokens_cache["data"])

    found: List[tuple[str, str]] = []
    seen = set()

    env_keys = [
        "BASE_CLEANING_TOKEN",
        "BASE_RECEPT_TOKEN",
        "BASE_REPAIR_TOKEN",
        "BASE_STORAGE_TOKEN",
        "BASE_DELIVERY_TOKEN",
        "BASE_WARRANTY_TOKEN",
    ]
    for ek in env_keys:
        val = os.getenv(ek, "").strip()
        if val and val.lower() != "none" and val not in seen:
            seen.add(val)
            found.append((ek, val))

    try:
        res = (
            _db()
            .table("system_settings")
            .select("key, value")
            .like("key", "base_%_token")
            .execute()
        )
        priority = {
            "base_recept_token": 1,
            "base_repair_token": 2,
            "base_storage_token": 3,
            "base_delivery_token": 4,
            "base_warranty_token": 5,
        }
        rows = sorted(res.data or [], key=lambda r: priority.get(str(r.get("key") or ""), 99))
        for r in rows:
            k = str(r.get("key") or "").strip()
            val = str(r.get("value") or "").strip()
            if val and val.lower() != "none" and val not in seen:
                seen.add(val)
                found.append((k, val))
    except Exception as exc:
        logger.warning(f"[INVENTORY-BASE] Lỗi đọc token dự phòng từ system_settings: {exc}")

    _fallback_tokens_cache["data"] = list(found)
    _fallback_tokens_cache["expires_at"] = now + 60.0
    return found


def _friendly_base_error(raw_message: str) -> str:
    """Diễn giải mã lỗi Access Token v2 theo tài liệu tích hợp Base (Tích hợp với bên thứ ba v2)."""
    m = (raw_message or "").strip().lower()
    mapping = {
        "access_token_invalid_2": "Token là v2 nhưng đang gửi sai key (API v2 yêu cầu 'access_token_v2', không nhận 'access_token').",
        "access_token_v2_not_found": "API chỉ chấp nhận key 'access_token_v2'; mọi giá trị truyền vào key 'access_token' đều bị từ chối.",
        "access_token_v2_expired": "Token v2 đã hết hạn tự nhiên, cần tạo token mới trong mục Tích hợp với bên thứ ba v2.",
        "access_token_v2_invalid_3": "Token v2 không hợp lệ: sai ứng dụng, đã bị xóa, bị vô hiệu hóa, không tồn tại hoặc hết hạn ngay khi lưu.",
        "access_token_v2_invalid_1": "Token v2 rỗng hoặc sai cú pháp định danh.",
        "access_token_v2_insufficient_scopes": "Token v2 thiếu phạm vi quyền (scope) cho API này; cần cấp thêm scope tương ứng.",
        "invalid username": "Thiếu hoặc sai username Base: API tạo nhiệm vụ bắt buộc phải có username (và creator_username) là tài khoản thật trong Base và là thành viên của quy trình.",
    }
    for code, hint in mapping.items():
        if code in m:
            return f"{raw_message} → {hint}"
    return raw_message


# Nhóm lỗi liên quan tới token: đổi key/token thì mới có ích.
_TOKEN_ERROR_MARKERS = (
    "access_token_invalid",
    "access_token_v2_invalid",
    "access_token_v2_not_found",
    "access_token_v2_expired",
)
# Nhóm lỗi cấu hình/dữ liệu: đổi token cũng vô ích, phải dừng và báo cho người dùng.
_CONFIG_ERROR_MARKERS = (
    "invalid username",
    "insufficient_scopes",
    "workflow_not_found",
    "permission",
)


def _classify_base_error(raw_message: str) -> str:
    """Trả về 'token' | 'config' | 'unknown' để quyết định có thử tiếp hay không."""
    m = (raw_message or "").lower()
    if any(k in m for k in _CONFIG_ERROR_MARKERS):
        return "config"
    if any(k in m for k in _TOKEN_ERROR_MARKERS):
        return "token"
    return "unknown"


def _post_to_base_webhook(
    create_url: str,
    payload: Dict[str, Any],
    timeout: int = 18,
    client: Optional[httpx.Client] = None,
) -> Dict[str, Any]:
    """Gửi dữ liệu tạo thẻ lên Base.vn qua /extapi/v1/job/create (tái sử dụng HTTP connection và cache token hợp lệ)."""
    target = (create_url or "").strip()
    is_webhook_url = target.startswith("http://") or target.startswith("https://")
    ca_bundle: Any = certifi.where() if certifi is not None else True

    wf_id = str(payload.get("workflow_id", DEFAULT_WORKFLOW_ID)).strip()
    job_name = str(payload.get("name") or "").strip()
    serial_num = str(payload.get("serial_number") or "").strip()
    counter_val = str(payload.get("counter_date") or "").strip()

    form_fields: Dict[str, Any] = {
        "workflow_id": wf_id,
        "name": job_name,
        "custom_so_serial": serial_num,
    }
    if counter_val != "":
        form_fields["custom_counter"] = counter_val

    creator_user = str(payload.get("creator_username") or "").strip()
    assignee_user = str(payload.get("username") or creator_user).strip()
    if creator_user:
        form_fields["creator_username"] = creator_user
    if assignee_user:
        form_fields["username"] = assignee_user

    def _post_once(verify_ssl: Any, endpoint: str, form_data: Dict[str, Any]) -> httpx.Response:
        if client is not None and verify_ssl == ca_bundle:
            return client.post(endpoint, data=form_data, headers={"Accept": "application/json"})
        with httpx.Client(timeout=timeout, verify=verify_ssl) as temp_client:
            return temp_client.post(endpoint, data=form_data, headers={"Accept": "application/json"})

    def _send_safe(endpoint: str, form_data: Dict[str, Any]) -> httpx.Response:
        # Không tắt xác thực TLS để tránh lộ Access Token qua kết nối không an toàn
        return _post_once(ca_bundle, endpoint, form_data)

    def _parse_resp(resp: httpx.Response) -> Dict[str, Any]:
        status_code = resp.status_code
        raw_text = resp.text.strip()
        parsed: Any = {}
        if raw_text:
            try:
                parsed = resp.json()
            except Exception:
                parsed = {"raw_text": raw_text}

        if status_code >= 400:
            err_msg = f"HTTP {status_code}: {raw_text[:400] or 'Empty response'}"
            return {"ok": False, "status_code": status_code, "error": err_msg}

        if isinstance(parsed, dict) and "code" in parsed and str(parsed.get("code")).strip() not in {"1", "200"}:
            err_msg = str(parsed.get("message") or parsed.get("error") or raw_text[:400] or "Base API từ chối yêu cầu")
            return {"ok": False, "status_code": status_code, "error": err_msg}

        return {"ok": 200 <= status_code < 300, "status_code": status_code, "data": parsed}

    try:
        if is_webhook_url:
            res_dict = _parse_resp(_send_safe(target, form_fields))
            if not res_dict["ok"]:
                logger.error(f"❌ [INVENTORY-BASE] {res_dict['error']}")
            return res_dict

        if not form_fields.get("username"):
            msg = (
                "Chưa cấu hình username Base (người tạo/thực thi nhiệm vụ) nên Base trả 'Invalid username'. "
                "Vào Cấu hình Base và nhập username tài khoản Base là thành viên của quy trình."
            )
            return {"ok": False, "status_code": 0, "error": msg, "fatal": True}

        endpoint = f"{BASE_WORKFLOW_API_URL}/job/create"
        now = time.time()

        # Ưu tiên cặp (token, key_name) đã chạy thành công gần đây để bỏ qua bước thử sai
        cached_tok = _working_token_cache.get("token") or ""
        cached_key = _working_token_cache.get("key_name") or ""
        if cached_tok and cached_key and _working_token_cache["expires_at"] > now:
            fast_res = _parse_resp(_send_safe(endpoint, {cached_key: cached_tok, **form_fields}))
            if fast_res["ok"]:
                return fast_res
            raw_fast_err = str(fast_res.get("error") or "")
            if _classify_base_error(raw_fast_err) == "config":
                return {"ok": False, "status_code": 200, "error": _friendly_base_error(raw_fast_err), "fatal": True}
            _working_token_cache["expires_at"] = 0.0

        token_candidates: List[tuple[str, str]] = []
        if target:
            token_candidates.append(("configured_cleaning_token", target))
        for src_name, tok in _get_fallback_workflow_v1_tokens():
            if tok != target:
                token_candidates.append((src_name, tok))

        if not token_candidates:
            msg = "Chưa có Access Token của app Base Workflow trong Cấu hình Base hoặc .env."
            return {"ok": False, "status_code": 0, "error": msg}

        last_error = "Không gọi được Base API"
        attempts = 0

        for token_label, token_val in token_candidates:
            for key_name in ("access_token_v2", "access_token"):
                attempts += 1
                res_dict = _parse_resp(
                    _send_safe(endpoint, {key_name: token_val, **form_fields})
                )
                if res_dict["ok"]:
                    _working_token_cache["token"] = token_val
                    _working_token_cache["key_name"] = key_name
                    _working_token_cache["expires_at"] = time.time() + 300.0
                    return res_dict

                raw_err = str(res_dict.get("error") or last_error)
                last_error = _friendly_base_error(raw_err)
                kind = _classify_base_error(raw_err)
                if kind == "config":
                    logger.error(f"❌ [INVENTORY-BASE] Lỗi cấu hình, dừng thử token: {last_error}")
                    return {"ok": False, "status_code": 200, "error": last_error, "fatal": True}

        logger.error(
            f"❌ [INVENTORY-BASE] Thất bại sau {attempts} lần thử ({len(token_candidates)} token): {last_error}"
        )
        return {"ok": False, "status_code": 200, "error": last_error}
    except Exception as e:
        err_detail = f"{type(e).__name__}: {e}" if str(e) else type(e).__name__
        logger.error(f"❌ [INVENTORY-BASE] Exception khi gọi Base API: {err_detail}", exc_info=True)
        return {"ok": False, "status_code": 0, "error": err_detail}

def _extract_base_job_id(resp_data: Any) -> Optional[str]:
    if not isinstance(resp_data, dict):
        return None
    for key in ("job_id", "id"):
        if resp_data.get(key):
            return str(resp_data[key])
    for nested_key in ("job", "data", "result"):
        nested = resp_data.get(nested_key)
        if isinstance(nested, dict):
            for k in ("job_id", "id"):
                if nested.get(k):
                    return str(nested[k])
    return None


async def _broadcast_ws(event_payload: Dict[str, Any]) -> None:
    if manager is None:
        return
    try:
        await manager.broadcast(event_payload)
    except Exception as exc:
        logger.warning(f"WS broadcast skipped: {exc}")


# ==================== HTML PAGE ROUTES ====================
@router.get("/page", response_class=HTMLResponse)
@page_router.get("/inventory/manage", response_class=HTMLResponse)
async def inventory_admin_page(
    request: Request,
    user: dict = Depends(get_current_user_or_redirect),
):
    allowed = await asyncio.to_thread(
        lambda: bool(
            can_access("inventory_scan", user)
            or can_access("inventory_admin", user)
            or _is_admin_user(user)
        )
    )
    if not allowed:
        return HTMLResponse(
            "⛔ Bạn không có quyền truy cập phân hệ Quản lý Nhập Kho!",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    cfg = await asyncio.to_thread(_get_base_cleaning_config)
    create_target = await asyncio.to_thread(_resolve_base_create_target, cfg)
    user_base_username = await asyncio.to_thread(_resolve_user_base_username, user)
    can_manage = await asyncio.to_thread(
        lambda: _is_admin_user(user) or bool(can_access("inventory_admin", user))
    )
    default_creator = str(cfg.get("creator_username") or cfg.get("username") or "").strip().lstrip("@")
    effective_creator = user_base_username or default_creator
    effective_assignee = str(cfg.get("username") or effective_creator).strip().lstrip("@")

    return templates.TemplateResponse(
        request=request,
        name="inventory_admin.html",
        context={
            "current_user": user,
            "active_page": "inventory_manage",
            "actor_name": _get_actor_name(user),
            "is_admin": _is_admin_user(user),
            "can_manage": can_manage,
            "base_workflow_id": cfg.get("workflow_id", DEFAULT_WORKFLOW_ID),
            "has_base_create_url": bool(create_target),
            "user_base_username": user_base_username,
            "effective_base_creator": effective_creator,
            "effective_base_assignee": effective_assignee,
            "has_base_username": bool(effective_creator),
            "session": getattr(request, "session", {}),
        },
    )


# ==================== API: DANH MỤC MODEL & CONFIG ====================
@router.get("/printers")
async def get_printer_catalog(user: dict = Depends(_require_inventory_user)):
    def _fetch():
        now = time.time()
        if _printers_cache["expires_at"] > now and _printers_cache["data"]:
            printers = list(_printers_cache["data"])
        else:
            printers = []
            try:
                res = _db().table(TABLE_PRINTERS).select("*").limit(500).execute()
                for row in res.data or []:
                    label = (
                        row.get("name")
                        or row.get("model_name")
                        or row.get("ten_may")
                        or row.get("title")
                        or ""
                    ).strip()
                    if label:
                        printers.append({"id": row.get("id"), "name": label})
                printers.sort(key=lambda x: x["name"].lower())
                _printers_cache["data"] = list(printers)
                _printers_cache["expires_at"] = now + 300.0
            except Exception as exc:
                logger.warning(f"Không tải được danh mục {TABLE_PRINTERS}: {exc}")

        rules_map = _load_model_rules_map()
        return {"printers": printers, "rules_map": rules_map}

    data = await asyncio.to_thread(_fetch)
    return {"ok": True, **data}


@router.get("/config")
async def get_base_config(user: dict = Depends(_require_inventory_user)):
    cfg = await asyncio.to_thread(_get_base_cleaning_config)
    own_url = str(cfg.get("webhook_create_url") or "").strip()
    raw_url = own_url or await asyncio.to_thread(_resolve_base_create_target, cfg)
    masked = ""
    if raw_url:
        masked = raw_url[:24] + "..." + raw_url[-6:] if len(raw_url) > 36 else "***"
    user_base_username = await asyncio.to_thread(_resolve_user_base_username, user)
    effective_user = (
        user_base_username
        or (cfg.get("creator_username") or cfg.get("username") or "").strip().lstrip("@")
    )
    return {
        "ok": True,
        "workflow_id": cfg.get("workflow_id", DEFAULT_WORKFLOW_ID),
        "has_create_url": bool(raw_url),
        "masked_create_url": masked,
        # Không trả token/URL plaintext qua API, tránh lộ khóa khi trình duyệt lưu cache hoặc qua XSS
        "webhook_create_url": "",
        "using_fallback_token": bool(raw_url and not own_url),
        "has_shared_secret": bool(cfg.get("shared_secret")),
        "creator_username": cfg.get("creator_username") or "",
        "username": cfg.get("username") or "",
        "failed_reason_id": cfg.get("failed_reason_id") or "",
        "effective_username": effective_user,
        "has_base_username": bool(effective_user),
    }


@router.post("/config/base-url")
async def update_base_config(
    body: BaseConfigUpdateRequest,
    user: dict = Depends(_require_inventory_user),
):
    if not _is_admin_user(user):
        raise HTTPException(status_code=403, detail="Chỉ Quản trị viên mới có quyền cập nhật URL Base.")

    url_val = (body.webhook_create_url or "").strip()
    if url_val:
        if len(url_val) < 10:
            raise HTTPException(status_code=400, detail="Access Token hoặc URL API của Base.vn quá ngắn.")
        _validate_base_create_target(url_val)
    else:
        cfg_now = await asyncio.to_thread(_get_base_cleaning_config, True)
        if not await asyncio.to_thread(_resolve_base_create_target, cfg_now):
            raise HTTPException(status_code=400, detail="Vui lòng nhập Access Token hoặc URL API của Base.vn")

    def _save():
        rows = [
            {
                "key": "base_cleaning_workflow_id",
                "value": str(body.workflow_id),
                "description": "ID quy trình DỌN MÁY Version 2 trên Base.vn",
            },
        ]
        if url_val:
            rows.append(
                {
                    "key": "base_cleaning_webhook_create_url",
                    "value": url_val,
                    "description": "URL API tạo nhiệm vụ mới trên Base Workflow DỌN MÁY Version 2 (19844)",
                }
            )
        if body.failed_reason_id is not None:
            rows.append(
                {
                    "key": "base_cleaning_failed_reason_id",
                    "value": body.failed_reason_id.strip(),
                    "description": "ID lý do thất bại trên Base dùng khi thu hồi thẻ Dọn máy (job/fail)",
                }
            )
        if body.creator_username is not None:
            rows.append(
                {
                    "key": "base_cleaning_creator_username",
                    "value": body.creator_username.strip().lstrip("@"),
                    "description": "Username Base của người tạo nhiệm vụ qua API (creator_username)",
                }
            )
        if body.username is not None:
            rows.append(
                {
                    "key": "base_cleaning_username",
                    "value": body.username.strip().lstrip("@"),
                    "description": "Username Base của người thực thi nhiệm vụ qua API (username)",
                }
            )
        # Chỉ ghi đè secret khi admin thực sự nhập giá trị mới (tránh xóa trắng secret cũ)
        if body.shared_secret is not None and body.shared_secret.strip() != "":
            rows.append(
                {
                    "key": "base_cleaning_shared_secret",
                    "value": body.shared_secret.strip(),
                    "description": "Shared URL secret xác thực webhook từ Base.vn",
                }
            )
        _db().table("system_settings").upsert(rows, on_conflict="key").execute()
        logger.info(
            f"[INVENTORY-BASE] Đã cập nhật {len(rows)} khóa cấu hình Base cleaning bởi {_get_actor_name(user)}"
        )
        _working_token_cache["token"] = ""
        _working_token_cache["key_name"] = ""
        _working_token_cache["expires_at"] = 0.0
        _fallback_tokens_cache["expires_at"] = 0.0
        base_client._cache = None
        refreshed = _get_base_cleaning_config(force_refresh=True)
        resolved_target = _resolve_base_create_target(refreshed)
        return refreshed, bool(resolved_target)

    refreshed_cfg, has_url = await asyncio.to_thread(_save)
    user_base_username = await asyncio.to_thread(_resolve_user_base_username, user)
    effective_user = (
        user_base_username
        or (refreshed_cfg.get("creator_username") or refreshed_cfg.get("username") or "").strip().lstrip("@")
    )
    has_user = bool(effective_user)

    if not has_url:
        return {
            "ok": True,
            "has_create_url": False,
            "has_base_username": has_user,
            "message": "Đã gọi lưu nhưng DB system_settings chưa trả lại token (kiểm tra terminal uvicorn hoặc RLS Supabase).",
        }
    if not has_user:
        return {
            "ok": True,
            "has_create_url": True,
            "has_base_username": False,
            "message": "Đã lưu Token, nhưng chưa có Username Base (cần nhập Username người tạo/thực thi hoặc gắn base_username cho tài khoản).",
        }
    return {
        "ok": True,
        "has_create_url": True,
        "has_base_username": True,
        "message": "Đã lưu cấu hình kết nối Base.vn thành công.",
    }


# ==================== API: DANH SÁCH & LỌC NHẬP KHO ====================
@router.get("/items")
async def list_inventory_items(
    status_filter: str = Query("pending", alias="status"),
    batch_code: Optional[str] = Query(None),
    created_by_name: Optional[str] = Query(None),
    scan_source: Optional[str] = Query(None),
    date_from: Optional[str] = Query(None),
    date_to: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=10, le=200),
    user: dict = Depends(_require_inventory_user),
):
    def _query():
        global _sync_table_has_synced_at
        db = _db()
        now = time.time()

        def _get_counts() -> Dict[str, int]:
            if _counts_cache["expires_at"] > now and _counts_cache["data"]:
                return dict(_counts_cache["data"])
            statuses = ("pending", "verified", "completed", "rejected")

            def _count_one(st: str) -> tuple[str, int]:
                try:
                    c_res = db.table(TABLE_SERIALS).select("id", count="exact").eq("status", st).limit(1).execute()
                    return st, int(c_res.count or 0)
                except Exception:
                    return st, 0

            with ThreadPoolExecutor(max_workers=4) as count_pool:
                c = dict(count_pool.map(_count_one, statuses))
            c["all"] = sum(c[k] for k in statuses)
            _counts_cache["data"] = dict(c)
            _counts_cache["expires_at"] = time.time() + 15.0
            return c

        def _get_batch_codes() -> List[str]:
            if _batches_cache["expires_at"] > now and _batches_cache["data"] is not None:
                return list(_batches_cache["data"])
            codes: List[str] = []
            try:
                b_res = (
                    db.table(TABLE_SERIALS)
                    .select("batch_code")
                    .not_.is_("batch_code", "null")
                    .order("created_at", desc=True)
                    .limit(150)
                    .execute()
                )
                seen_b = set()
                for r in b_res.data or []:
                    bc = str(r.get("batch_code") or "").strip()
                    if bc and bc not in seen_b:
                        seen_b.add(bc)
                        codes.append(bc)
                _batches_cache["data"] = list(codes)
                _batches_cache["expires_at"] = time.time() + 30.0
            except Exception:
                pass
            return codes

        def _get_scanner_names() -> List[str]:
            if _scanners_cache["expires_at"] > now and _scanners_cache["data"] is not None:
                return list(_scanners_cache["data"])
            names: List[str] = []
            try:
                u_res = (
                    db.table(TABLE_SERIALS)
                    .select("created_by_name")
                    .not_.is_("created_by_name", "null")
                    .order("created_at", desc=True)
                    .limit(300)
                    .execute()
                )
                seen_u = set()
                for r in u_res.data or []:
                    uname = str(r.get("created_by_name") or "").strip()
                    if uname and uname not in seen_u:
                        seen_u.add(uname)
                        names.append(uname)
                names.sort(key=lambda s: s.lower())
                _scanners_cache["data"] = list(names)
                _scanners_cache["expires_at"] = time.time() + 30.0
            except Exception:
                pass
            return names

        def _get_main_rows():
            query = db.table(TABLE_SERIALS).select("*", count="exact")
            if status_filter and status_filter != "all" and status_filter in ALLOWED_STATUSES:
                query = query.eq("status", status_filter)
            if batch_code and batch_code.strip():
                query = query.eq("batch_code", batch_code.strip())
            if created_by_name and created_by_name.strip():
                query = query.eq("created_by_name", created_by_name.strip())
            if scan_source and scan_source.strip():
                query = query.eq("scan_source", scan_source.strip())
            if date_from and date_from.strip():
                try:
                    d_from = datetime.strptime(date_from.strip(), "%Y-%m-%d").replace(tzinfo=VN_TZ)
                    query = query.gte("created_at", d_from.astimezone(timezone.utc).isoformat())
                except ValueError:
                    pass
            if date_to and date_to.strip():
                try:
                    d_to = datetime.strptime(date_to.strip(), "%Y-%m-%d").replace(tzinfo=VN_TZ) + timedelta(days=1)
                    query = query.lt("created_at", d_to.astimezone(timezone.utc).isoformat())
                except ValueError:
                    pass
            if q and q.strip():
                safe_q = _safe_search_token(q)
                if safe_q:
                    query = query.or_(f"serial_number.ilike.%{safe_q}%,model_name.ilike.%{safe_q}%")

            offset = (page - 1) * page_size
            res = query.order("created_at", desc=True).range(offset, offset + page_size - 1).execute()
            return (res.data or []), int(res.count or len(res.data or []))

        with ThreadPoolExecutor(max_workers=5) as pool:
            f_rules = pool.submit(_load_model_rules_map)
            f_counts = pool.submit(_get_counts)
            f_batches = pool.submit(_get_batch_codes)
            f_scanners = pool.submit(_get_scanner_names)
            f_rows = pool.submit(_get_main_rows)

            rules_map = f_rules.result()
            counts = f_counts.result()
            batch_codes = f_batches.result()
            scanner_names = f_scanners.result()
            rows, total_filtered = f_rows.result()

        serial_ids = [r["id"] for r in rows if r.get("id")]
        sync_by_serial: Dict[str, List[Dict[str, Any]]] = {}
        if serial_ids:
            sync_cols = "serial_id, part_type, base_job_name, base_job_id, base_stage, is_base_done, counter_date, synced_at, synced_by"
            min_cols = "serial_id, part_type, base_job_name, base_job_id, base_stage, is_base_done, counter_date"
            try:
                if _sync_table_has_synced_at is False:
                    sync_rows = _chunked_in_select(db, TABLE_SYNC, min_cols, "serial_id", serial_ids)
                else:
                    try:
                        sync_rows = _chunked_in_select(db, TABLE_SYNC, sync_cols, "serial_id", serial_ids)
                        sync_rows.sort(key=lambda r: _sort_key_dt(r.get("synced_at")))
                        _sync_table_has_synced_at = True
                    except Exception as sync_exc:
                        if any(k in str(sync_exc) for k in ("synced_at", "PGRST204", "42703")):
                            _sync_table_has_synced_at = False
                        sync_rows = _chunked_in_select(db, TABLE_SYNC, min_cols, "serial_id", serial_ids)
                for sr in sync_rows:
                    sync_by_serial.setdefault(str(sr.get("serial_id")), []).append(sr)
            except Exception as exc:
                logger.warning(f"Chưa truy vấn được {TABLE_SYNC}: {exc}")

        enriched: List[Dict[str, Any]] = []
        for r in rows:
            sid = str(r.get("id"))
            dt_meta = _format_entry_date_meta(r.get("created_at"))
            model_val = (r.get("model_name") or "").strip()
            sync_records = sync_by_serial.get(sid, [])
            if sync_records:
                is_split = any(sr.get("part_type") in ("head", "body") for sr in sync_records)
                counter_val = str(sync_records[0].get("counter_date") or "0")
            else:
                is_split = _detect_default_split(model_val, rules_map)
                counter_val = "0"
            enriched.append(
                {
                    **r,
                    "entry_date_prefix": dt_meta["entry_date_prefix"],
                    "default_counter_date": counter_val,
                    "created_at_vn": dt_meta["created_at_vn"],
                    "default_is_split": is_split,
                    "sync_records": sync_records,
                }
            )

        return {
            "items": enriched,
            "total": total_filtered,
            "page": page,
            "page_size": page_size,
            "counts": counts,
            "batch_codes": batch_codes,
            "scanner_names": scanner_names,
        }

    result = await asyncio.to_thread(_query)
    return {"ok": True, **result}


# ==================== API: CẬP NHẬT ĐƠN LẺ & HÀNG LOẠT ====================
@router.patch("/items/{item_id}")
async def update_single_inventory_item(
    item_id: str,
    body: UpdateSingleItemRequest,
    user: dict = Depends(_require_inventory_user),
):
    actor = _get_actor_name(user)

    def _update():
        db = _db()
        patch_data: Dict[str, Any] = {}
        if body.model_name is not None:
            patch_data["model_name"] = body.model_name.strip() or None
        if body.clear_printer_id:
            patch_data["printer_id"] = None
        elif body.printer_id is not None:
            patch_data["printer_id"] = body.printer_id
        if body.batch_code is not None:
            patch_data["batch_code"] = body.batch_code.strip() or None
        if body.status is not None:
            st = body.status.strip().lower()
            if st not in ALLOWED_STATUSES:
                raise HTTPException(status_code=400, detail=f"Trạng thái không hợp lệ: {st}")
            patch_data["status"] = st

        updated_row = None
        if patch_data:
            res = db.table(TABLE_SERIALS).update(patch_data).eq("id", item_id).execute()
            if not res.data:
                raise HTTPException(status_code=404, detail="Không tìm thấy mã serial trong kho.")
            updated_row = res.data[0]
        else:
            res = db.table(TABLE_SERIALS).select("*").eq("id", item_id).limit(1).execute()
            if not res.data:
                raise HTTPException(status_code=404, detail="Không tìm thấy mã serial trong kho.")
            updated_row = res.data[0]

        if body.remember_split_rule is not None and updated_row.get("model_name"):
            _upsert_model_rule(updated_row["model_name"], body.remember_split_rule, actor)
        _invalidate_inventory_caches(counts=True, batches=True)
        return updated_row

    row = await asyncio.to_thread(_update)
    return {"ok": True, "item": row}


@router.post("/bulk-update")
async def bulk_update_inventory_items(
    body: BulkUpdateItemsRequest,
    user: dict = Depends(_require_inventory_admin_user),
):
    actor = _get_actor_name(user)

    def _bulk():
        db = _db()
        patch_data: Dict[str, Any] = {}
        if body.model_name is not None and body.model_name.strip():
            patch_data["model_name"] = body.model_name.strip()
        if body.clear_printer_id:
            patch_data["printer_id"] = None
        elif body.printer_id is not None:
            patch_data["printer_id"] = body.printer_id
        if body.batch_code is not None:
            patch_data["batch_code"] = body.batch_code.strip() or None
        if body.status is not None:
            st = body.status.strip().lower()
            if st not in ALLOWED_STATUSES:
                raise HTTPException(status_code=400, detail=f"Trạng thái không hợp lệ: {st}")
            patch_data["status"] = st

        updated_count = 0
        if patch_data:
            res = db.table(TABLE_SERIALS).update(patch_data).in_("id", body.ids).execute()
            updated_count = len(res.data or [])

        if body.is_split is not None and body.remember_split_rule:
            if body.model_name and body.model_name.strip():
                _upsert_model_rule(body.model_name.strip(), body.is_split, actor)
            else:
                rows_res = (
                    db.table(TABLE_SERIALS)
                    .select("model_name")
                    .in_("id", body.ids)
                    .execute()
                )
                seen_models = set()
                for r in rows_res.data or []:
                    mn = (r.get("model_name") or "").strip()
                    if mn and mn.lower() not in seen_models:
                        seen_models.add(mn.lower())
                        _upsert_model_rule(mn, body.is_split, actor)
        _invalidate_inventory_caches(counts=True, batches=True)
        return updated_count

    count = await asyncio.to_thread(_bulk)
    return {"ok": True, "updated_count": count}


# ==================== KIỂM SOÁT ĐỒNG BỘ (ĐÃ ĐẨY BASE HAY CHƯA) ====================
PART_TYPE_LABELS = {"head": "Đầu phun", "body": "Cơ máy", "full": "Nguyên chiếc"}


def _fmt_sync_time(raw: Any) -> str:
    if not raw:
        return ""
    try:
        return _parse_vn_datetime(raw).strftime("%d/%m/%Y %H:%M")
    except Exception:
        return str(raw)


def _load_sync_rows(db: Any, serial_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
    """Trả về {serial_id: [bản ghi sync]} cho danh sách serial, mới nhất trước."""
    out: Dict[str, List[Dict[str, Any]]] = {}
    if not serial_ids:
        return out
    data: List[Dict[str, Any]] = []
    try:
        data = _chunked_in_select(db, TABLE_SYNC, "*", "serial_id", serial_ids)
        data.sort(key=lambda r: _sort_key_dt(r.get("synced_at")), reverse=True)
    except Exception as exc:
        logger.warning(f"[INVENTORY-BASE] Không đọc được {TABLE_SYNC}: {exc}")
        return out
    for r in data:
        out.setdefault(str(r.get("serial_id")), []).append(r)
    return out


def _summarize_sync(records: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Tóm tắt trạng thái đồng bộ của 1 serial để cảnh báo trên UI."""
    if not records:
        return {"synced": False, "parts": [], "synced_at": "", "synced_by": ""}

    parts = []
    seen_parts = set()
    for r in records:  # records đã sắp mới nhất trước
        pt = str(r.get("part_type") or "")
        if pt in seen_parts:
            continue
        seen_parts.add(pt)
        parts.append(
            {
                "part_type": pt,
                "label": PART_TYPE_LABELS.get(pt, pt),
                "job_name": r.get("base_job_name") or "",
                "base_job_id": r.get("base_job_id") or "",
                "synced_at": _fmt_sync_time(r.get("synced_at")),
                "synced_by": (r.get("synced_by") or "").strip(),
                "from_db": True,
            }
        )

    latest = records[0]
    return {
        "synced": True,
        "parts": parts,
        "synced_at": _fmt_sync_time(latest.get("synced_at")),
        "synced_at_raw": latest.get("synced_at") or "",
        "synced_by": (latest.get("synced_by") or "").strip(),
        "cards": len(records),
    }


@router.post("/sync-precheck")
async def sync_precheck(body: SyncPrecheckRequest, user: dict = Depends(_require_inventory_user)):
    """Kiểm tra trước khi đẩy: serial/lô nào đã đồng bộ Base rồi, ai đẩy, khi nào."""

    def _run() -> Dict[str, Any]:
        db = _db()
        q = db.table(TABLE_SERIALS).select(
            "id, serial_number, batch_code, model_name, status, created_at"
        )
        if body.ids:
            q = q.in_("id", body.ids)
        elif body.batch_code and body.batch_code.strip():
            q = q.eq("batch_code", body.batch_code.strip())
        else:
            return {"items": [], "batches": [], "summary": {"total": 0, "synced": 0, "clean": 0}}

        rows = (q.limit(500).execute()).data or []
        ids = [str(r["id"]) for r in rows]
        sync_map = _load_sync_rows(db, ids)

        items = []
        batch_stats: Dict[str, Dict[str, Any]] = {}
        synced_total = 0

        for r in rows:
            sid = str(r.get("id"))
            info = _summarize_sync(sync_map.get(sid, []))
            bc = str(r.get("batch_code") or "").strip()
            if info["synced"]:
                synced_total += 1

            items.append(
                {
                    "serial_id": sid,
                    "serial_number": r.get("serial_number"),
                    "model_name": r.get("model_name"),
                    "status": r.get("status"),
                    "status_verified": (r.get("status") or "").strip().lower() in {"verified", "completed"},                    "batch_code": bc,
                    **info,
                }
            )

            if bc:
                st = batch_stats.setdefault(
                    bc,
                    {"batch_code": bc, "total": 0, "synced": 0, "last_synced_at": "", "_last_ts": 0.0, "last_synced_by": ""},
                )
                st["total"] += 1
                if info["synced"]:
                    st["synced"] += 1
                    cur_ts = _sort_key_dt(info.get("synced_at_raw"))
                    if cur_ts >= st["_last_ts"]:
                        st["_last_ts"] = cur_ts
                        st["last_synced_at"] = info.get("synced_at") or ""
                        st["last_synced_by"] = info.get("synced_by") or ""

        return {
            "items": items,
            "batches": sorted(
                batch_stats.values(), key=lambda x: (-x["synced"], x["batch_code"])
            ),
            "summary": {
                "total": len(items),
                "synced": synced_total,
                "clean": len(items) - synced_total,
            },
        }

    data = await asyncio.to_thread(_run)
    return {"ok": True, **data}


@router.get("/sync-batches")
async def list_sync_batches(
    q: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=500),
    user: dict = Depends(_require_inventory_user),
):
    """Danh sách lô đã đẩy Base: số thẻ, số máy, lần cuối, người đẩy."""

    def _run() -> List[Dict[str, Any]]:
        db = _db()
        try:
            try:
                res = (
                    db.table(TABLE_SYNC)
                    .select("serial_id, serial_number, part_type, batch_code, base_job_name, synced_at, synced_by")
                    .order("synced_at", desc=True)
                    .limit(3000)
                    .execute()
                )
            except Exception:
                # Thiếu cột batch_code/synced_by/synced_at trên bảng cũ → đọc tối thiểu.
                res = db.table(TABLE_SYNC).select("*").limit(3000).execute()
        except Exception as exc:
            logger.warning(f"[INVENTORY-BASE] Không đọc được lịch sử đồng bộ: {exc}")
            return []

        keyword = (q or "").strip().lower()
        buckets: Dict[str, Dict[str, Any]] = {}
        for r in res.data or []:
            bc = str(r.get("batch_code") or "").strip() or UNASSIGNED_BATCH_LABEL
            if keyword and keyword not in bc.lower() and keyword not in str(r.get("serial_number") or "").lower():
                continue
            b = buckets.setdefault(
                bc,
                {
                    "batch_code": bc,
                    "cards": 0,
                    "serials": set(),
                    "last_synced_at": "",
                    "_last_ts": 0.0,
                    "last_synced_by": "",
                    "sample_jobs": [],
                },
            )
            b["cards"] += 1
            b["serials"].add(str(r.get("serial_id")))
            raw_ts = r.get("synced_at")
            cur_ts = _sort_key_dt(raw_ts)
            if cur_ts >= b["_last_ts"] and raw_ts:
                b["_last_ts"] = cur_ts
                b["last_synced_at"] = _fmt_sync_time(raw_ts)
                b["last_synced_by"] = (r.get("synced_by") or "").strip()
            if len(b["sample_jobs"]) < 3 and r.get("base_job_name"):
                b["sample_jobs"].append(r["base_job_name"])

        sorted_buckets = sorted(buckets.values(), key=lambda x: x["_last_ts"], reverse=True)[:limit]
        return [
            {
                "batch_code": b["batch_code"],
                "cards": b["cards"],
                "serial_count": len(b["serials"]),
                "last_synced_at": b["last_synced_at"],
                "last_synced_by": b["last_synced_by"],
                "sample_jobs": b["sample_jobs"],
                "withdrawable": b["batch_code"] != UNASSIGNED_BATCH_LABEL,
            }
            for b in sorted_buckets
        ]

    data = await asyncio.to_thread(_run)
    return {"ok": True, "batches": data}


# ==================== API: ĐẨY ĐỒNG BỘ LÊN BASE (WORKFLOW 19844) ====================
@router.post("/sync-base")
async def sync_items_to_base(
    body: SyncBaseBatchRequest,
    user: dict = Depends(_require_inventory_admin_user),
):
    actor = _get_actor_name(user)
    cfg = await asyncio.to_thread(_get_base_cleaning_config)
    create_url = await asyncio.to_thread(_resolve_base_create_target, cfg)
    workflow_id = int(cfg.get("workflow_id") or DEFAULT_WORKFLOW_ID)
    user_base_username = await asyncio.to_thread(_resolve_user_base_username, user)
    default_creator = str(cfg.get("creator_username") or cfg.get("username") or "").strip().lstrip("@")
    base_creator_username = user_base_username or default_creator
    base_assignee_username = str(cfg.get("username") or base_creator_username).strip().lstrip("@")

    if not create_url:
        raise HTTPException(
            status_code=400,
            detail="Chưa cấu hình URL 'API tạo' của Base.vn. Vui lòng bấm nút Cấu hình Base để nhập đường dẫn webhook/create.",
        )

    # Username chỉ bắt buộc khi gọi extapi bằng Access Token (API không có phiên đăng nhập).
    # Nếu cấu hình là Incoming Webhook URL thì Base tự gán người tạo, không cần username.
    is_webhook_mode = create_url.lower().startswith(("http://", "https://"))
    if not is_webhook_mode and not base_creator_username:
        raise HTTPException(
            status_code=400,
            detail=(
                "Đang gọi Base bằng Access Token nên cần username của tài khoản Base đã tạo token "
                "(API không có phiên đăng nhập để Base tự lấy người tạo như trên giao diện). "
                "Mở Cấu hình Base, nhập username vào ô 'Username Base — người tạo nhiệm vụ'."
            ),
        )

    # Khử trùng serial_id ngay trong cùng request
    dedup_items: List[SyncBaseItemInput] = []
    seen_req_ids: set[str] = set()
    for it in body.items:
        if it.serial_id not in seen_req_ids:
            seen_req_ids.add(it.serial_id)
            dedup_items.append(it)

    if claim_serials(seen_req_ids):
        raise HTTPException(
            status_code=409,
            detail="Có mã serial đang được đẩy/thu hồi ở phiên khác, vui lòng đợi xong rồi thử lại.",
        )
    base_linked: Dict[str, List[Dict[str, Any]]] = {}

    def _process_sync() -> Dict[str, Any]:
        db = _db()
        serial_ids = [it.serial_id for it in dedup_items]
        serial_rows = _chunked_in_select(
            db,
            TABLE_SERIALS,
            "id, serial_number, model_name, printer_id, batch_code, status, created_at",
            "id",
            serial_ids,
        )
        serial_map = {str(r["id"]): r for r in serial_rows}

        existing_sync_map: Dict[str, Dict[str, Dict[str, Any]]] = {}
        try:
            try:
                ex_rows = _chunked_in_select(
                    db,
                    TABLE_SYNC,
                    "serial_id, part_type, base_job_name, base_job_id, synced_at, synced_by",
                    "serial_id",
                    serial_ids,
                )
                ex_rows.sort(key=lambda r: _sort_key_dt(r.get("synced_at")), reverse=True)
            except Exception:
                ex_rows = _chunked_in_select(
                    db,
                    TABLE_SYNC,
                    "serial_id, part_type, base_job_name, base_job_id",
                    "serial_id",
                    serial_ids,
                )
            for er in ex_rows:
                sid = str(er.get("serial_id"))
                pt = str(er.get("part_type"))
                bucket = existing_sync_map.setdefault(sid, {})
                if pt not in bucket:
                    bucket[pt] = er
        except Exception as exc:
            raise HTTPException(
                status_code=500,
                detail=f"Bảng public.inventory_base_sync chưa được tạo trên Supabase: {exc}",
            )

        unique_rules: Dict[str, tuple[str, bool]] = {}
        item_plans: List[Dict[str, Any]] = []
        api_tasks: List[Dict[str, Any]] = []

        # Bước 1: Chuẩn bị dữ liệu từng máy và gom rule trùng lặp
        for idx, item in enumerate(dedup_items):
            row = serial_map.get(item.serial_id)
            if not row:
                item_plans.append({"idx": idx, "item": item, "invalid_error": "Không tìm thấy bản ghi trong inventory_serials."})
                continue

            serial_num = str(row.get("serial_number") or "").strip()
            if not serial_num:
                item_plans.append({
                    "idx": idx,
                    "item": item,
                    "serial_num": "",
                    "invalid_error": "Thiếu số Serial. Không thể đẩy lên Base vì webhook không đối chiếu được.",
                })
                continue
            model_name = (item.model_name or row.get("model_name") or "").strip()
            if not model_name:
                item_plans.append({
                    "idx": idx,
                    "item": item,
                    "serial_num": serial_num,
                    "invalid_error": "Thiếu tên Model máy. Vui lòng điền Model trước khi đẩy Base.",
                })
                continue

            linked_jobs_for_item = base_linked.get(item.serial_id) or []
            if any(j.get("status") == "error" for j in linked_jobs_for_item):
                failed_ids = ", ".join(
                    str(j.get("job_id") or "") for j in linked_jobs_for_item if j.get("status") == "error"
                )
                item_plans.append({
                    "idx": idx,
                    "item": item,
                    "serial_num": serial_num,
                    "invalid_error": (
                        f"Đã thấy thẻ trùng trên Base ({failed_ids}) nhưng chưa ghi được liên kết vào App; "
                        "tạm dừng đẩy để tránh tạo thẻ trùng."
                    ),
                })
                continue

            if item.remember_split_rule:
                mk = _normalize_model_key(model_name)
                if mk:
                    unique_rules[mk] = (model_name, bool(item.is_split))

            dt_meta = _format_entry_date_meta(row.get("created_at"))
            prefix = dt_meta["entry_date_prefix"]
            counter_date = (item.counter_date if item.counter_date is not None else "0").strip()

            if item.is_split:
                parts_to_create = [
                    ("head", f"{prefix} {model_name} ( Đầu phun )"),
                    ("body", f"{prefix} {model_name} ( Cơ máy )"),
                ]
            else:
                parts_to_create = [("full", f"{prefix} {model_name}")]

            existing_parts = existing_sync_map.get(item.serial_id, {})
            already_parts: List[Dict[str, Any]] = []
            skipped_cards: List[Dict[str, Any]] = []
            item_api_tasks: List[Dict[str, Any]] = []

            for part_type, job_name in parts_to_create:
                prev = _has_blocking_sync(existing_parts, part_type)
                if prev:
                    already_parts.append({
                        "part_type": part_type,
                        "label": PART_TYPE_LABELS.get(part_type, part_type),
                        "job_name": prev.get("base_job_name") or job_name,
                        "base_job_id": prev.get("base_job_id") or "",
                        "synced_at": _fmt_sync_time(prev.get("synced_at")),
                        "synced_by": (prev.get("synced_by") or "").strip(),
                    })
                    skipped_cards.append({
                        "part_type": part_type,
                        "job_name": prev.get("base_job_name", job_name),
                        "base_job_id": prev.get("base_job_id"),
                        "skipped": True,
                        "already_synced": True,
                    })
                else:
                    task = {
                        "part_type": part_type,
                        "job_name": job_name,
                        "prefix": prefix,
                        "counter_date": counter_date,
                        "serial_id": item.serial_id,
                        "serial_num": serial_num,
                        "batch_code": (item.batch_code or row.get("batch_code") or "").strip() or None,
                        "payload": {
                            "name": job_name,
                            "title": job_name,
                            "workflow_id": workflow_id,
                            "serial_id": item.serial_id,
                            "serial_number": serial_num,
                            "Số serial:": serial_num,
                            "counter_date": counter_date,
                            "Bộ đếm": counter_date,
                            "part_type": part_type,
                            "model_name": model_name,
                            "batch_code": (item.batch_code or row.get("batch_code") or "").strip(),
                            "created_by_name": actor,
                            "creator_username": base_creator_username,
                            "username": base_assignee_username,
                        },
                        "resp": None,
                    }
                    item_api_tasks.append(task)
                    api_tasks.append(task)

            item_plans.append({
                "idx": idx,
                "item": item,
                "row": row,
                "serial_num": serial_num,
                "model_name": model_name,
                "already_parts": already_parts,
                "skipped_cards": skipped_cards,
                "api_tasks": item_api_tasks,
            })

        # Lưu rule model duy nhất 1 lần cho mỗi model
        for raw_model, split_flag in unique_rules.values():
            _upsert_model_rule(raw_model, split_flag, actor)

        # Bước 2: Gọi API Base song song (tối đa 6 luồng) dùng chung HTTP connection pool
        fatal_event = threading.Event()
        fatal_reason_holder: List[str] = []
        ca_bundle: Any = certifi.where() if certifi is not None else True

        if api_tasks:
            limits = httpx.Limits(max_connections=8, max_keepalive_connections=8)
            with httpx.Client(timeout=18, verify=ca_bundle, limits=limits) as shared_client:
                def _run_one_task(t: Dict[str, Any]) -> None:
                    if fatal_event.is_set():
                        t["resp"] = {"ok": False, "error": "Dừng do lỗi cấu hình trước đó.", "aborted": True}
                        return
                    resp = _post_to_base_webhook(create_url, t["payload"], timeout=18, client=shared_client)
                    t["resp"] = resp
                    if not resp.get("ok") and resp.get("fatal"):
                        if not fatal_reason_holder:
                            fatal_reason_holder.append(str(resp.get("error") or "Lỗi cấu hình Base"))
                        fatal_event.set()

                with ThreadPoolExecutor(max_workers=6) as api_pool:
                    list(api_pool.map(_run_one_task, api_tasks))

        # Bước 3: Tổng hợp kết quả và gom các bản ghi cần ghi vào DB
        results: List[Dict[str, Any]] = []
        success_count = 0
        failed_count = 0
        skipped_count = 0
        sync_rows_to_insert: List[Dict[str, Any]] = []
        serials_to_verify_only: List[str] = []
        serials_with_custom_patch: List[tuple[str, Dict[str, Any]]] = []

        for plan in item_plans:
            item: SyncBaseItemInput = plan["item"]
            if plan.get("invalid_error"):
                failed_count += 1
                results.append({
                    "serial_id": item.serial_id,
                    "serial_number": plan.get("serial_num", ""),
                    "ok": False,
                    "error": plan["invalid_error"],
                })
                continue

            row = plan["row"]
            serial_num = plan["serial_num"]
            model_name = plan["model_name"]
            already_parts = plan["already_parts"]
            created_cards = list(plan["skipped_cards"])
            item_errors: List[str] = []
            item_ok = True
            created_any = False

            for t in plan["api_tasks"]:
                resp = t.get("resp") or {"ok": False, "error": "Không có phản hồi từ Base"}
                if not resp.get("ok"):
                    item_ok = False
                    item_errors.append(f"[{t['part_type']}] {resp.get('error', 'Lỗi gọi API Base')}")
                    continue

                created_any = True
                base_job_id = _extract_base_job_id(resp.get("data"))
                sync_rows_to_insert.append({
                    "serial_id": item.serial_id,
                    "serial_number": serial_num,
                    "part_type": t["part_type"],
                    "base_workflow_id": workflow_id,
                    "base_job_id": base_job_id,
                    "base_job_name": t["job_name"],
                    "entry_date_prefix": t["prefix"],
                    "counter_date": t["counter_date"],
                    "base_stage": "Tiếp Nhận Thiết Bị",
                    "is_base_done": False,
                    "is_base_failed": False,
                    "kanban_confirmed": False,
                    "batch_code": t["batch_code"],
                    "synced_by": actor,
                    "raw_base_response": resp.get("data") if isinstance(resp.get("data"), dict) else None,
                })
                created_cards.append({
                    "part_type": t["part_type"],
                    "job_name": t["job_name"],
                    "base_job_id": base_job_id,
                    "skipped": False,
                })

            cur_status = str(row.get("status") or "").strip().lower()
            can_promote_to_verified = cur_status == "pending"

            if item_ok and created_any:
                success_count += 1
                if item.printer_id is not None or item.batch_code is not None or (row.get("model_name") or "").strip() != model_name:
                    serial_patch: Dict[str, Any] = {"model_name": model_name}
                    if can_promote_to_verified:
                        serial_patch["status"] = "verified"
                    if item.printer_id is not None:
                        serial_patch["printer_id"] = item.printer_id
                    if item.batch_code is not None:
                        serial_patch["batch_code"] = item.batch_code.strip() or None
                    serials_with_custom_patch.append((item.serial_id, serial_patch))
                elif can_promote_to_verified:
                    serials_to_verify_only.append(item.serial_id)

                results.append({
                    "serial_id": item.serial_id,
                    "serial_number": serial_num,
                    "ok": True,
                    "cards": created_cards,
                    "already_parts": already_parts,
                    "warnings": [],
                })
            elif item_ok:
                skipped_count += 1
                if can_promote_to_verified:
                    serials_to_verify_only.append(item.serial_id)
                found_jobs = base_linked.get(item.serial_id) or []
                matched_on_base = any(j.get("status") == "linked" for j in found_jobs)
                results.append({
                    "serial_id": item.serial_id,
                    "serial_number": serial_num,
                    "ok": True,
                    "skipped": True,
                    "already_synced": True,
                    "base_matched": matched_on_base,
                    "cards": created_cards,
                    "already_parts": already_parts,
                    "message": (
                        "Thẻ đã tồn tại sẵn trên Base và vừa được đồng bộ vào App, không tạo thẻ mới."
                        if matched_on_base
                        else "Đơn đã được đồng bộ Base trước đó, bỏ qua để tránh tạo thẻ trùng."
                    ),
                    "warnings": [],
                })
            else:
                failed_count += 1
                results.append({
                    "serial_id": item.serial_id,
                    "serial_number": serial_num,
                    "ok": False,
                    "cards": created_cards,
                    "already_parts": already_parts,
                    "error": "; ".join(item_errors),
                    "warnings": [],
                })

        # Bước 4: Bulk insert/upsert inventory_base_sync (chống đụng 23505 với webhook bắn về sớm)
        db_warnings: List[str] = []
        if sync_rows_to_insert:
            try:
                db.table(TABLE_SYNC).insert(sync_rows_to_insert).execute()
            except Exception:
                for sr in sync_rows_to_insert:
                    try:
                        _insert_sync_row(db, sr)
                    except Exception as exc:
                        bjid = sr.get("base_job_id")
                        if bjid and _is_duplicate_err(exc):
                            try:
                                # Webhook đã chèn sẵn dòng tối thiểu -> cập nhật bù metadata (batch, job_name, synced_by)
                                meta_upd = {
                                    k: v for k, v in sr.items()
                                    if k in ("base_job_name", "entry_date_prefix", "counter_date", "batch_code", "synced_by", "base_workflow_id", "raw_base_response")
                                }
                                db.table(TABLE_SYNC).update(meta_upd).eq("base_job_id", str(bjid)).execute()
                            except Exception as upd_exc:
                                logger.warning(f"[INVENTORY-BASE] Không cập nhật bù được job={bjid}: {upd_exc}")
                        else:
                            db_warnings.append(f"Đã tạo thẻ trên Base ({sr.get('serial_number')}) nhưng lỗi ghi DB: {exc}")

        for i in range(0, len(serials_to_verify_only), QUERY_CHUNK_SIZE):
            chunk = serials_to_verify_only[i:i + QUERY_CHUNK_SIZE]
            db.table(TABLE_SERIALS).update({"status": "verified"}).in_("id", chunk).eq("status", "pending").execute()

        if serials_with_custom_patch:
            def _patch_one_serial(pair: tuple[str, Dict[str, Any]]) -> None:
                db.table(TABLE_SERIALS).update(pair[1]).eq("id", pair[0]).execute()

            with ThreadPoolExecutor(max_workers=6) as patch_pool:
                list(patch_pool.map(_patch_one_serial, serials_with_custom_patch))

        if db_warnings:
            for r_item in results:
                if r_item.get("ok"):
                    r_item["warnings"] = db_warnings

        _invalidate_inventory_caches(counts=True, batches=True)
        out: Dict[str, Any] = {
            "success_count": success_count,
            "failed_count": failed_count,
            "skipped_count": skipped_count,
            "results": results,
        }
        if fatal_reason_holder:
            out["config_error"] = fatal_reason_holder[0]
        return out

    def _release_claim(_fut: Any = None) -> None:
        release_serials(seen_req_ids)
        if _fut is not None and not _fut.cancelled():
            _fut.exception()  # đánh dấu đã đọc lỗi, tránh cảnh báo "never retrieved" nếu request bị hủy

    claim_transferred = False
    try:
        # Đối chiếu trực tiếp Base theo serial: thẻ đã có (kể cả import Excel ngoài App) sẽ được liên kết, không tạo trùng
        base_linked = await _link_existing_base_cards(list(seen_req_ids), actor)
        worker = asyncio.ensure_future(asyncio.to_thread(_process_sync))
        worker.add_done_callback(_release_claim)
        claim_transferred = True
        # shield: nếu request bị hủy giữa chừng, tiến trình ghi vẫn chạy nốt và chỉ nhả khóa khi xong
        summary = await asyncio.shield(worker)
    finally:
        if not claim_transferred:
            _release_claim()

    _invalidate_inventory_caches(counts=True, batches=True)
    if summary["success_count"] > 0 or any(r.get("base_matched") for r in summary["results"]):
        await _broadcast_ws(
            {
                "type": "inventory_base_synced",
                "success_count": summary["success_count"],
                "actor": actor,
            }
        )

    return {"ok": True, **summary}


async def _link_existing_base_cards(serial_ids: List[str], actor: str) -> Dict[str, List[Dict[str, Any]]]:
    """Đối chiếu Base theo serial của các đơn sắp đẩy; trả {serial_id: [thẻ đã có trên Base]}."""
    db = _db()
    rows = await asyncio.to_thread(
        _chunked_in_select, db, TABLE_SERIALS, "id, serial_number, status, batch_code, model_name", "id", serial_ids
    )
    try:
        res = await reconcile_inventory_with_base(
            db, actor=actor, serial_rows=rows, wait=True, already_claimed=True
        )
    except BaseScanError as exc:
        if exc.unavailable:
            logger.warning(f"[INVENTORY-BASE] Bỏ qua đối chiếu Base trước khi đẩy: {exc}")
            return {}
        raise HTTPException(
            status_code=502,
            detail=f"Không đối chiếu được với Base nên chưa đẩy để tránh tạo thẻ trùng: {exc}",
        )
    return res.get("serial_jobs") or {}


# ==================== API: ĐỐI SOÁT TOÀN BỘ VỚI BASE ====================
@router.post("/reconcile-base")
async def reconcile_base(
    body: Optional[ReconcileBaseRequest] = None,
    user: dict = Depends(_require_inventory_admin_user),
):
    """Đối soát toàn bộ đơn pending với thẻ trên Base #19844 (kể cả thẻ import Excel/CSV trực tiếp)."""
    actor = _get_actor_name(user)
    batch_code = (body.batch_code if body else None) or None
    try:
        result = await reconcile_inventory_with_base(_db(), actor=actor, batch_code=batch_code)
    except ReconcileBusy as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except BaseScanError as exc:
        raise HTTPException(status_code=400 if exc.unavailable else 502, detail=str(exc))

    result.pop("serial_jobs", None)
    _invalidate_inventory_caches(counts=True, batches=True)
    if result["matched_jobs"] > 0 or result["affected_items"] > 0:
        await _broadcast_ws({"type": "inventory_base_reconciled", "linked_serials": result["linked_serials"], "actor": actor})
    return result


# ==================== API: THU HỒI THEO LÔ ====================
@router.get("/withdraw-batch/preview")
async def preview_withdraw_batch(
    batch_code: str = Query(..., min_length=1, max_length=50),
    user: dict = Depends(_require_inventory_admin_user),
):
    """Xem trước các thẻ Base sẽ bị thu hồi trong một lô và trạng thái cấu hình lý do thất bại."""
    try:
        plan = await plan_batch_withdrawal(_db(), batch_code)
    except WithdrawError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))

    cfg = await asyncio.to_thread(_get_base_cleaning_config)
    reason: Dict[str, Any] = {"id": "", "source": "", "options": []}
    if plan["jobs"]:
        reason = await resolve_failed_reason(cfg.get("failed_reason_id") or "")
    data = preview_payload(plan)
    data.update(
        {
            "confirmation_text": WITHDRAW_CONFIRMATION,
            "failed_reason_ready": bool(reason["id"]),
            "failed_reason_source": reason["source"],
            "failed_reason_options": reason["options"],
        }
    )
    return {"ok": True, **data}


@router.post("/withdraw-batch")
async def withdraw_sync_batch(
    body: WithdrawBatchRequest,
    user: dict = Depends(_require_inventory_admin_user),
):
    """Thu hồi toàn bộ thẻ Base của một lô đã đẩy (Base chỉ hỗ trợ đánh dấu thất bại qua job/fail)."""
    if body.confirmation.strip().upper() != WITHDRAW_CONFIRMATION:
        raise HTTPException(status_code=400, detail=f"Vui lòng gõ '{WITHDRAW_CONFIRMATION}' để xác nhận thu hồi.")

    actor = _get_actor_name(user)
    cfg = await asyncio.to_thread(_get_base_cleaning_config)
    base_username = await asyncio.to_thread(_resolve_user_base_username, user)
    base_username = base_username or str(cfg.get("creator_username") or cfg.get("username") or "").strip().lstrip("@")

    try:
        result = await withdraw_batch(
            _db(),
            batch_code=body.batch_code,
            actor=actor,
            base_username=base_username,
            configured_reason_id=cfg.get("failed_reason_id") or "",
            requested_reason_id=body.failed_reason_id or "",
        )
    except WithdrawError as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))

    _invalidate_inventory_caches(counts=True, batches=True)
    if result["withdrawn_jobs"] > 0 or result["already_withdrawn"] > 0:
        await _broadcast_ws(
            {
                "type": "inventory_base_withdrawn",
                "batch_code": result["batch_code"],
                "withdrawn_jobs": result["withdrawn_jobs"],
                "actor": actor,
            }
        )
    return result


# ==================== API: XUẤT EXCEL CHUẨN MẪU IMPORT BASE ====================
@router.post("/export-base-excel")
async def export_base_import_excel(
    body: ExportExcelRequest,
    user: dict = Depends(_require_inventory_admin_user),
):
    if openpyxl is None:
        raise HTTPException(status_code=500, detail="Server chưa cài thư viện openpyxl.")

    def _build_excel() -> io.BytesIO:
        db = _db()
        rules_map = _load_model_rules_map()
        if body.ids is not None:
            if not body.ids:
                raise HTTPException(status_code=400, detail="Chưa chọn dòng nào để xuất Excel.")
            rows = _chunked_in_select(db, TABLE_SERIALS, "*", "id", body.ids)
            rows.sort(key=lambda r: _sort_key_dt(r.get("created_at")), reverse=True)
        else:
            query = db.table(TABLE_SERIALS).select("*")
            if body.status and body.status != "all" and body.status in ALLOWED_STATUSES:
                query = query.eq("status", body.status)
            if body.batch_code and body.batch_code.strip():
                query = query.eq("batch_code", body.batch_code.strip())
            if body.created_by_name and body.created_by_name.strip():
                query = query.eq("created_by_name", body.created_by_name.strip())
            if body.scan_source and body.scan_source.strip():
                query = query.eq("scan_source", body.scan_source.strip())
            if body.date_from and body.date_from.strip():
                try:
                    d_from = datetime.strptime(body.date_from.strip(), "%Y-%m-%d").replace(tzinfo=VN_TZ)
                    query = query.gte("created_at", d_from.astimezone(timezone.utc).isoformat())
                except ValueError:
                    pass
            if body.date_to and body.date_to.strip():
                try:
                    d_to = datetime.strptime(body.date_to.strip(), "%Y-%m-%d").replace(tzinfo=VN_TZ) + timedelta(days=1)
                    query = query.lt("created_at", d_to.astimezone(timezone.utc).isoformat())
                except ValueError:
                    pass
            if body.q and body.q.strip():
                safe_q = _safe_search_token(body.q)
                if safe_q:
                    query = query.or_(f"serial_number.ilike.%{safe_q}%,model_name.ilike.%{safe_q}%")
            res = query.order("created_at", desc=True).limit(500).execute()
            rows = res.data or []

        wb = openpyxl.Workbook()
        ws_base = wb.active
        ws_base.title = "Exported file"

        ws_ref = wb.create_sheet(title="Doi_Soat_Kho")

        base_header_fill = PatternFill(start_color="333333", end_color="333333", fill_type="solid")
        ref_header_fill = PatternFill(start_color="0F172A", end_color="0F172A", fill_type="solid")
        header_font = Font(name="Calibri", size=10, bold=True, color="FFFFFF")
        cell_font = Font(name="Calibri", size=10)
        thin_border = Border(
            left=Side(style="thin", color="CBD5E1"),
            right=Side(style="thin", color="CBD5E1"),
            top=Side(style="thin", color="CBD5E1"),
            bottom=Side(style="thin", color="CBD5E1"),
        )

        # Sheet 1: Đúng 20 cột chuẩn file mẫu Import Base.vn (quy trình 19844)
        base_headers = [
            "Ngày tạo",
            "Người tạo",
            "Giao cho",
            "Tên nhiệm vụ (*)",
            "Nội dung",
            "Người theo dõi",
            "Giai đoạn (*)",
            "Trạng thái",
            "Nhãn",
            "Lý do thất bại",
            "Thời gian hoàn thành",
            "Thời gian cập nhật",
            "Số serial: (*)",
            "Năm sản xuất",
            "Sản phẩm OK cần dọn",
            "Ghi chú Khác",
            "Counter",
            "Ghi chú hoàn thành",
            "Hình ảnh",
            "Ghi Chú Thất Bại",
        ]
        ws_base.append(base_headers)
        for col_idx in range(1, len(base_headers) + 1):
            c = ws_base.cell(row=1, column=col_idx)
            c.fill = base_header_fill
            c.font = header_font
            c.alignment = Alignment(horizontal="center", vertical="center")
            c.border = thin_border

        # Sheet 2: Đối soát nội bộ kho
        ref_headers = [
            "Số serial",
            "Model máy",
            "Quy cách Base",
            "Mã lô (Batch)",
            "Ngày nhập kho (UTC+7)",
            "Counter",
            "Người quét",
            "Trạng thái",
        ]
        ws_ref.append(ref_headers)
        for col_idx in range(1, len(ref_headers) + 1):
            c = ws_ref.cell(row=1, column=col_idx)
            c.fill = ref_header_fill
            c.font = header_font
            c.alignment = Alignment(horizontal="center", vertical="center")
            c.border = thin_border

        base_row_idx = 2
        ref_row_idx = 2
        for r in rows:
            sid = str(r.get("id"))
            serial_num = str(r.get("serial_number") or "").strip()
            model_name = (body.model_map.get(sid) or r.get("model_name") or "Chưa rõ model").strip()
            batch_code = str(r.get("batch_code") or "").strip()
            dt_meta = _format_entry_date_meta(r.get("created_at"))
            prefix = dt_meta["entry_date_prefix"]
            raw_counter = str(body.counter_map.get(sid, "0")).strip()
            counter_val = int(raw_counter) if raw_counter.isdigit() else (raw_counter or 0)

            if sid in body.split_map:
                is_split = bool(body.split_map[sid])
            else:
                is_split = _detect_default_split(model_name, rules_map)

            if is_split:
                job_titles = [
                    f"{prefix} {model_name} ( Đầu phun )",
                    f"{prefix} {model_name} ( Cơ máy )",
                ]
            else:
                job_titles = [f"{prefix} {model_name}"]

            for jt in job_titles:
                base_row = [""] * len(base_headers)
                base_row[3] = _sanitize_excel_cell(jt)          # D: Tên nhiệm vụ (*)
                base_row[6] = "Tiếp Nhận Thiết Bị"              # G: Giai đoạn (*)
                base_row[12] = _sanitize_excel_cell(serial_num) # M: Số serial: (*)
                base_row[15] = _sanitize_excel_cell(batch_code) # P: Ghi chú Khác
                base_row[16] = _sanitize_excel_cell(counter_val)# Q: Counter
                ws_base.append(base_row)

                for c_i in range(1, len(base_headers) + 1):
                    cell = ws_base.cell(row=base_row_idx, column=c_i)
                    cell.font = cell_font
                    cell.border = thin_border
                    if c_i in (13, 17):
                        cell.number_format = "@"
                base_row_idx += 1

            ws_ref.append(
                [
                    serial_num,
                    model_name,
                    "Tách Đầu phun & Cơ máy (2 thẻ)" if is_split else "Nguyên chiếc (1 thẻ)",
                    batch_code,
                    dt_meta["created_at_vn"],
                    counter_val,
                    r.get("created_by_name") or "",
                    r.get("status") or "pending",
                ]
            )
            for c_i in range(1, len(ref_headers) + 1):
                cell = ws_ref.cell(row=ref_row_idx, column=c_i)
                cell.font = cell_font
                cell.border = thin_border
            ref_row_idx += 1

        for idx in range(1, len(base_headers) + 1):
            col_letter = openpyxl.utils.get_column_letter(idx)
            ws_base.column_dimensions[col_letter].width = 20
        ws_base.column_dimensions["D"].width = 42
        ws_base.column_dimensions["G"].width = 24
        ws_base.column_dimensions["M"].width = 24
        ws_base.freeze_panes = "A2"

        ref_widths = [22, 30, 30, 18, 22, 16, 22, 14]
        for idx, w in enumerate(ref_widths, start=1):
            col_letter = openpyxl.utils.get_column_letter(idx)
            ws_ref.column_dimensions[col_letter].width = w
        ws_ref.freeze_panes = "A2"

        stream = io.BytesIO()
        wb.save(stream)
        stream.seek(0)
        return stream

    excel_stream = await asyncio.to_thread(_build_excel)
    ts_str = datetime.now(VN_TZ).strftime("%Y%m%d_%H%M")
    filename = f"Import_DonMay_Base19844_{ts_str}.xlsx"
    return StreamingResponse(
        excel_stream,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )