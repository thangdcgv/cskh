import base64
import logging
import os
import re
import uuid
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from fastapi import APIRouter, Depends, Form, Request, status
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from starlette.concurrency import run_in_threadpool

from database import settings, supabase, supabase_admin

logger = logging.getLogger(__name__)
router = APIRouter(prefix="", tags=["Authentication"])

APP_CODE = os.getenv("APP_CODE", "REPAIR")
SUPER_ADMIN_ROLES = {"super admin", "system admin"}
DEPARTMENT_LANDING_ROUTES: Dict[str, str] = {
    "GN": "/inventory/manage",     # Giao nhận -> Quản lý nhập kho
    "KTDM": "/inventory/manage",   # Kỹ thuật dọn máy -> Quản lý nhập kho
    "KTSC": "/",                   # Kỹ thuật sửa chữa -> Quy trình / Tiếp nhận
    "KTLD": "/",                   # Kỹ thuật lắp đặt
    "KD": "/",                     # Kinh doanh
    "CSKH": "/",                   # Chăm sóc khách hàng
    "KT": "/",                     # Kế toán
    "ALL": "/",                    # Quản trị hệ thống
}


def get_default_landing_url(user: Optional[Dict[str, Any]]) -> str:
    """Xác định trang mặc định theo phòng ban/vai trò, có kiểm tra quyền truy cập."""
    if not user or not isinstance(user, dict):
        return "/"

    role = _normalize_role(user.get("role"))
    dept = str(user.get("department") or "").strip().upper()

    # Quản trị cấp cao vào tổng quan mặc định
    if role in SUPER_ADMIN_ROLES or dept == "ALL":
        return "/"

    target_url = DEPARTMENT_LANDING_ROUTES.get(dept, "/")

    # Kiểm tra quyền thực tế trước khi điều hướng để tránh dính 403
    if target_url == "/inventory/manage":
        try:
            from routers.permissions import can_access
            if (
                can_access("inventory_admin", user)
                or can_access("inventory_scan", user)
                or role == "super admin"
            ):
                return "/inventory/manage"
        except Exception:
            pass
        return "/"

    return target_url

BASE_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = (
    BASE_DIR.parent / "templates"
    if (BASE_DIR.parent / "templates").exists()
    else BASE_DIR / "templates"
)

try:
    from templates_config import templates
except ImportError:
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

DEVICE_TYPE_DESKTOP = "desktop"
DEVICE_TYPE_MOBILE = "mobile"


# =========================================================
# EXCEPTION TÙY CHỈNH
# =========================================================
class AuthRequiredError(Exception):
    def __init__(self, reason: str = "unauthenticated"):
        self.reason = reason
        super().__init__(reason)


class DatabaseConnectionError(Exception):
    pass


class AccountLookupError(Exception):
    """Lỗi nghiệp vụ khi tra cứu tài khoản qua SĐT/Email."""
    pass


# =========================================================
# HELPERS
# =========================================================
def _normalize_role(raw_role: Any) -> str:
    return str(raw_role or "user").strip().lower().replace("_", " ")


def normalize_phone(raw_phone: Optional[str]) -> str:
    """Chuẩn hóa SĐT Việt Nam về dạng 0xxxxxxxxx (bỏ khoảng trắng, dấu chấm, gạch ngang, +84/84)."""
    if not raw_phone:
        return ""
    cleaned = re.sub(r"[\s\.\-\(\)]", "", str(raw_phone).strip())
    if cleaned.startswith("+84"):
        cleaned = "0" + cleaned[3:]
    elif cleaned.startswith("84") and len(cleaned) >= 10:
        cleaned = "0" + cleaned[2:]
    return cleaned


def decode_password_payload(payload: Optional[str], nonce: Optional[str]) -> str:
    """Giải mã mật khẩu đã được mã hóa động từ form đăng nhập."""
    if not payload or not nonce:
        return ""
    try:
        raw_bytes = base64.b64decode(payload)
        key_bytes = nonce.encode("utf-8")
        decoded = bytes(
            raw_bytes[i] ^ key_bytes[i % len(key_bytes)]
            for i in range(len(raw_bytes))
        )
        return decoded.decode("utf-8")
    except Exception:
        return ""


async def resolve_login_email(identifier: str) -> str:
    """
    Phân giải SĐT hoặc Email thành Email định danh Supabase Auth:
    - Nếu chứa '@': trả về email đã chuẩn hóa chữ thường.
    - Nếu là SĐT: tra cứu trong bảng quan_tri_vien.
    """
    ident = str(identifier or "").strip()
    if not ident:
        raise AccountLookupError("Vui lòng nhập Số điện thoại hoặc Email.")

    if "@" in ident:
        return ident.lower()

    phone_clean = normalize_phone(ident)
    if not phone_clean.isdigit() or not (9 <= len(phone_clean) <= 11):
        raise AccountLookupError("Số điện thoại không hợp lệ.")

    phone_candidates = [phone_clean]
    if phone_clean.startswith("0"):
        phone_candidates.append("+84" + phone_clean[1:])

    db_client = supabase_admin or supabase

    def _query_by_phone():
        res = (
            db_client.table("quan_tri_vien")
            .select("email, ho_ten, so_dien_thoai")
            .in_("so_dien_thoai", phone_candidates)
            .execute()
        )
        rows = res.data if res and res.data else []
        if rows:
            return rows

        fallback = (
            db_client.table("quan_tri_vien")
            .select("email, ho_ten, so_dien_thoai")
            .ilike("so_dien_thoai", f"%{phone_clean[-7:]}%")
            .execute()
        )
        fb_rows = fallback.data if fallback and fallback.data else []
        return [
            r for r in fb_rows
            if normalize_phone(r.get("so_dien_thoai")) == phone_clean
        ]

    records = await run_in_threadpool(_query_by_phone)

    if not records:
        raise AccountLookupError("Số điện thoại chưa được liên kết với tài khoản nào.")
    if len(records) > 1:
        raise AccountLookupError("Số điện thoại đang trùng trên nhiều tài khoản. Vui lòng liên hệ Quản trị viên.")

    linked_email = str(records[0].get("email") or "").strip().lower()
    if not linked_email:
        raise AccountLookupError("Tài khoản này chưa có email định danh để xác thực.")

    return linked_email


def _create_isolated_auth_client():
    """Tạo client tạm cho thao tác Auth để không làm bẩn JWT của global `supabase` client."""
    try:
        from supabase import create_client

        url = getattr(settings, "SUPABASE_URL", "") or os.getenv("SUPABASE_URL", "")
        anon_key = (
            getattr(settings, "SUPABASE_ANON_KEY", "")
            or getattr(settings, "SUPABASE_KEY", "")
            or os.getenv("SUPABASE_ANON_KEY", "")
            or os.getenv("SUPABASE_KEY", "")
        )
        if url and anon_key:
            return create_client(url, anon_key)
    except Exception as e:
        logger.debug(f"Dùng fallback global supabase auth client: {e}")
    return supabase


def render_template(request: Request, name: str, context: Optional[dict] = None, status_code: int = 200):
    ctx = {
        "session": request.session,
        "current_user": extract_user_from_session(request),
    }
    if context:
        ctx.update(context)
    return templates.TemplateResponse(
        request=request, name=name, context=ctx, status_code=status_code
    )


def is_valid_password(password: str) -> Tuple[bool, Optional[str]]:
    if not password:
        return False, "Mật khẩu không được để trống."
    if len(password) < 8:
        return False, "Mật khẩu phải có ít nhất 8 ký tự."
    return True, None


def detect_device_type(user_agent: str) -> str:
    ua = (user_agent or "").lower()
    mobile_keywords = [
        "android", "iphone", "ipad", "ipod", "mobile",
        "webos", "blackberry", "windows phone", "tablet",
    ]
    return DEVICE_TYPE_MOBILE if any(k in ua for k in mobile_keywords) else DEVICE_TYPE_DESKTOP


def extract_user_from_session(request: Request) -> Optional[Dict[str, Any]]:
    user_id = request.session.get("user_id")
    session_token = request.session.get("session_token")
    if not user_id or not session_token:
        return None

    role = _normalize_role(request.session.get("role", "user"))
    dept = str(request.session.get("department") or "").strip().upper()
    # Super Admin is no longer department-agnostic; preserve their assigned
    # department so workflow permissions can scope them like other users.
    # System Admin remains the sole global exception.
    if role == "system admin":
        dept = "ALL"

    ho_ten = request.session.get("ho_ten", "Quản trị viên")
    user_email = request.session.get("user_email", "")
    return {
        "auth_id": str(user_id),
        "id": str(user_id),
        "email": user_email,
        "user_email": user_email,
        "username": request.session.get("username", ""),
        "base_username": str(request.session.get("base_username") or "").strip().lstrip("@"),
        "ho_ten": ho_ten,
        "name": ho_ten,
        "role": role,
        "department": dept,
        "access_token": request.session.get("access_token"),
        "session_token": session_token,
        "device_type": request.session.get("device_type"),
    }


async def verify_active_session(user_id: str, session_token: str) -> bool:
    db_client = supabase_admin or supabase

    def _check():
        res = (
            db_client.table("user_sessions")
            .select("id")
            .eq("user_id", user_id)
            .eq("app_code", APP_CODE)
            .eq("session_token", session_token)
            .limit(1)
            .execute()
        )
        return bool(res and res.data)

    try:
        return await run_in_threadpool(_check)
    except Exception as e:
        logger.error(f"DB CONNECTION ERROR khi verify session: {e}")
        raise DatabaseConnectionError(str(e))


async def require_login(request: Request) -> Dict[str, Any]:
    user = extract_user_from_session(request)
    if not user:
        raise AuthRequiredError("no_session")
    valid = await verify_active_session(user["auth_id"], user["session_token"])
    if not valid:
        request.session.clear()
        raise AuthRequiredError("session_expired")
    return user


get_current_user = require_login
get_current_user_or_redirect = require_login


def _is_auth_error(e: Exception) -> bool:
    """Phân biệt lỗi xác thực thật vs lỗi hệ thống/DB."""
    msg = str(e).lower()
    auth_keywords = [
        "invalid login",
        "invalid credentials",
        "invalid_credentials",
        "email not confirmed",
        "user not found",
        "invalid password",
        "wrong password",
        "email not found",
        "user already registered",
    ]
    return any(k in msg for k in auth_keywords)


# =========================================================
# 1. ĐĂNG NHẬP (HỖ TRỢ SỐ ĐIỆN THOẠI HOẶC EMAIL)
# =========================================================
@router.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    user = extract_user_from_session(request)
    if user:
        try:
            is_valid = await verify_active_session(user["auth_id"], user["session_token"])
            if is_valid:
                return RedirectResponse(
                    url=get_default_landing_url(user),
                    status_code=status.HTTP_303_SEE_OTHER,
                )
        except DatabaseConnectionError:
            pass
        request.session.clear()

    error = request.query_params.get("error")
    error_msg = {
        "session_expired": "Phiên làm việc đã hết hạn, vui lòng đăng nhập lại.",
        "unauthorized": "Vui lòng đăng nhập để tiếp tục.",
        "no_session": "Phiên đăng nhập không tồn tại, vui lòng đăng nhập lại.",
        "db_error": "Hệ thống tạm thời gián đoạn, vui lòng đăng nhập lại.",
        "server_error": "Có lỗi xảy ra, vui lòng thử lại.",
    }.get(error)
    return render_template(request, "login.html", {"error": error_msg, "identifier": "", "email": ""})


@router.post("/login")
async def login(
    request: Request,
    identifier: Optional[str] = Form(None),
    email: Optional[str] = Form(None),
    password: Optional[str] = Form(None),
    pwd_payload: Optional[str] = Form(None),
    nonce: Optional[str] = Form(None),
):
    raw_input = (identifier or email or "").strip()
    actual_password = (
        decode_password_payload(pwd_payload, nonce)
        if pwd_payload
        else (password or "")
    )

    if not raw_input or not actual_password:
        return render_template(
            request,
            "login.html",
            {
                "error": "Vui lòng nhập đầy đủ số điện thoại/email và mật khẩu.",
                "identifier": raw_input,
                "email": raw_input,
            },
            status_code=400,
        )

    # BƯỚC 0: Phân giải SĐT -> Email liên kết (hoặc giữ nguyên Email)
    try:
        login_email = await resolve_login_email(raw_input)
    except AccountLookupError as ae:
        logger.info(f"LOGIN LOOKUP FAILED '{raw_input}': {ae}")
        return render_template(
            request,
            "login.html",
            {"error": str(ae), "identifier": raw_input, "email": raw_input},
            status_code=401,
        )
    except Exception as e:
        logger.error(f"LOGIN LOOKUP SYSTEM ERROR ({type(e).__name__}): {e}", exc_info=True)
        return render_template(
            request,
            "login.html",
            {
                "error": "Hệ thống tạm thời gián đoạn, vui lòng thử lại sau.",
                "identifier": raw_input,
                "email": raw_input,
            },
            status_code=503,
        )

    # BƯỚC 1: Xác thực Supabase qua client độc lập
    auth_client = _create_isolated_auth_client()
    try:
        auth_res = await run_in_threadpool(
            auth_client.auth.sign_in_with_password,
            {"email": login_email, "password": actual_password},
        )
    except Exception as e:
        if _is_auth_error(e):
            logger.info(f"LOGIN FAILED (sai thông tin) '{raw_input}' ({login_email}): {e}")
            return render_template(
                request,
                "login.html",
                {
                    "error": "Số điện thoại/Email hoặc mật khẩu không chính xác.",
                    "identifier": raw_input,
                    "email": raw_input,
                },
                status_code=401,
            )
        logger.error(f"LOGIN SYSTEM ERROR (Supabase auth): {e}", exc_info=True)
        return render_template(
            request,
            "login.html",
            {
                "error": "Hệ thống tạm thời gián đoạn, vui lòng thử lại sau.",
                "identifier": raw_input,
                "email": raw_input,
            },
            status_code=503,
        )

    if not auth_res or not auth_res.user:
        return render_template(
            request,
            "login.html",
            {
                "error": "Số điện thoại/Email hoặc mật khẩu không chính xác.",
                "identifier": raw_input,
                "email": raw_input,
            },
            status_code=401,
        )

    auth_id = str(auth_res.user.id)

    # BƯỚC 2: Lấy profile từ Center Hub (quan_tri_vien) & đồng bộ session
    db_client = supabase_admin or supabase
    try:
        def _fetch_profile():
            return (
                db_client.table("quan_tri_vien")
                .select("*")
                .eq("auth_id", auth_id)
                .limit(1)
                .execute()
            )

        profile_res = await run_in_threadpool(_fetch_profile)

        username = login_email.split("@")[0]
        base_username = ""
        ho_ten = "Quản trị viên"
        role = "user"
        department = "KTSC"

        if profile_res and profile_res.data:
            info = profile_res.data[0]
            username = info.get("username") or username
            base_username = str(info.get("base_username") or "").strip().lstrip("@")
            ho_ten = info.get("ho_ten") or info.get("name") or ho_ten
            role = _normalize_role(info.get("role", "user"))
            department = (
                "ALL"
                if role == "system admin"
                else str(info.get("department") or "KTSC").strip().upper()
            )

        xff = request.headers.get("x-forwarded-for")
        client_ip = (
            xff.split(",")[0].strip()
            if xff
            else (request.client.host if request.client else "Unknown")
        )
        user_agent = (request.headers.get("user-agent", "Unknown"))[:255]
        device_type = detect_device_type(user_agent)
        new_session_token = str(uuid.uuid4())

        def _sync_session():
            supabase_admin.table("user_sessions").delete().eq("user_id", auth_id).eq(
                "app_code", APP_CODE
            ).eq("device_type", device_type).execute()
            supabase_admin.table("user_sessions").insert(
                {
                    "user_id": auth_id,
                    "app_code": APP_CODE,
                    "session_token": new_session_token,
                    "ip_address": client_ip,
                    "user_agent": user_agent,
                    "device_type": device_type,
                }
            ).execute()

        await run_in_threadpool(_sync_session)

    except Exception as e:
        logger.error(f"LOGIN SYSTEM ERROR (profile/session): {e}", exc_info=True)
        return render_template(
            request,
            "login.html",
            {
                "error": "Hệ thống tạm thời gián đoạn, vui lòng thử lại sau.",
                "identifier": raw_input,
                "email": raw_input,
            },
            status_code=503,
        )

    # BƯỚC 3: Lưu session
    request.session.clear()
    request.session.update(
        {
            "user_id": auth_id,
            "session_token": new_session_token,
            "user_email": auth_res.user.email or login_email,
            "username": username,
            "base_username": base_username,
            "ho_ten": ho_ten,
            "role": role,
            "department": department,
            "device_type": device_type,
            "access_token": auth_res.session.access_token if auth_res.session else None,
        }
    )
    current_session_user = extract_user_from_session(request)
    landing_url = get_default_landing_url(current_session_user)
    return RedirectResponse(url=landing_url, status_code=status.HTTP_303_SEE_OTHER)


# =========================================================
# 2. ĐĂNG XUẤT
# =========================================================
@router.get("/logout")
async def logout(request: Request):
    user_id = request.session.get("user_id")
    session_token = request.session.get("session_token")
    if user_id and session_token:
        def _remove():
            supabase_admin.table("user_sessions").delete().eq("user_id", user_id).eq(
                "app_code", APP_CODE
            ).eq("session_token", session_token).execute()

        try:
            await run_in_threadpool(_remove)
        except Exception as e:
            logger.error(f"LOGOUT ERROR: {e}")
    request.session.clear()
    return RedirectResponse(url="/login", status_code=status.HTTP_303_SEE_OTHER)


# =========================================================
# 3. ĐỔI MẬT KHẨU
# =========================================================
@router.get("/change-password", response_class=HTMLResponse)
async def change_password_page(request: Request, user=Depends(get_current_user_or_redirect)):
    return render_template(
        request, "change_password.html", {"error": None, "success": None, "current_user": user}
    )


@router.post("/change-password")
async def change_password_submit(
    request: Request,
    current_password: str = Form(...),
    new_password: str = Form(...),
    user=Depends(get_current_user_or_redirect),
):
    valid, err = is_valid_password(new_password)
    if not valid:
        return render_template(
            request,
            "change_password.html",
            {"error": err, "success": None, "current_user": user},
            status_code=400,
        )
    auth_client = _create_isolated_auth_client()
    try:
        await run_in_threadpool(
            auth_client.auth.sign_in_with_password,
            {"email": user["email"], "password": current_password},
        )
        await run_in_threadpool(
            supabase_admin.auth.admin.update_user_by_id,
            user["auth_id"],
            {"password": new_password},
        )
        return render_template(
            request,
            "change_password.html",
            {"error": None, "success": "Đổi mật khẩu thành công!", "current_user": user},
        )
    except Exception as e:
        if _is_auth_error(e):
            return render_template(
                request,
                "change_password.html",
                {"error": "Mật khẩu hiện tại không đúng.", "success": None, "current_user": user},
                status_code=400,
            )
        logger.error(f"CHANGE PASSWORD SYSTEM ERROR: {e}", exc_info=True)
        return render_template(
            request,
            "change_password.html",
            {"error": "Hệ thống tạm thời gián đoạn.", "success": None, "current_user": user},
            status_code=503,
        )


# =========================================================
# 4. QUÊN & ĐẶT LẠI MẬT KHẨU
# =========================================================
@router.get("/forgot-password", response_class=HTMLResponse)
async def forgot_password_page(request: Request):
    return render_template(request, "forgot_password.html", {"message": None, "error": None})


@router.post("/forgot-password")
async def forgot_password_submit(
    request: Request,
    email: Optional[str] = Form(None),
    identifier: Optional[str] = Form(None),
):
    raw_input = (identifier or email or "").strip()
    if not raw_input:
        return render_template(
            request,
            "forgot_password.html",
            {"message": None, "error": "Vui lòng nhập email hoặc số điện thoại."},
            status_code=400,
        )
    msg = "Nếu tài khoản tồn tại, hướng dẫn khôi phục đã được gửi về email liên kết."
    auth_client = _create_isolated_auth_client()
    try:
        email_clean = await resolve_login_email(raw_input)
        base_url = str(request.base_url).rstrip("/")
        await run_in_threadpool(
            auth_client.auth.reset_password_for_email,
            email_clean,
            {"redirect_to": f"{base_url}/update-password"},
        )
    except Exception as e:
        logger.warning(f"FORGOT PASSWORD: {e}")
    return render_template(request, "forgot_password.html", {"message": msg, "error": None})


@router.get("/update-password", response_class=HTMLResponse)
async def update_password_page(request: Request):
    access_token = request.query_params.get("access_token")
    return render_template(
        request,
        "update_password.html",
        {"error": None, "success": None, "access_token": access_token},
    )


@router.post("/update-password")
async def update_password_submit(
    request: Request,
    new_password: str = Form(...),
    confirm_password: str = Form(...),
    access_token: Optional[str] = Form(None),
):
    token = access_token or request.query_params.get("access_token")
    if new_password != confirm_password:
        return render_template(
            request,
            "update_password.html",
            {"error": "Xác nhận mật khẩu không khớp.", "success": None, "access_token": token},
            status_code=400,
        )
    valid, err = is_valid_password(new_password)
    if not valid:
        return render_template(
            request,
            "update_password.html",
            {"error": err, "success": None, "access_token": token},
            status_code=400,
        )
    if not token:
        return render_template(
            request,
            "update_password.html",
            {"error": "Thiếu mã xác thực.", "success": None, "access_token": None},
            status_code=400,
        )
    try:
        auth_client = _create_isolated_auth_client()
        user_res = await run_in_threadpool(auth_client.auth.get_user, token)
        if not user_res or not user_res.user:
            raise ValueError("Token không hợp lệ")
        target_uid = str(user_res.user.id)
        await run_in_threadpool(
            supabase_admin.auth.admin.update_user_by_id,
            target_uid,
            {"password": new_password},
        )
        db_client = supabase_admin or supabase
        await run_in_threadpool(
            lambda: db_client.table("user_sessions")
            .delete()
            .eq("user_id", target_uid)
            .execute()
        )
    except Exception as e:
        logger.error(f"UPDATE PASSWORD ERROR: {e}")
        return render_template(
            request,
            "update_password.html",
            {"error": "Link không hợp lệ hoặc đã hết hạn.", "success": None, "access_token": token},
            status_code=400,
        )
