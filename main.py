import asyncio
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

from fastapi import (
    APIRouter,
    FastAPI,
    HTTPException,
    Request,
    Response,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from starlette.concurrency import run_in_threadpool
from starlette.middleware.sessions import SessionMiddleware

from database import settings, supabase
from templates_config import templates
from routers import (
    auth,
    reception,
    settings as settings_router,
    sync,
    inventory,
    webhook,
    inventory_admin,
    refurbished_machines,
    printer_errors,
)

try:
    from routers import permissions as permissions_router
except ImportError:
    permissions_router = None

from routers.auth import (
    AuthRequiredError,
    DatabaseConnectionError,
    extract_user_from_session,
)
from routers.permissions import can_access, load_permissions_cache
from websocket_manager import manager

logger = logging.getLogger("uvicorn.error")

# Router dành cho tra cứu công khai (Public - Không cần đăng nhập)
public_router = APIRouter(prefix="/api/public", tags=["Public Tracking"])

# === Tự động khởi tạo thư mục tài nguyên tĩnh ===
BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
ICONS_DIR = STATIC_DIR / "icons"
SOUNDS_DIR = STATIC_DIR / "sounds"

ICONS_DIR.mkdir(parents=True, exist_ok=True)
SOUNDS_DIR.mkdir(parents=True, exist_ok=True)


# === Cấu hình Lifespan (Chạy khi ứng dụng khởi động & tắt) ===
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("🚀 [SYSTEM] Hệ thống Quản lý Sửa chữa & Máy in - Đại Thành đang khởi động...")

    # Nạp trước ma trận phân quyền từ Center Hub vào RAM Cache
    try:
        await run_in_threadpool(lambda: load_permissions_cache(force=True))
        logger.info("✅ [SYSTEM] Đã khởi tạo bộ nhớ đệm RAM Phân quyền thành công.")
    except Exception as e:
        logger.error(f"❌ [SYSTEM] Lỗi nạp permissions cache lúc khởi động: {e}")

    logger.info("🚀 [SYSTEM] Hệ thống đã sẵn sàng phục vụ!")
    yield
    logger.info("🛑 [SYSTEM] Hệ thống đang dừng...")


def _is_html_request(request: Request) -> bool:
    accept = request.headers.get("accept", "")
    return "text/html" in accept or "text/html" in request.headers.get("content-type", "")


# === Khởi tạo Ứng dụng ===
app = FastAPI(
    title="Quản lý Sửa chữa & Máy In - Đại Thành",
    description="Hệ thống quản lý tiếp nhận, theo dõi và cấu hình sửa chữa",
    version="1.0.0",
    lifespan=lifespan,
)

# === Cấu hình CORS ===
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# === Middleware Session Bảo mật ===
app.add_middleware(
    SessionMiddleware,
    secret_key=settings.SECRET_KEY,
    session_cookie="session_id",
    max_age=30 * 24 * 60 * 60,  # 30 ngày
    https_only=(os.getenv("ENV", "dev") == "prod"),
    same_site="lax",
)

# === Mount Static Files ===
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


def mask_phone(phone: Optional[str], hide_count: int = 5) -> str:
    if not phone:
        return ""
    digits = "".join(ch for ch in str(phone) if ch.isdigit())
    if len(digits) < 7:
        return str(phone).strip()
    mask_len = min(max(hide_count, 4), 6, len(digits) - 4)
    return digits[:-mask_len] + ("*" * mask_len)


# =========================================================
# API TRA CỨU CÔNG KHAI (PUBLIC TRACKING API)
# =========================================================
@public_router.get("/tracking/{keyword}")
async def public_search_ticket(keyword: str):
    """API tra cứu công khai theo Mã phiếu hoặc SĐT (Không yêu cầu đăng nhập)"""
    safe_kw = keyword.replace(",", "").replace("(", "").replace(")", "").strip()
    if not safe_kw:
        raise HTTPException(status_code=400, detail="Vui lòng nhập từ khóa tra cứu")

    digits = "".join(ch for ch in safe_kw if ch.isdigit())
    if digits.startswith("84") and len(digits) == 11:
        digits = "0" + digits[2:]
    search_val = digits if (len(digits) == 10 and digits.startswith("0")) else safe_kw.upper()

    try:
        res = await asyncio.to_thread(
            lambda: supabase.table("repairs")
            .select(
                "code, customer_name, phone, note, received_note, status, current_process, "
                "created_at, updated_at, returned_date, returned_method, returned_note, "
                "failure_reason, is_fixed, repair_result, storage_status, delivery_status, "
                "received_images, repair_images, storage_images, delivery_images"
            )
            .or_(f"phone.eq.{search_val},code.eq.{search_val}")
            .order("created_at", desc=True)
            .execute()
        )

        if not res.data:
            raise HTTPException(status_code=404, detail="Không tìm thấy thông tin phiếu phù hợp")

        for item in res.data:
            item["phone"] = mask_phone(item.get("phone"), hide_count=5)

        return {"success": True, "data": res.data}
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Lỗi tra cứu công khai ({keyword}): {e}", exc_info=True)
        raise HTTPException(status_code=500, detail="Lỗi hệ thống khi tra cứu dữ liệu")


# === Đăng ký Các Router Nghiệp Vụ ===
app.include_router(auth.router)
app.include_router(reception.router)
app.include_router(webhook.router)
app.include_router(sync.router)
app.include_router(settings_router.router)
app.include_router(public_router)
app.include_router(inventory.router)
app.include_router(inventory.api_router)
app.include_router(inventory_admin.router)
app.include_router(inventory_admin.page_router)
app.include_router(refurbished_machines.router)
app.include_router(printer_errors.router)

if permissions_router and hasattr(permissions_router, "router"):
    app.include_router(permissions_router.router)


# === Fix lỗi 404 Service Worker & Favicon ===
@app.get("/sw.js", include_in_schema=False)
async def service_worker():
    sw_file = STATIC_DIR / "sw.js"
    if sw_file.exists():
        return FileResponse(sw_file, media_type="application/javascript")
    return Response(content="// Service Worker Placeholder", media_type="application/javascript")


@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    icon_file = ICONS_DIR / "favicon.ico"
    if icon_file.exists():
        return FileResponse(icon_file)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# === Health Check Endpoint ===
@app.get("/health", tags=["System"])
async def health_check():
    return {"status": "ok", "app": "repair-management"}


# === Giao diện Trang chủ / Tiếp nhận (Yêu cầu đăng nhập nội bộ) ===
@app.get("/", response_class=HTMLResponse)
async def home_dashboard(request: Request):
    user = extract_user_from_session(request)
    if not user:
        return RedirectResponse(url="/login", status_code=status.HTTP_303_SEE_OTHER)

    def _resolve_home_perms() -> dict:
        can_delete = bool(can_access("reception_delete", user))
        can_w_create = bool(can_access("installation_warranty_create", user))
        can_w_edit = bool(can_access("installation_warranty_edit", user))
        can_w_delete = bool(can_access("installation_warranty_delete", user))
        return {
            "settings": bool(can_access("settings", user)),
            "sync": bool(can_access("sync", user)),
            "can_delete": can_delete,
            "can_install_warranty": bool(can_w_create or can_w_edit or can_w_delete),
            "can_install_warranty_create": can_w_create,
            "can_install_warranty_edit": can_w_edit,
            "can_install_warranty_delete": can_w_delete,
        }

    user_perms = await run_in_threadpool(_resolve_home_perms)

    return templates.TemplateResponse(
        request=request,
        name="reception.html",
        context={
            "current_user": user,
            "user_perms": user_perms,
            "session": request.session,
            "supabase_url": getattr(settings, "SUPABASE_URL", ""),
            "supabase_anon_key": getattr(settings, "SUPABASE_ANON_KEY", getattr(settings, "SUPABASE_KEY", "")),
        },
    )


# === Giao diện Tra cứu / Theo dõi (Công khai - Cho phép xem bằng Link) ===
@app.get("/tracking", response_class=HTMLResponse)
@app.get("/tracking/{keyword}", response_class=HTMLResponse)
async def tracking_page(request: Request, keyword: Optional[str] = None):
    user = extract_user_from_session(request)
    return templates.TemplateResponse(
        request=request,
        name="tracking.html",
        context={
            "current_request": request,
            "current_user": user,
            "session": request.session,
            "keyword": keyword or "",
            "supabase_url": getattr(settings, "SUPABASE_URL", ""),
            "supabase_anon_key": getattr(settings, "SUPABASE_ANON_KEY", getattr(settings, "SUPABASE_KEY", "")),
        },
    )


# === Cài đặt Hệ thống (100% theo ma trận phân quyền Center Hub) ===
@app.get("/settings", response_class=HTMLResponse)
@app.get("/setting", response_class=HTMLResponse)
async def settings_page(request: Request):
    user = extract_user_from_session(request)

    if not user:
        logger.warning("Truy cập /settings thất bại: Không tìm thấy Session người dùng")
        return RedirectResponse(url="/login?error=unauthorized", status_code=status.HTTP_303_SEE_OTHER)

    if not can_access("settings", user):
        logger.warning(
            f"Người dùng {user.get('username')} (Role: {user.get('role')}) không có quyền truy cập /settings"
        )
        return RedirectResponse(url="/?error=unauthorized", status_code=status.HTTP_303_SEE_OTHER)

    return templates.TemplateResponse(
        request=request,
        name="settings.html",
        context={
            "current_user": user,
            "session": request.session,
            "supabase_url": getattr(settings, "SUPABASE_URL", ""),
            "supabase_anon_key": getattr(settings, "SUPABASE_ANON_KEY", getattr(settings, "SUPABASE_KEY", "")),
        },
    )


@app.get("/admin")
async def redirect_admin_to_settings():
    return RedirectResponse(url="/settings", status_code=status.HTTP_301_MOVED_PERMANENTLY)


# === Realtime WebSocket Endpoint ===
@app.websocket("/ws/tickets")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        logger.info("Client ngắt kết nối WebSocket bình thường")
    except Exception as e:
        logger.error(f"Lỗi WebSocket: {e}")
    finally:
        await manager.disconnect(websocket)


# === Custom Exception Handlers ===

# 1. Bắt lỗi chưa đăng nhập → HTML thì redirect, API thì 401
@app.exception_handler(AuthRequiredError)
async def auth_required_handler(request: Request, exc: AuthRequiredError):
    request.session.clear()
    if _is_html_request(request):
        return RedirectResponse(
            url=f"/login?error={exc.reason}",
            status_code=status.HTTP_303_SEE_OTHER,
        )
    return JSONResponse(
        status_code=401,
        content={"detail": "Phiên làm việc đã hết hạn, vui lòng đăng nhập lại"},
    )


# 2. Bắt lỗi mất kết nối DB → xóa session + về login
@app.exception_handler(DatabaseConnectionError)
async def db_error_handler(request: Request, exc: DatabaseConnectionError):
    logger.error(f"DATABASE CONNECTION LOST: {exc}")
    try:
        request.session.clear()
    except Exception:
        pass
    if _is_html_request(request):
        return RedirectResponse(url="/login?error=db_error", status_code=303)
    return JSONResponse(status_code=503, content={"detail": "Hệ thống tạm thời gián đoạn"})


# 3. Bắt MỌI lỗi 500 còn lại
@app.exception_handler(Exception)
async def global_error_handler(request: Request, exc: Exception):
    logger.error(f"UNHANDLED ERROR on {request.url.path}: {exc}", exc_info=True)
    err_msg = str(exc).lower()
    is_db_error = any(k in err_msg for k in ["connection", "timeout", "supabase", "postgrest", "database", "network"])
    if is_db_error:
        try:
            request.session.clear()
        except Exception:
            pass
    if _is_html_request(request):
        reason = "db_error" if is_db_error else "server_error"
        return RedirectResponse(url=f"/login?error={reason}", status_code=303)
    return JSONResponse(status_code=500, content={"detail": "Có lỗi xảy ra, vui lòng thử lại"})


# 4. Custom 404 Handler (Chuyển hướng về /tracking thay vì / để không bị bắt đăng nhập)
@app.exception_handler(404)
async def custom_404_handler(request: Request, exc):
    """Tự động chuyển hướng về trang tra cứu công khai khi gõ sai URL"""
    if _is_html_request(request):
        return RedirectResponse(url="/tracking", status_code=status.HTTP_303_SEE_OTHER)
    return JSONResponse(status_code=404, content={"detail": "Trang hoặc tài nguyên không tồn tại"})
