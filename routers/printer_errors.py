import logging
import io
import re
import unicodedata
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
from zipfile import BadZipFile

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import HTMLResponse, JSONResponse, Response
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from openpyxl.utils.exceptions import InvalidFileException
from openpyxl.worksheet.datavalidation import DataValidation
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field, field_validator
from starlette.concurrency import run_in_threadpool

from routers.auth import require_login
from routers.permissions import can_access
from templates_config import templates
from database import supabase, supabase_admin

logger = logging.getLogger(__name__)

# Gắn prefix /inventory/ma-loi để tích hợp trực tiếp vào phân hệ Quản lý hàng hóa (/inventory)
router = APIRouter(prefix="/inventory/ma-loi", tags=["Inventory - Printer Error Codes"])

ALLOWED_BRANDS = ["EPSON", "CANON", "RICOH", "HP", "BROTHER", "PANTUM", "GRAPHTEC", "KHÁC"]
ALLOWED_CATEGORIES = ["In phun", "In Laser", "Khổ lớn / UV / DTF", "Cắt bế", "Scan", "Thiết bị khác"]
ALLOWED_SEVERITIES = {"software", "cleaning", "hardware"}


def get_staff_display_name(current_user: dict) -> str:
    if not current_user:
        return "Hệ thống"
    return (
        current_user.get("name")
        or current_user.get("ho_ten")
        or current_user.get("display_name")
        or current_user.get("username")
        or "Hệ thống"
    )


def _clean_str_list(items: Optional[List[Any]]) -> List[str]:
    if not items:
        return []
    return [str(x).strip() for x in items if str(x or "").strip()]

def _is_valid_uuid(value: str) -> bool:
    try:
        UUID(str(value).strip())
        return True
    except (ValueError, TypeError, AttributeError):
        return False


def _has_duplicate_error_code(
    brand_name: str,
    error_code: str,
    exclude_id: Optional[str] = None,
) -> bool:
    res = (
        supabase_admin.table("printer_error_codes")
        .select("id, error_code")
        .eq("brand_name", brand_name)
        .execute()
    )
    target = error_code.strip().lower()
    for row in res.data or []:
        if exclude_id and str(row.get("id")) == str(exclude_id):
            continue
        if str(row.get("error_code") or "").strip().lower() == target:
            return True
    return False

class ErrorCodePayloadSchema(BaseModel):
    error_code: str = Field(..., min_length=1, max_length=80)
    brand_name: str = Field(..., min_length=1, max_length=50)
    models_applied: Optional[str] = ""
    category: Optional[str] = "In phun"
    severity: Optional[str] = "software"
    title: str = Field(..., min_length=1, max_length=255)
    symptoms: Optional[str] = ""
    causes: Optional[List[str]] = []
    steps: Optional[List[str]] = []
    parts_needed: Optional[str] = ""
    zalo_template: Optional[str] = ""

    @field_validator("error_code")
    @classmethod
    def validate_error_code(cls, v: str) -> str:
        clean = str(v or "").strip()
        if not clean:
            raise ValueError("Mã lỗi không được để trống!")
        return clean

    @field_validator("brand_name")
    @classmethod
    def validate_brand_name(cls, v: str) -> str:
        clean = str(v or "").strip().upper()
        if not clean:
            raise ValueError("Vui lòng chọn hãng sản xuất!")
        return clean

    @field_validator("title")
    @classmethod
    def validate_title(cls, v: str) -> str:
        clean = str(v or "").strip()
        if not clean:
            raise ValueError("Tên / mô tả ngắn mã lỗi không được để trống!")
        return clean

    @field_validator("severity")
    @classmethod
    def validate_severity(cls, v: Optional[str]) -> str:
        clean = str(v or "software").strip().lower()
        return clean if clean in ALLOWED_SEVERITIES else "software"


def _fetch_error_codes(
    q: Optional[str] = None,
    brand: Optional[str] = None,
    category: Optional[str] = None,
    severity: Optional[str] = None,
) -> List[Dict[str, Any]]:
    query = supabase_admin.table("printer_error_codes").select("*")

    if brand and brand.strip() and brand.strip().upper() != "ALL":
        query = query.eq("brand_name", brand.strip().upper())

    if category and category.strip():
        query = query.eq("category", category.strip())

    if severity and severity.strip() in ALLOWED_SEVERITIES:
        query = query.eq("severity", severity.strip())

    if q and q.strip():
        clean_q = (
            q.strip()
            .replace("\\", "")
            .replace('"', "")
            .replace(",", " ")
            .replace("(", "")
            .replace(")", "")
            .replace("*", "")
        )
        if clean_q:
            kw = f'"%{clean_q}%"'
            query = query.or_(
                f"error_code.ilike.{kw},"
                f"brand_name.ilike.{kw},"
                f"title.ilike.{kw},"
                f"models_applied.ilike.{kw},"
                f"symptoms.ilike.{kw},"
                f"parts_needed.ilike.{kw}"
            )

    res = query.order("brand_name").order("error_code").execute()
    rows = res.data or []
    for r in rows:
        if not isinstance(r.get("causes"), list):
            r["causes"] = []
        if not isinstance(r.get("steps"), list):
            r["steps"] = []
    return rows

EXCEL_IMPORT_MAX_BYTES = 5 * 1024 * 1024
EXCEL_MAX_ROWS = 2000
EXCEL_SHEET_NAME = "Danh_sach_ma_loi"

EXCEL_COLUMNS = [
    ("error_code", "Mã lỗi (*)", 18),
    ("brand_name", "Hãng (*)", 15),
    ("models_applied", "Model áp dụng", 28),
    ("category", "Dòng thiết bị", 20),
    ("severity", "Mức độ xử lý", 20),
    ("title", "Tên lỗi (*)", 36),
    ("symptoms", "Triệu chứng / Đèn báo", 36),
    ("causes", "Nguyên nhân (mỗi dòng 1 ý)", 36),
    ("steps", "Các bước xử lý (mỗi dòng 1 bước)", 42),
    ("parts_needed", "Linh kiện / Công cụ", 28),
    ("zalo_template", "Mẫu Zalo (để trống tự tạo)", 36),
]

EXCEL_HEADER_ALIASES = {
    "maloi": "error_code", "errorcode": "error_code", "code": "error_code",
    "hang": "brand_name", "hangsanxuat": "brand_name", "brand": "brand_name", "brandname": "brand_name",
    "modelapdung": "models_applied", "modelsapplied": "models_applied", "model": "models_applied", "models": "models_applied",
    "dongthietbi": "category", "danhmuc": "category", "category": "category", "loaimay": "category",
    "mucdoxuly": "severity", "mucdo": "severity", "severity": "severity",
    "tenloi": "title", "title": "title", "tieude": "title", "tomtat": "title",
    "trieuchung": "symptoms", "trieuchungdenbao": "symptoms", "symptoms": "symptoms", "hientuong": "symptoms",
    "nguyennhan": "causes", "nguyennhanmoidong1y": "causes", "causes": "causes",
    "cacbuocxuly": "steps", "cacbuocxulymoidong1buoc": "steps", "buocxuly": "steps", "steps": "steps", "quytrinh": "steps",
    "linhkien": "parts_needed", "linhkiencongcu": "parts_needed", "linhkienvattu": "parts_needed", "partsneeded": "parts_needed", "parts": "parts_needed",
    "mauzalo": "zalo_template", "mauzalodetrongtutao": "zalo_template", "zalotemplate": "zalo_template", "zalo": "zalo_template",
}


def _norm_header_key(value: Any) -> str:
    txt = unicodedata.normalize("NFD", str(value or ""))
    txt = "".join(ch for ch in txt if unicodedata.category(ch) != "Mn")
    return re.sub(r"[^a-z0-9]", "", txt.replace("đ", "d").replace("Đ", "D").lower())


def _cell_to_str(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value).strip()


def _split_multiline(value: Any) -> List[str]:
    txt = _cell_to_str(value)
    return [line.strip() for line in re.split(r"[\r\n]+", txt) if line.strip()] if txt else []


def _normalize_severity(value: Any) -> str:
    raw = _norm_header_key(value)
    if raw == "cleaning" or "vesinh" in raw or "baoduong" in raw:
        return "cleaning"
    if raw == "hardware" or "linhkien" in raw or "phancung" in raw or "thay" in raw:
        return "hardware"
    return "software"


def _load_existing_error_map() -> Dict[Tuple[str, str], str]:
    existing_map: Dict[Tuple[str, str], str] = {}
    start = 0
    page_size = 1000
    while True:
        res = (
            supabase_admin.table("printer_error_codes")
            .select("id, brand_name, error_code")
            .range(start, start + page_size - 1)
            .execute()
        )
        rows = res.data or []
        for r in rows:
            b_k = str(r.get("brand_name") or "").strip().upper()
            c_k = str(r.get("error_code") or "").strip().lower()
            if b_k and c_k:
                existing_map[(b_k, c_k)] = str(r["id"])
        if len(rows) < page_size:
            break
        start += page_size
    return existing_map


def _build_excel_template_bytes() -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = EXCEL_SHEET_NAME
    thin = Side(style="thin", color="CBD5E1")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    hdr_fill = PatternFill(start_color="0F172A", end_color="0F172A", fill_type="solid")
    req_fill = PatternFill(start_color="0369A1", end_color="0369A1", fill_type="solid")
    sample_fill = PatternFill(start_color="F8FAFC", end_color="F8FAFC", fill_type="solid")

    for col_idx, (field, label, width) in enumerate(EXCEL_COLUMNS, start=1):
        cell = ws.cell(row=1, column=col_idx, value=label)
        cell.font = Font(bold=True, color="FFFFFF", size=10)
        cell.fill = req_fill if field in {"error_code", "brand_name", "title"} else hdr_fill
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border = border
        ws.column_dimensions[get_column_letter(col_idx)].width = width

    ws.column_dimensions["A"].number_format = "@"
    ws.column_dimensions["C"].number_format = "@"
    ws.row_dimensions[1].height = 30
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = f"A1:{get_column_letter(len(EXCEL_COLUMNS))}1"

    sample_rows = [
        [
            "0x97", "EPSON", "L1300, WF-C5290, L18050", "In phun", "hardware",
            "Lỗi chập nguồn đầu phun / Mainboard (ví dụ mẫu)",
            "Máy tắt đột ngột khi đang in, bật lại báo đèn đỏ",
            "Chập đầu phun do dính mực\nCáp FFC lỏng/oxy hóa\nLỗi IC công suất trên mainboard",
            "Tắt nguồn, rút điện 5 phút\nVệ sinh lại chân cáp FFC\nKiểm tra/thay đầu phun hoặc mainboard",
            "Đầu phun Epson / Cáp FFC / Mainboard", "",
        ],
        [
            "5B00", "CANON", "iX6770, iX6870, G3010", "In phun", "software",
            "Tràn bộ đếm mực thải (ví dụ mẫu)",
            "Đèn nguồn và đèn cam nháy luân phiên 7 lần",
            "Bộ đếm miếng thấm mực thải đạt giới hạn 100%",
            "Đưa máy vào Service Mode\nChạy Service Tool bấm Set\nVệ sinh/thay bông thấm mực thải",
            "Phần mềm Service Tool / Bông thải Canon", "",
        ],
    ]
    for r_idx, row_vals in enumerate(sample_rows, start=2):
        for c_idx, val in enumerate(row_vals, start=1):
            cell = ws.cell(row=r_idx, column=c_idx, value=val)
            cell.fill = sample_fill
            cell.border = border
            cell.alignment = Alignment(vertical="top", wrap_text=True)
            if c_idx in (1, 3):
                cell.number_format = "@"
        ws.row_dimensions[r_idx].height = 54

    ws_guide = wb.create_sheet(title="Huong_dan")
    for col, title in enumerate(["Hãng hợp lệ", "Dòng thiết bị hợp lệ", "Mức độ xử lý (mã)", "Ý nghĩa"], start=1):
        c = ws_guide.cell(row=1, column=col, value=title)
        c.font = Font(bold=True, color="FFFFFF")
        c.fill = hdr_fill
    for i, b in enumerate(ALLOWED_BRANDS, start=2):
        ws_guide.cell(row=i, column=1, value=b)
    for i, cat in enumerate(ALLOWED_CATEGORIES, start=2):
        ws_guide.cell(row=i, column=2, value=cat)
    for i, (k, desc) in enumerate([
        ("software", "Phần mềm / Reset"),
        ("cleaning", "Vệ sinh / Bảo dưỡng"),
        ("hardware", "Thay thế linh kiện"),
    ], start=2):
        ws_guide.cell(row=i, column=3, value=k)
        ws_guide.cell(row=i, column=4, value=desc)

    notes = [
        "HƯỚNG DẪN NHẬP FILE EXCEL MÃ LỖI MÁY IN",
        "1. Chỉ nhập tại sheet 'Danh_sach_ma_loi'. Không đổi/xóa dòng tiêu đề (dòng 1).",
        "2. Cột bắt buộc (màu xanh, dấu *): Mã lỗi (*), Hãng (*), Tên lỗi (*).",
        "3. Xóa hoặc ghi đè 2 dòng ví dụ mẫu (dòng 2–3) trước khi tải lên hệ thống.",
        "4. 'Nguyên nhân' và 'Các bước xử lý': nhấn Alt + Enter để xuống dòng (mỗi dòng 1 ý).",
        "5. 'Mức độ xử lý': chọn software / cleaning / hardware (bỏ trống mặc định software).",
        "6. 'Mẫu Zalo': bỏ trống nếu muốn hệ thống tự sinh mẫu gửi khách.",
        "7. Cột 'Mã lỗi' & 'Model áp dụng' định dạng Text (@) để giữ số 0 ở đầu.",
    ]
    for offset, text in enumerate(notes, start=1):
        c = ws_guide.cell(row=11 + offset, column=1, value=text)
        ws_guide.merge_cells(start_row=11 + offset, start_column=1, end_row=11 + offset, end_column=4)
        c.font = Font(bold=(offset == 1), size=10, color="0F172A")
        c.alignment = Alignment(wrap_text=True, vertical="center")
        ws_guide.row_dimensions[11 + offset].height = 22
    for col_letter, width in [("A", 20), ("B", 24), ("C", 22), ("D", 28)]:
        ws_guide.column_dimensions[col_letter].width = width

    for formula, rng, allow_blank in [
        (f"=Huong_dan!$A$2:$A${len(ALLOWED_BRANDS) + 1}", "B2:B500", False),
        (f"=Huong_dan!$B$2:$B${len(ALLOWED_CATEGORIES) + 1}", "D2:D500", True),
        ("=Huong_dan!$C$2:$C$4", "E2:E500", True),
    ]:
        dv = DataValidation(type="list", formula1=formula, allow_blank=allow_blank)
        dv.showErrorMessage = False
        ws.add_data_validation(dv)
        dv.add(rng)

    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf.getvalue()


def _parse_and_import_excel(
    raw_bytes: bytes,
    mode: str,
    staff_name: str,
) -> Tuple[bool, str, Dict[str, int], List[Dict[str, Any]]]:
    try:
        wb = load_workbook(io.BytesIO(raw_bytes), data_only=True, read_only=True)
    except (BadZipFile, InvalidFileException, Exception):
        return False, "File Excel bị lỗi hoặc không đúng định dạng .xlsx hợp lệ!", {}, []

    try:
        ws = wb[EXCEL_SHEET_NAME] if EXCEL_SHEET_NAME in wb.sheetnames else wb.worksheets[0]
        rows_iter = ws.iter_rows(values_only=True)
        header_row = next(rows_iter, None)
        if not header_row:
            return False, "File Excel rỗng hoặc không có dòng tiêu đề!", {}, []

        col_map: Dict[int, str] = {}
        for idx, h_val in enumerate(header_row):
            field = EXCEL_HEADER_ALIASES.get(_norm_header_key(h_val))
            if field and field not in col_map.values():
                col_map[idx] = field

        missing_req = [
            label for key, label in [
                ("error_code", "Mã lỗi (*)"), ("brand_name", "Hãng (*)"), ("title", "Tên lỗi (*)")
            ] if key not in col_map.values()
        ]
        if missing_req:
            return False, f"Thiếu cột bắt buộc: {', '.join(missing_req)}. Vui lòng dùng đúng file mẫu!", {}, []

        existing_map = _load_existing_error_map()
        now_iso = datetime.now(timezone.utc).isoformat()
        to_insert: List[Dict[str, Any]] = []
        pending_update_map: Dict[str, Dict[str, Any]] = {}
        pending_insert_keys: Dict[Tuple[str, str], int] = {}
        errors: List[Dict[str, Any]] = []
        skipped = 0
        processed_rows = 0

        for row_num, row_vals in enumerate(rows_iter, start=2):
            if not row_vals or all(_cell_to_str(v) == "" for v in row_vals):
                continue
            processed_rows += 1
            if processed_rows > EXCEL_MAX_ROWS:
                errors.append({"row": row_num, "error_code": "", "reason": f"Vượt giới hạn {EXCEL_MAX_ROWS} dòng/lần import."})
                break

            rec = {field: (row_vals[c_i] if c_i < len(row_vals) else None) for c_i, field in col_map.items()}
            error_code = _cell_to_str(rec.get("error_code"))
            brand_name = _cell_to_str(rec.get("brand_name")).upper()
            title = _cell_to_str(rec.get("title"))

            if not error_code or not brand_name or not title:
                errors.append({"row": row_num, "error_code": error_code, "reason": "Thiếu Mã lỗi, Hãng hoặc Tên lỗi."})
                continue
            if len(error_code) > 80 or len(brand_name) > 50 or len(title) > 255:
                errors.append({"row": row_num, "error_code": error_code[:40], "reason": "Vượt độ dài (Mã <= 80, Hãng <= 50, Tên <= 255)."})
                continue

            base_data = {
                "error_code": error_code,
                "brand_name": brand_name,
                "models_applied": _cell_to_str(rec.get("models_applied")),
                "category": _cell_to_str(rec.get("category")) or "In phun",
                "severity": _normalize_severity(rec.get("severity")),
                "title": title,
                "symptoms": _cell_to_str(rec.get("symptoms")),
                "causes": _split_multiline(rec.get("causes")),
                "steps": _split_multiline(rec.get("steps")),
                "parts_needed": _cell_to_str(rec.get("parts_needed")),
                "zalo_template": _cell_to_str(rec.get("zalo_template")),
                "updated_by": staff_name,
                "updated_at": now_iso,
            }

            dup_key = (brand_name, error_code.lower())
            if dup_key in existing_map:
                if mode == "update":
                    pending_update_map[existing_map[dup_key]] = base_data
                else:
                    skipped += 1
            elif dup_key in pending_insert_keys:
                if mode == "update":
                    to_insert[pending_insert_keys[dup_key]] = {**base_data, "created_by": staff_name, "created_at": now_iso}
                else:
                    skipped += 1
            else:
                pending_insert_keys[dup_key] = len(to_insert)
                to_insert.append({**base_data, "created_by": staff_name, "created_at": now_iso})

        if processed_rows == 0:
            return False, "File Excel chưa có dòng dữ liệu nào bên dưới dòng tiêu đề!", {}, []

        inserted = 0
        for i in range(0, len(to_insert), 100):
            chunk = to_insert[i : i + 100]
            res = supabase_admin.table("printer_error_codes").insert(chunk).execute()
            inserted += len(res.data) if res.data else len(chunk)

        updated = 0
        for err_id, upd_data in pending_update_map.items():
            res = supabase_admin.table("printer_error_codes").update(upd_data).eq("id", err_id).execute()
            if res.data:
                updated += 1

        summary = {"inserted": inserted, "updated": updated, "skipped": skipped, "error_count": len(errors)}
        msg = f"Import hoàn tất: thêm mới {inserted}, cập nhật {updated}, bỏ qua {skipped}, lỗi {len(errors)} dòng."
        return True, msg, summary, errors[:50]
    finally:
        wb.close()

# ==================== 1. TRANG GIAO DIỆN NỘI BỘ ====================

@router.get("", response_class=HTMLResponse)
async def render_printer_error_codes_page(
    request: Request,
    q: Optional[str] = None,
    brand: Optional[str] = None,
    category: Optional[str] = None,
    severity: Optional[str] = None,
    current_user: dict = Depends(require_login),
):
    # Bắt buộc đăng nhập & kiểm tra quyền truy cập nội bộ qua Dynamic RBAC
    if not can_access("inventory_error_codes", current_user):
        return HTMLResponse(
            "<h2>⛔ Bạn không có quyền truy cập trang Tra cứu mã lỗi máy in nội bộ!</h2>",
            status_code=status.HTTP_403_FORBIDDEN,
        )

    try:
        items = await run_in_threadpool(_fetch_error_codes)
        error_msg = None
    except Exception as e:
        logger.error(f"❌ Lỗi nạp danh sách mã lỗi máy in: {e}", exc_info=True)
        items = []
        error_msg = "Không thể tải dữ liệu mã lỗi. Vui lòng thử lại sau."

    can_manage = can_access("inventory_error_codes_manage", current_user)

    return templates.TemplateResponse(
        request=request,
        name="error_codes.html",
        context={
            "request": request,
            "current_user": current_user,
            "items": items,
            "brands": ALLOWED_BRANDS,
            "categories": ALLOWED_CATEGORIES,
            "can_manage": can_manage,
            "error_msg": error_msg,
        },
    )


# ==================== 2. API LẤY DANH SÁCH JSON ====================

@router.get("/api/list")
async def api_list_error_codes(
    q: Optional[str] = Query(None),
    brand: Optional[str] = Query(None),
    category: Optional[str] = Query(None),
    severity: Optional[str] = Query(None),
    current_user: dict = Depends(require_login),
):
    if not can_access("inventory_error_codes", current_user):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Bạn không có quyền truy cập dữ liệu này!"},
        )

    try:
        items = await run_in_threadpool(
            lambda: _fetch_error_codes(q=q, brand=brand, category=category, severity=severity)
        )
        return {"success": True, "items": items, "total": len(items)}
    except Exception as e:
        logger.error(f"❌ Lỗi API list error codes: {e}", exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Lỗi hệ thống. Vui lòng kiểm tra log máy chủ."},
        )


# ==================== 3. API THÊM MỚI MÃ LỖI ====================

@router.post("/api/save")
async def api_create_error_code(
    payload: ErrorCodePayloadSchema,
    current_user: dict = Depends(require_login),
):
    if not can_access("inventory_error_codes_manage", current_user):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Phòng ban hoặc vai trò của bạn không có quyền thêm mã lỗi!"},
        )

    try:
        # Kiểm tra trùng lặp (brand_name + error_code)
        # Kiểm tra trùng lặp (brand_name + error_code) không phân biệt hoa/thường
        is_dup = await run_in_threadpool(
            lambda: _has_duplicate_error_code(payload.brand_name, payload.error_code)
        )
        if is_dup:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "success": False,
                    "message": f"⚠️ Mã lỗi '{payload.error_code}' của hãng {payload.brand_name} đã tồn tại!",
                },
            )

        staff_name = get_staff_display_name(current_user)
        now_iso = datetime.now(timezone.utc).isoformat()

        record = {
            "error_code": payload.error_code,
            "brand_name": payload.brand_name,
            "models_applied": (payload.models_applied or "").strip(),
            "category": (payload.category or "").strip() or "In phun",
            "severity": payload.severity,
            "title": payload.title,
            "symptoms": (payload.symptoms or "").strip(),
            "causes": _clean_str_list(payload.causes),
            "steps": _clean_str_list(payload.steps),
            "parts_needed": (payload.parts_needed or "").strip(),
            "zalo_template": (payload.zalo_template or "").strip(),
            "created_by": staff_name,
            "updated_by": staff_name,
            "created_at": now_iso,
            "updated_at": now_iso,
        }

        res = await run_in_threadpool(
            lambda: supabase_admin.table("printer_error_codes").insert(record).execute()
        )
        if res.data:
            return {"success": True, "message": "Đã thêm mã lỗi mới thành công!", "item": res.data[0]}

        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Không thể lưu dữ liệu vào cơ sở dữ liệu."},
        )
    except Exception as e:
        logger.error(f"❌ Lỗi tạo mã lỗi: {e}", exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Lỗi hệ thống. Vui lòng kiểm tra log máy chủ."},
        )


# ==================== 4. API CẬP NHẬT MÃ LỖI ====================

@router.post("/api/update/{error_id}")
async def api_update_error_code(
    error_id: str,
    payload: ErrorCodePayloadSchema,
    current_user: dict = Depends(require_login),
):
    if not can_access("inventory_error_codes_manage", current_user):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Bạn không có quyền chỉnh sửa mã lỗi!"},
        )

    if not _is_valid_uuid(error_id):
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": "ID mã lỗi không hợp lệ!"},
        )
    try:
        old_res = await run_in_threadpool(
            lambda: supabase_admin.table("printer_error_codes").select("id").eq("id", error_id).execute()
        )
        if not old_res.data:
            return JSONResponse(
                status_code=status.HTTP_404_NOT_FOUND,
                content={"success": False, "message": "Không tìm thấy mã lỗi cần cập nhật!"},
            )

            is_dup = await run_in_threadpool(
            lambda: _has_duplicate_error_code(
                payload.brand_name, payload.error_code, exclude_id=error_id
            )
        )
        if is_dup:
            return JSONResponse(
                status_code=status.HTTP_400_BAD_REQUEST,
                content={
                    "success": False,
                    "message": f"⚠️ Mã lỗi '{payload.error_code}' của hãng {payload.brand_name} đã tồn tại ở mục khác!",
                },
            )

        staff_name = get_staff_display_name(current_user)
        update_data = {
            "error_code": payload.error_code,
            "brand_name": payload.brand_name,
            "models_applied": (payload.models_applied or "").strip(),
            "category": (payload.category or "").strip() or "In phun",
            "severity": payload.severity,
            "title": payload.title,
            "symptoms": (payload.symptoms or "").strip(),
            "causes": _clean_str_list(payload.causes),
            "steps": _clean_str_list(payload.steps),
            "parts_needed": (payload.parts_needed or "").strip(),
            "zalo_template": (payload.zalo_template or "").strip(),
            "updated_by": staff_name,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }

        res = await run_in_threadpool(
            lambda: supabase_admin.table("printer_error_codes")
            .update(update_data)
            .eq("id", error_id)
            .execute()
        )
        if res.data:
            return {"success": True, "message": "Cập nhật mã lỗi thành công!", "item": res.data[0]}

        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": "Không thể cập nhật mã lỗi."},
        )
    except Exception as e:
        logger.error(f"❌ Lỗi cập nhật mã lỗi ({error_id}): {e}", exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Lỗi hệ thống. Vui lòng kiểm tra log máy chủ."},
        )


# ==================== 5. API XÓA MÃ LỖI ====================

@router.delete("/api/delete/{error_id}")
async def api_delete_error_code(
    error_id: str,
    current_user: dict = Depends(require_login),
):
    if not can_access("inventory_error_codes_manage", current_user):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Bạn không có quyền xóa mã lỗi!"},
        )

    if not _is_valid_uuid(error_id):
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": "ID mã lỗi không hợp lệ!"},
        )
    try:
        res = await run_in_threadpool(
            lambda: supabase_admin.table("printer_error_codes").delete().eq("id", error_id).execute()
        )
        if res.data:
            return {"success": True, "message": "Đã xóa mã lỗi thành công!"}

        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"success": False, "message": "Không tìm thấy mã lỗi hoặc đã bị xóa trước đó."},
        )
    except Exception as e:
        logger.error(f"❌ Lỗi xóa mã lỗi ({error_id}): {e}", exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Lỗi hệ thống. Vui lòng kiểm tra log máy chủ."},
        )

# ==================== 6. TẢI FILE MẪU & IMPORT EXCEL ====================

@router.get("/api/import-template")
async def api_download_import_template(current_user: dict = Depends(require_login)):
    if not can_access("inventory_error_codes_manage", current_user):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Bạn không có quyền tải file mẫu import mã lỗi!"},
        )
    try:
        xlsx_bytes = await run_in_threadpool(_build_excel_template_bytes)
        return Response(
            content=xlsx_bytes,
            media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            headers={
                "Content-Disposition": 'attachment; filename="mau_import_ma_loi_may_in.xlsx"',
                "Cache-Control": "no-store",
            },
        )
    except Exception as e:
        logger.error(f"❌ Lỗi tạo file mẫu Excel mã lỗi: {e}", exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Không thể tạo file mẫu Excel. Vui lòng kiểm tra log máy chủ."},
        )


@router.post("/api/import-excel")
async def api_import_error_codes_excel(
    file: UploadFile = File(...),
    mode: str = Form("skip"),
    current_user: dict = Depends(require_login),
):
    if not can_access("inventory_error_codes_manage", current_user):
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"success": False, "message": "⛔ Bạn không có quyền import mã lỗi từ Excel!"},
        )
    if not (file.filename or "").strip().lower().endswith(".xlsx"):
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": "Chỉ hỗ trợ file định dạng .xlsx. Vui lòng tải file mẫu!"},
        )
    raw_bytes = await file.read(EXCEL_IMPORT_MAX_BYTES + 1)
    if not raw_bytes:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": "File Excel đang rỗng!"},
        )
    if len(raw_bytes) > EXCEL_IMPORT_MAX_BYTES:
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"success": False, "message": "Dung lượng file vượt quá giới hạn 5 MB!"},
        )
    clean_mode = "update" if (mode or "").strip().lower() == "update" else "skip"
    try:
        staff_name = get_staff_display_name(current_user)
        ok, msg, summary, errors = await run_in_threadpool(
            lambda: _parse_and_import_excel(raw_bytes, clean_mode, staff_name)
        )
        if not ok:
            return JSONResponse(status_code=status.HTTP_400_BAD_REQUEST, content={"success": False, "message": msg})
        return {"success": True, "message": msg, "summary": summary, "errors": errors}
    except Exception as e:
        logger.error(f"❌ Lỗi import mã lỗi từ Excel: {e}", exc_info=True)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={"success": False, "message": "Lỗi hệ thống khi import Excel. Vui lòng kiểm tra log máy chủ."},
        )