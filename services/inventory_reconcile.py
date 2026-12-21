"""Đối soát và thu hồi thẻ Base Workflow Dọn máy (#19844) với kho inventory_serials."""
import asyncio
import logging
import re
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

from services.base_client import base_client

logger = logging.getLogger("uvicorn.error")

TABLE_SERIALS = "inventory_serials"
TABLE_SYNC = "inventory_base_sync"

QUERY_CHUNK_SIZE = 100
DB_PAGE_SIZE = 1000
MAX_SCAN_JOBS = 5000
SCAN_PAGE_LIMIT = 500
MAX_DETAIL_FETCH = 300
DETAIL_CONCURRENCY = 5
WITHDRAW_CONCURRENCY = 4
MAX_RESULT_ROWS = 300

UNASSIGNED_BATCH_LABEL = "(không gán lô)"
WITHDRAW_CONFIRMATION = "THU HOI"
SYNC_SOURCE_RECONCILE = "base_reconcile"
WITHDRAW_REASON_KEYWORDS = ("thu hoi", "huy", "nhap sai", "nhap nham", "trung", "khong can", "sai")
DONE_MARKERS = {"done", "finished", "success", "completed"}
SUCCESS_OUTCOMES = {"withdrawn", "already"}

# Serial đang được đẩy/thu hồi ở phiên khác (dùng chung với /sync-base)
IN_FLIGHT_LOCK = threading.Lock()
IN_FLIGHT_SERIAL_IDS: Set[str] = set()

_job_serial_cache: Dict[str, str] = {}
_JOB_SERIAL_CACHE_MAX = 20000
_reconcile_lock = asyncio.Lock()


class BaseScanError(Exception):
    def __init__(self, message: str, *, unavailable: bool = False):
        super().__init__(message)
        self.unavailable = unavailable


class ReconcileBusy(Exception):
    pass


class WithdrawError(Exception):
    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.status_code = status_code


# ==================== CHIA SẺ KHÓA SERIAL ====================
def claim_serials(serial_ids: Iterable[Any]) -> List[str]:
    """Giữ chỗ các serial; nếu có serial đang bận thì trả danh sách bận và không giữ gì."""
    wanted = {str(s) for s in serial_ids if s}
    with IN_FLIGHT_LOCK:
        busy = sorted(wanted & IN_FLIGHT_SERIAL_IDS)
        if not busy:
            IN_FLIGHT_SERIAL_IDS.update(wanted)
    return busy


def release_serials(serial_ids: Iterable[Any]) -> None:
    with IN_FLIGHT_LOCK:
        IN_FLIGHT_SERIAL_IDS.difference_update({str(s) for s in serial_ids if s})


def claim_available_serials(serial_ids: Iterable[Any]) -> Tuple[Set[str], List[str]]:
    """Giữ chỗ các serial chưa bận; trả (đã giữ chỗ, đang bận ở phiên khác)."""
    wanted = {str(s) for s in serial_ids if s}
    with IN_FLIGHT_LOCK:
        busy = sorted(wanted & IN_FLIGHT_SERIAL_IDS)
        available = wanted - IN_FLIGHT_SERIAL_IDS
        IN_FLIGHT_SERIAL_IDS.update(available)
    return available, busy


# ==================== HELPER DB ====================
def chunked_in_select(
    db: Any,
    table: str,
    cols: str,
    filter_col: str,
    values: Iterable[Any],
    chunk_size: int = QUERY_CHUNK_SIZE,
) -> List[dict]:
    out: List[dict] = []
    uniq = list(dict.fromkeys(str(v) for v in values if v))
    for i in range(0, len(uniq), chunk_size):
        rows = db.table(table).select(cols).in_(filter_col, uniq[i:i + chunk_size]).execute().data or []
        out.extend(rows)
    return out


def is_duplicate_err(exc: Exception) -> bool:
    s = str(exc).lower()
    return "23505" in s or "duplicate" in s


_MISSING_SYNC_COLS_TTL = 300.0
_missing_sync_cols: Dict[str, float] = {}
_missing_sync_cols_lock = threading.Lock()


def _friendly_sync_db_error(exc: Exception) -> str:
    msg = str(exc)
    if "23502" in msg:
        return "Thiếu dữ liệu bắt buộc khi lưu liên kết (chi tiết đã ghi log server)."
    if "PGRST205" in msg or "Could not find the table" in msg:
        return "Bảng dữ liệu đối soát chưa sẵn sàng trên DB."
    return "Không ghi được liên kết vào DB (chi tiết đã ghi log server)."


def insert_sync_row(db: Any, row: Dict[str, Any], max_attempts: int = 12) -> Optional[Dict[str, Any]]:
    """Insert vào inventory_base_sync, tự bỏ các cột bảng chưa có (PGRST204) và dự phòng 23502 counter_date."""
    now = time.time()
    payload = dict(row)
    with _missing_sync_cols_lock:
        for c in [k for k, exp in _missing_sync_cols.items() if exp <= now]:
            _missing_sync_cols.pop(c, None)
        for c in _missing_sync_cols:
            payload.pop(c, None)

    last_exc: Optional[Exception] = None

    for _ in range(max_attempts):
        try:
            res = db.table(TABLE_SYNC).insert(payload).execute()
            return res.data[0] if res.data else None
        except Exception as exc:
            last_exc = exc
            msg = str(exc)
            missing = re.search(r"Could not find the '([^']+)' column", msg)
            col = missing.group(1) if missing else None
            if col and col in payload:
                payload.pop(col, None)
                with _missing_sync_cols_lock:
                    _missing_sync_cols[col] = time.time() + _MISSING_SYNC_COLS_TTL
                logger.warning(f"[INVENTORY-BASE] Bảng {TABLE_SYNC} thiếu cột '{col}', bỏ cột này và ghi lại.")
                continue
            if "23502" in msg and "counter_date" in msg and payload.get("counter_date") is None:
                payload["counter_date"] = "0"
                logger.warning(
                    f"[INVENTORY-BASE] Cột counter_date đang NOT NULL, tạm ghi '0' cho job={payload.get('base_job_id')}. "
                    "Nên chạy ALTER TABLE public.inventory_base_sync ALTER COLUMN counter_date DROP NOT NULL."
                )
                continue
            if "PGRST205" in msg or "Could not find the table" in msg:
                raise RuntimeError(
                    f"Bảng public.{TABLE_SYNC} chưa tồn tại. Hãy chạy schema_inventory_tables.sql trên Supabase."
                ) from exc
            raise

    raise RuntimeError(f"Không ghi được {TABLE_SYNC} sau {max_attempts} lần thử: {last_exc}")


def load_serials_by_status(
    db: Any, statuses: Iterable[str] = ("pending",), batch_code: Optional[str] = None
) -> List[dict]:
    out: List[dict] = []
    offset = 0
    while True:
        q = (
            db.table(TABLE_SERIALS)
            .select("id, serial_number, status, batch_code, model_name")
            .in_("status", list(statuses))
        )
        if batch_code:
            q = q.eq("batch_code", batch_code)
        rows = q.order("id").range(offset, offset + DB_PAGE_SIZE - 1).execute().data or []
        out.extend(rows)
        if len(rows) < DB_PAGE_SIZE:
            break
        offset += DB_PAGE_SIZE
    return out


def load_known_job_ids(db: Any, job_ids: Iterable[str]) -> Set[str]:
    rows = chunked_in_select(db, TABLE_SYNC, "base_job_id", "base_job_id", job_ids)
    return {str(r["base_job_id"]).strip() for r in rows if r.get("base_job_id")}


def _helpers():
    from routers import sync as sync_router
    from routers import webhook as wh

    return sync_router, wh


_INVALID_SERIAL_TOKENS = {
    "", "N/A", "NA", "NONE", "NULL", "KHONGCO", "KHÔNGCÓ",
    "CHUACO", "CHƯACÓ", "CHUARO", "CHƯARÕ", "UNKNOWN", "-", "--", "---", "0",
}


def _norm_serial(raw: Any) -> str:
    norm = re.sub(r"\s+", "", str(raw or "")).upper().strip()
    return "" if norm in _INVALID_SERIAL_TOKENS else norm


# ==================== QUÉT THẺ TRÊN BASE ====================
def _extract_job_serial(job: dict) -> str:
    sync_router, wh = _helpers()
    cf = sync_router._extract_safe_custom_fields(job, wh._extract_form_custom_fields, wh._merge_non_empty)
    raw = wh.clean_base_value(
        job.get("custom_so_serial")
        or cf.get("so_serial")
        or wh._scan_custom_field(cf, ("so_serial", "serial", "seria"))
    )
    return _norm_serial(raw)


def _extract_job_counter(job: dict) -> Optional[str]:
    sync_router, wh = _helpers()
    cf = sync_router._extract_safe_custom_fields(job, wh._extract_form_custom_fields, wh._merge_non_empty)
    raw = wh.clean_base_value(
        job.get("custom_counter") or cf.get("counter") or wh._scan_custom_field(cf, ("counter", "bo_dem"))
    )
    digits = re.sub(r"\D", "", raw)
    return digits or None


def _stage_name(job: dict) -> str:
    stage = job.get("stage") if isinstance(job.get("stage"), dict) else {}
    return str(stage.get("name") or job.get("stage_name") or "").strip()


def _is_done_job(job: dict) -> bool:
    stage = job.get("stage") if isinstance(job.get("stage"), dict) else {}
    return (
        str(stage.get("metatype") or job.get("metatype") or "").strip().lower() in DONE_MARKERS
        or str(job.get("state") or "").strip().lower() in DONE_MARKERS
        or str(job.get("status") or "").strip().lower() in DONE_MARKERS
    )


def _remember_serial(job_id: str, serial: str) -> None:
    if len(_job_serial_cache) >= _JOB_SERIAL_CACHE_MAX:
        _job_serial_cache.clear()
    _job_serial_cache[job_id] = serial


async def scan_base_cleaning_jobs(db: Any, *, max_jobs: int = MAX_SCAN_JOBS) -> Dict[str, Any]:
    """Quét toàn bộ thẻ còn hiệu lực của workflow Dọn máy và trích serial (phân trang, có giới hạn an toàn).

    Mỗi record: {job_id, serial_norm, name, part_type, stage, counter, known}; known=True nếu job đã có trong inventory_base_sync.
    """
    sync_router, wh = _helpers()
    token, wf_id = await base_client.get_token_and_wf("cleaning")
    if not token or not wf_id:
        raise BaseScanError("Chưa cấu hình Access Token Base cho quy trình Dọn máy.", unavailable=True)
    expected_wf = str(wf_id).strip()

    jobs = await base_client.fetch_jobs(
        "cleaning", max_items=max_jobs, page_limit=SCAN_PAGE_LIMIT, page_keys=("page", "page_id")
    )
    if jobs is None:
        raise BaseScanError("Không kết nối được Base API để đọc danh sách thẻ Dọn máy.")

    all_ids = [str(j.get("id") or "").strip() for j in jobs if str(j.get("id") or "").strip()]
    known_rows = await asyncio.to_thread(
        chunked_in_select, db, TABLE_SYNC, "serial_id, base_job_id, base_job_name", "base_job_id", all_ids
    )
    known_ids = {str(r["base_job_id"]).strip() for r in known_rows if r.get("base_job_id")}

    def _usable(job: dict) -> bool:
        wf = sync_router._extract_job_wf_id(job)
        if wf and wf != expected_wf:
            return False
        return not sync_router._is_cleaning_job_archived_or_failed(job, wh._norm_vn_text)

    ignored = 0
    valid: List[dict] = []
    for job in jobs:
        if str(job.get("id") or "").strip() and _usable(job):
            valid.append(job)
        else:
            ignored += 1

    sem = asyncio.Semaphore(DETAIL_CONCURRENCY)
    budget = {"left": MAX_DETAIL_FETCH}
    stats = {"unresolved": 0, "detail_errors": 0}

    async def _resolve(job: dict) -> Optional[dict]:
        jid = str(job.get("id") or "").strip()
        serial = _extract_job_serial(job)
        if not serial and jid in _job_serial_cache:
            serial = _job_serial_cache[jid]
        elif not serial and jid not in known_ids:
            if budget["left"] <= 0:
                stats["unresolved"] += 1
                return None
            budget["left"] -= 1
            async with sem:
                detail = await base_client.fetch_job_detail(jid, preferred_apps=["cleaning"])
            if not isinstance(detail, dict):
                stats["detail_errors"] += 1
                return None
            job = sync_router._merge_base_job_detail(job, detail, wh._merge_non_empty)
            if not _usable(job):
                return None
            serial = _extract_job_serial(job)
            if serial:
                _remember_serial(jid, serial)

        name = str(job.get("name") or job.get("title") or "").strip()
        _, part_label = wh._parse_cleaning_task_name(name)
        return {
            "job_id": jid,
            "serial_norm": serial,
            "name": name,
            "part_type": wh._detect_cleaning_part_type(part_label),
            "stage": _stage_name(job),
            "counter": _extract_job_counter(job),
            "known": jid in known_ids,
        }

    resolved = await asyncio.gather(*[_resolve(j) for j in valid])
    return {
        "records": [r for r in resolved if r],
        "known_rows": known_rows,
        "fetched": len(jobs),
        "ignored": ignored,
        "truncated": len(jobs) >= max_jobs,
        "unresolved": stats["unresolved"],
        "detail_errors": stats["detail_errors"],
        "workflow_id": expected_wf,
    }


def _scan_warnings(scan: Dict[str, Any]) -> List[str]:
    out: List[str] = []
    if scan.get("truncated"):
        out.append(
            f"Đã đạt giới hạn an toàn {MAX_SCAN_JOBS} thẻ mới nhất; các thẻ cũ hơn chưa được đối soát."
        )
    if scan.get("unresolved"):
        out.append(f"{scan['unresolved']} thẻ chưa đọc được serial do vượt giới hạn tra cứu chi tiết, hãy đối soát lại.")
    if scan.get("detail_errors"):
        out.append(f"{scan['detail_errors']} thẻ lỗi khi đọc chi tiết từ Base.")
    return out


# ==================== ĐỐI SOÁT ====================
def _entry_prefix(name: str) -> Optional[str]:
    m = re.match(r"^(\d{6})\s", name or "")
    return m.group(1) if m else None


def _build_sync_row(serial_row: dict, rec: dict, actor: str, workflow_id: str) -> Dict[str, Any]:
    wf_val: Any = int(workflow_id) if str(workflow_id).isdigit() else workflow_id
    row: Dict[str, Any] = {
        "serial_id": serial_row["id"],
        "serial_number": serial_row.get("serial_number"),
        "part_type": rec["part_type"],
        "base_workflow_id": wf_val,
        "base_job_id": rec["job_id"],
        "base_job_name": rec["name"],
        "base_stage": rec.get("stage") or "Tiếp Nhận Thiết Bị",
        "is_base_done": False,
        "is_base_failed": False,
        "kanban_confirmed": False,
        "batch_code": (serial_row.get("batch_code") or "").strip() or None,
        "synced_by": f"{actor} (đối soát Base)",
        "sync_source": SYNC_SOURCE_RECONCILE,
    }
    prefix = _entry_prefix(rec["name"])
    if prefix:
        row["entry_date_prefix"] = prefix
    if rec.get("counter") is not None:
        row["counter_date"] = rec["counter"]
    return row


def _link_cards(db: Any, pairs: List[tuple], actor: str, workflow_id: str) -> List[Dict[str, Any]]:
    """Ghi liên kết thẻ Base -> serial. Chạy trong lock của webhook để không đua với liên kết tự động."""
    out: List[Dict[str, Any]] = []
    already_linked_job_ids = set(load_known_job_ids(db, [rec["job_id"] for _row, rec in pairs]))
    existing_parts_by_serial: Dict[str, Set[str]] = {}
    try:
        ex_rows = chunked_in_select(
            db, TABLE_SYNC, "serial_id, part_type", "serial_id", [str(row["id"]) for row, _rec in pairs]
        )
        for r in ex_rows:
            sid = str(r.get("serial_id") or "")
            pt = str(r.get("part_type") or "")
            if sid and pt:
                existing_parts_by_serial.setdefault(sid, set()).add(pt)
    except Exception as exc:
        logger.warning(f"[INVENTORY-BASE] Không kiểm tra trước được part_type trùng: {exc}")

    for serial_row, rec in pairs:
        sid = str(serial_row["id"])
        pt = rec["part_type"]
        base = {"serial_id": sid, "job_id": rec["job_id"], "part_type": pt, "name": rec["name"]}
        if rec["job_id"] in already_linked_job_ids:
            out.append({**base, "status": "duplicate"})
            continue
        used_parts = existing_parts_by_serial.get(sid, set())
        conflict = (
            pt in used_parts
            or (pt in ("head", "body") and "full" in used_parts)
            or (pt == "full" and bool(used_parts & {"head", "body"}))
        )
        if conflict:
            logger.warning(
                f"[INVENTORY-BASE] Thẻ Base trùng cụm serial_id={sid} part_type={pt} job_id={rec['job_id']} "
                f"(đã có={sorted(used_parts)})"
            )
            out.append({
                **base,
                "status": "error",
                "error": f"Serial đã có thẻ liên kết trùng quy cách ({', '.join(sorted(used_parts))}), vui lòng kiểm tra thẻ trùng trên Base.",
            })
            continue
        try:
            insert_sync_row(db, _build_sync_row(serial_row, rec, actor, workflow_id))
            existing_parts_by_serial.setdefault(sid, set()).add(pt)
            already_linked_job_ids.add(rec["job_id"])
            out.append({**base, "status": "linked"})
        except Exception as exc:
            logger.error(
                f"[INVENTORY-BASE] Lỗi ghi liên kết job_id={rec['job_id']} serial_id={sid} name={rec['name']!r}: {exc}",
                exc_info=True,
            )
            if is_duplicate_err(exc):
                if "part_type" in str(exc).lower():
                    out.append({**base, "status": "error", "error": "Phát hiện thẻ Base trùng quy cách cho cùng serial."})
                else:
                    out.append({**base, "status": "duplicate"})
            else:
                out.append({**base, "status": "error", "error": _friendly_sync_db_error(exc)})
    return out


def _enrich_known_rows(db: Any, items: List[tuple]) -> None:
    """Bổ sung tên thẻ/lô cho dòng liên kết tối thiểu do webhook tạo sớm."""
    for serial_row, rec in items:
        patch: Dict[str, Any] = {"base_job_name": rec["name"]}
        if (serial_row.get("batch_code") or "").strip():
            patch["batch_code"] = serial_row["batch_code"].strip()
        prefix = _entry_prefix(rec["name"])
        if prefix:
            patch["entry_date_prefix"] = prefix
        try:
            db.table(TABLE_SYNC).update(patch).eq("base_job_id", rec["job_id"]).execute()
        except Exception as exc:
            logger.warning(f"[INVENTORY-BASE] Không bổ sung được metadata job={rec['job_id']}: {exc}")


def _promote_verified(db: Any, serial_ids: List[str]) -> int:
    updated = 0
    for i in range(0, len(serial_ids), QUERY_CHUNK_SIZE):
        chunk = serial_ids[i:i + QUERY_CHUNK_SIZE]
        res = db.table(TABLE_SERIALS).update({"status": "verified"}).in_("id", chunk).eq("status", "pending").execute()
        updated += len(res.data or [])
    return updated


async def _link_lock() -> asyncio.Lock:
    _, wh = _helpers()
    return wh._cleaning_upsert_lock


async def reconcile_inventory_with_base(
    db: Any,
    *,
    actor: str,
    serial_rows: Optional[List[dict]] = None,
    batch_code: Optional[str] = None,
    wait: bool = False,
    max_jobs: int = MAX_SCAN_JOBS,
    already_claimed: bool = False,
) -> Dict[str, Any]:
    """Đối chiếu serial trong kho với thẻ Base; thẻ khớp được liên kết và đơn pending chuyển verified.

    serial_rows=None: đối soát toàn bộ đơn pending (tùy chọn giới hạn theo batch_code).
    wait=False: báo ReconcileBusy nếu đang có tiến trình đối soát khác.
    already_claimed=True: caller đã giữ IN_FLIGHT_SERIAL_IDS (dùng từ sync-base).
    """
    if _reconcile_lock.locked() and not wait:
        raise ReconcileBusy("Tiến trình đối soát Base đang chạy, vui lòng đợi hoàn tất.")
    async with _reconcile_lock:
        return await _reconcile_locked(db, actor, serial_rows, batch_code, max_jobs, already_claimed)


async def _reconcile_locked(
    db: Any,
    actor: str,
    serial_rows: Optional[List[dict]],
    batch_code: Optional[str],
    max_jobs: int,
    already_claimed: bool = False,
) -> Dict[str, Any]:
    if serial_rows is None:
        serial_rows = await asyncio.to_thread(load_serials_by_status, db, ("pending",), batch_code)

    total_target_serials = len(serial_rows)
    result: Dict[str, Any] = {
        "ok": True,
        "pending_serials": total_target_serials,
        "scanned_jobs": 0,
        "linked_serials": 0,
        "matched_serials": 0,
        "matched_jobs": 0,
        "already_linked": 0,
        "known_jobs_total": 0,
        "unmatched_serials": 0,
        "failed_jobs": 0,
        "affected_items": 0,
        "warnings": [],
        "results": [],
        "serial_jobs": {},
    }
    if not serial_rows:
        return result

    claimed: Set[str] = set()
    busy_ids: List[str] = []
    if not already_claimed:
        claimed, busy_ids = claim_available_serials(str(r["id"]) for r in serial_rows)
        if busy_ids:
            result["warnings"].append(f"{len(busy_ids)} đơn đang được đẩy hoặc thu hồi ở phiên khác nên tạm bỏ qua.")
            serial_rows = [r for r in serial_rows if str(r["id"]) in claimed]
            if not serial_rows:
                return result

    try:
        by_norm: Dict[str, List[dict]] = {}
        for r in serial_rows:
            n = _norm_serial(r.get("serial_number"))
            if n:
                by_norm.setdefault(n, []).append(r)
        by_id = {str(r["id"]): r for r in serial_rows}

        scan = await scan_base_cleaning_jobs(db, max_jobs=max_jobs)
        result["scanned_jobs"] = scan["fetched"]
        result["warnings"].extend(_scan_warnings(scan))
        records = scan["records"]

        known_by_job = {
            str(r["base_job_id"]): r for r in scan.get("known_rows", []) if r.get("base_job_id")
        }
        result["known_jobs_total"] = len(known_by_job)

        serial_jobs: Dict[str, List[dict]] = {}
        to_enrich: List[tuple] = []
        to_link: List[tuple] = []
        for rec in records:
            brief = {"job_id": rec["job_id"], "part_type": rec["part_type"], "name": rec["name"]}
            if rec["known"]:
                sid = str((known_by_job.get(rec["job_id"]) or {}).get("serial_id") or "")
                if sid in by_id:
                    result["already_linked"] += 1
                    serial_jobs.setdefault(sid, []).append({**brief, "status": "already_linked"})
                    if not (known_by_job[rec["job_id"]].get("base_job_name") or "").strip():
                        to_enrich.append((by_id[sid], rec))
                continue
            rows = by_norm.get(rec["serial_norm"])
            if rows:
                if len(rows) > 1:
                    result["warnings"].append(
                        f"Serial {rows[0].get('serial_number') or rec['serial_norm']} có {len(rows)} bản ghi trùng trong kho; "
                        f"tạm dừng tự liên kết thẻ {rec['job_id']} để tránh gắn nhầm."
                    )
                    for dup_r in rows:
                        serial_jobs.setdefault(str(dup_r["id"]), []).append(
                            {**brief, "status": "error", "error": "Có nhiều đơn trùng serial trong kho."}
                        )
                    result["failed_jobs"] += 1
                    continue
                to_link.append((rows[0], rec))

        outcomes: List[Dict[str, Any]] = []
        if to_link:
            lock = await _link_lock()
            async with lock:
                outcomes = await asyncio.to_thread(_link_cards, db, to_link, actor, scan["workflow_id"])
        if to_enrich:
            await asyncio.to_thread(_enrich_known_rows, db, to_enrich)

        new_serial_ids: Set[str] = set()
        for o in outcomes:
            brief = {"job_id": o["job_id"], "part_type": o["part_type"], "name": o["name"]}
            sid = o["serial_id"]
            if o["status"] == "linked":
                result["matched_jobs"] += 1
                new_serial_ids.add(sid)
                serial_jobs.setdefault(sid, []).append({**brief, "status": "linked"})
            elif o["status"] == "duplicate":
                result["already_linked"] += 1
                serial_jobs.setdefault(sid, []).append({**brief, "status": "already_linked"})
            else:
                result["failed_jobs"] += 1
                err_text = o.get("error", "Không ghi được liên kết vào DB.")
                result["warnings"].append(f"Lỗi ghi liên kết thẻ {o['job_id']}: {err_text}")
                serial_jobs.setdefault(sid, []).append({**brief, "status": "error", "error": err_text})

        promote = [
            sid
            for sid in serial_jobs
            if str(by_id[sid].get("status") or "").lower() == "pending"
            and all(j["status"] != "error" for j in serial_jobs[sid])
        ]
        if promote:
            result["affected_items"] = await asyncio.to_thread(_promote_verified, db, promote)

        result["linked_serials"] = len(new_serial_ids)
        result["matched_serials"] = sum(1 for js in serial_jobs.values() if any(j["status"] != "error" for j in js))
        result["unmatched_serials"] = max(0, len(by_id) - len(serial_jobs))
        result["serial_jobs"] = serial_jobs
        result["results"] = [
            {
                "serial_id": sid,
                "serial_number": by_id[sid].get("serial_number"),
                "ok": all(j["status"] != "error" for j in js),
                "jobs": js,
            }
            for sid, js in serial_jobs.items()
            if sid in new_serial_ids or any(j["status"] == "error" for j in js)
        ][:MAX_RESULT_ROWS]
    finally:
        if claimed:
            release_serials(claimed)

    logger.info(
        f"[INVENTORY-AUDIT] reconcile actor={actor} scanned={result['scanned_jobs']} "
        f"new_serials={result['linked_serials']} new_jobs={result['matched_jobs']} "
        f"already={result['already_linked']} unmatched={result['unmatched_serials']} failed={result['failed_jobs']}"
    )
    return result


# ==================== THU HỒI THEO LÔ ====================
def _paged(db: Any, table: str, cols: str, col: str, value: str) -> List[dict]:
    out: List[dict] = []
    offset = 0
    while True:
        rows = db.table(table).select(cols).eq(col, value).range(offset, offset + DB_PAGE_SIZE - 1).execute().data or []
        out.extend(rows)
        if len(rows) < DB_PAGE_SIZE:
            break
        offset += DB_PAGE_SIZE
    return out


def _load_batch_db_state(db: Any, batch_code: str) -> Dict[str, Any]:
    batch_sync = _paged(db, TABLE_SYNC, "*", "batch_code", batch_code)
    batch_serials = _paged(db, TABLE_SERIALS, "id", "batch_code", batch_code)
    serial_ids = {str(r["serial_id"]) for r in batch_sync if r.get("serial_id")}
    serial_ids |= {str(r["id"]) for r in batch_serials}

    sync_rows: Dict[tuple, dict] = {}
    for r in batch_sync + chunked_in_select(db, TABLE_SYNC, "*", "serial_id", serial_ids):
        sync_rows[(str(r.get("serial_id")), str(r.get("part_type")), str(r.get("base_job_id")))] = r
    serial_rows = chunked_in_select(db, TABLE_SERIALS, "id, serial_number, status, batch_code", "id", serial_ids)
    return {"serial_ids": serial_ids, "sync_rows": list(sync_rows.values()), "serial_rows": serial_rows}


async def plan_batch_withdrawal(db: Any, batch_code: str) -> Dict[str, Any]:
    """Liệt kê mọi thẻ Base thuộc các serial của lô: từ inventory_base_sync và thẻ cùng serial đang có trên Base."""
    batch_code = (batch_code or "").strip()
    if not batch_code or batch_code == UNASSIGNED_BATCH_LABEL:
        raise WithdrawError("Vui lòng chọn một mã lô cụ thể để thu hồi.")

    state = await asyncio.to_thread(_load_batch_db_state, db, batch_code)
    serials = {str(r["id"]): r for r in state["serial_rows"]}
    norm_to_sid = {_norm_serial(r.get("serial_number")): sid for sid, r in serials.items() if r.get("serial_number")}

    jobs: List[Dict[str, Any]] = []
    orphans: List[Dict[str, Any]] = []
    known_job_ids: Set[str] = set()
    for r in state["sync_rows"]:
        sid = str(r.get("serial_id") or "")
        base = {
            "serial_id": sid,
            "serial_number": r.get("serial_number") or (serials.get(sid) or {}).get("serial_number"),
            "part_type": r.get("part_type"),
            "name": r.get("base_job_name") or "",
            "synced_at": r.get("synced_at"),
            "synced_by": r.get("synced_by"),
            "workflow_id": str(r.get("base_workflow_id") or "").strip(),
        }
        jid = str(r.get("base_job_id") or "").strip()
        if jid:
            if jid in known_job_ids:
                continue
            known_job_ids.add(jid)
            jobs.append({**base, "job_id": jid, "source": "app"})
        else:
            orphans.append(base)

    warnings: List[str] = []
    scan_ok = False
    try:
        scan = await scan_base_cleaning_jobs(db)
        scan_ok = True
        warnings.extend(_scan_warnings(scan))
        for rec in scan["records"]:
            sid = norm_to_sid.get(rec["serial_norm"])
            if sid and rec["job_id"] not in known_job_ids and not rec["known"]:
                known_job_ids.add(rec["job_id"])
                jobs.append(
                    {
                        "serial_id": sid,
                        "serial_number": serials[sid].get("serial_number"),
                        "part_type": rec["part_type"],
                        "name": rec["name"],
                        "synced_at": None,
                        "synced_by": None,
                        "workflow_id": scan["workflow_id"],
                        "job_id": rec["job_id"],
                        "source": "base",
                    }
                )
    except BaseScanError as exc:
        warnings.append(f"Không quét được Base để tìm thẻ tạo ngoài App: {exc}")

    return {
        "batch_code": batch_code,
        "serials": serials,
        "jobs": jobs,
        "orphans": orphans,
        "scan_ok": scan_ok,
        "warnings": warnings,
    }


def _pick_reason(reasons: List[dict]) -> str:
    _, wh = _helpers()
    for r in reasons:
        name = wh._norm_vn_text(r.get("name") or "")
        if any(k in name for k in WITHDRAW_REASON_KEYWORDS):
            return r["id"]
    return reasons[0]["id"] if len(reasons) == 1 else ""


async def resolve_failed_reason(configured: str = "", requested: str = "") -> Dict[str, Any]:
    """Chọn failed_reason_id: ưu tiên lựa chọn của người dùng, rồi cấu hình, rồi tự nhận diện từ Base."""
    if (requested or "").strip():
        return {"id": requested.strip(), "source": "request", "options": []}
    if (configured or "").strip():
        return {"id": configured.strip(), "source": "config", "options": []}
    reasons = await base_client.fetch_workflow_failed_reasons("cleaning") or []
    picked = _pick_reason(reasons)
    return {"id": picked, "source": "auto" if picked else "", "options": reasons}


def _parse_ts(raw: Any) -> float:
    if not raw:
        return 0.0
    try:
        dt = datetime.fromisoformat(str(raw).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def preview_payload(plan: Dict[str, Any]) -> Dict[str, Any]:
    jobs = plan["jobs"]
    synced = [j for j in jobs if j.get("synced_at")]
    last = max(synced, key=lambda j: _parse_ts(j.get("synced_at"))) if synced else None
    return {
        "batch_code": plan["batch_code"],
        "serial_count": len(plan["serials"]),
        "job_count": len(jobs),
        "base_only_jobs": sum(1 for j in jobs if j["source"] == "base"),
        "orphan_rows": len(plan["orphans"]),
        "last_synced_at": last["synced_at"] if last else None,
        "last_synced_by": last["synced_by"] if last else None,
        "jobs": [
            {k: j.get(k) for k in ("job_id", "serial_number", "part_type", "name", "source", "synced_by")}
            for j in jobs[:MAX_RESULT_ROWS]
        ],
        "warnings": plan["warnings"],
    }


async def _inspect_job(job: Dict[str, Any], expected_wf: str) -> str:
    """active | already | done | wrong_workflow | unknown"""
    sync_router, wh = _helpers()
    if job.get("workflow_id") and job["workflow_id"] != expected_wf:
        return "wrong_workflow"
    detail = await base_client.fetch_job_detail(job["job_id"], preferred_apps=["cleaning"])
    if not isinstance(detail, dict):
        return "unknown"
    wf = sync_router._extract_job_wf_id(detail)
    if wf and wf != expected_wf:
        return "wrong_workflow"
    if sync_router._is_cleaning_job_archived_or_failed(detail, wh._norm_vn_text):
        return "already"
    if _is_done_job(detail):
        return "done"
    return "active"


def _apply_withdraw_to_db(db: Any, plan: Dict[str, Any], outcomes: Dict[str, str]) -> Dict[str, Any]:
    """Chỉ xóa liên kết của thẻ đã được Base xác nhận; chỉ chuyển rejected khi serial không còn thẻ hoạt động."""
    warnings: List[str] = []
    total_by_serial: Dict[str, int] = {}
    left_by_serial: Dict[str, int] = {}
    for j in plan["jobs"]:
        sid = j["serial_id"]
        total_by_serial[sid] = total_by_serial.get(sid, 0) + 1
        left_by_serial.setdefault(sid, 0)
        if outcomes.get(j["job_id"]) not in SUCCESS_OUTCOMES:
            left_by_serial[sid] += 1

    app_job_ids = [
        j["job_id"] for j in plan["jobs"] if j["source"] == "app" and outcomes.get(j["job_id"]) in SUCCESS_OUTCOMES
    ]
    try:
        for i in range(0, len(app_job_ids), QUERY_CHUNK_SIZE):
            db.table(TABLE_SYNC).delete().in_("base_job_id", app_job_ids[i:i + QUERY_CHUNK_SIZE]).execute()
    except Exception as exc:
        logger.error(f"[INVENTORY-BASE] Thu hồi lô {plan['batch_code']} lỗi xóa liên kết sync: {exc}", exc_info=True)
        warnings.append("Base đã thu hồi nhưng chưa gỡ được liên kết trong App, hãy chạy lại thu hồi.")
        return {"rejected": 0, "partial": 0, "warnings": warnings}

    # Dòng liên kết thiếu job_id chỉ gỡ được khi đã quét Base và serial không còn thẻ hoạt động
    orphan_serials = {o["serial_id"] for o in plan["orphans"] if o["serial_id"]}
    cleaned_orphans: Set[str] = set()
    if plan["scan_ok"]:
        for sid in orphan_serials:
            if left_by_serial.get(sid, 0) == 0:
                try:
                    db.table(TABLE_SYNC).delete().eq("serial_id", sid).is_("base_job_id", "null").execute()
                    cleaned_orphans.add(sid)
                except Exception as exc:
                    warnings.append(f"Không gỡ được liên kết thiếu job_id của serial {sid}: {exc}")
    elif orphan_serials:
        warnings.append("Còn liên kết thiếu job_id chưa xử lý vì không quét được Base.")

    # Chỉ serial thực sự có thẻ bị thu hồi mới được chuyển Từ chối (đơn chưa từng đẩy giữ nguyên)
    candidates = set(total_by_serial) | cleaned_orphans
    to_reject = [
        sid
        for sid in candidates
        if left_by_serial.get(sid, 0) == 0 and (sid not in orphan_serials or sid in cleaned_orphans)
    ]
    rejected = 0
    try:
        for i in range(0, len(to_reject), QUERY_CHUNK_SIZE):
            res = (
                db.table(TABLE_SERIALS)
                .update({"status": "rejected"})
                .in_("id", to_reject[i:i + QUERY_CHUNK_SIZE])
                .in_("status", ["pending", "verified"])
                .execute()
            )
            rejected += len(res.data or [])
    except Exception as exc:
        warnings.append(f"Không cập nhật được trạng thái đơn sang Từ chối: {exc}")
    partial = sum(1 for left in left_by_serial.values() if left > 0)
    return {"rejected": rejected, "partial": partial, "warnings": warnings}


async def withdraw_batch(
    db: Any,
    *,
    batch_code: str,
    actor: str,
    base_username: str,
    configured_reason_id: str = "",
    requested_reason_id: str = "",
) -> Dict[str, Any]:
    token, wf_id = await base_client.get_token_and_wf("cleaning")
    if not token or not wf_id:
        raise WithdrawError("Chưa cấu hình Access Token Base cho quy trình Dọn máy.")
    if not (base_username or "").strip():
        raise WithdrawError("Chưa có username Base của người thực hiện để thu hồi thẻ.")
    expected_wf = str(wf_id).strip()

    plan = await plan_batch_withdrawal(db, batch_code)
    jobs = plan["jobs"]
    result: Dict[str, Any] = {
        "ok": True,
        "complete": True,
        "batch_code": plan["batch_code"],
        "total_jobs": len(jobs),
        "withdrawn_jobs": 0,
        "already_withdrawn": 0,
        "failed_jobs": 0,
        "affected_items": 0,
        "partial_serials": 0,
        "warnings": list(plan["warnings"]),
        "results": [],
    }
    if not jobs and not plan["orphans"]:
        result["message"] = "Lô không còn thẻ cần thu hồi."
        return result

    busy = claim_serials(plan["serials"].keys())
    if busy:
        raise WithdrawError(f"Có {len(busy)} serial của lô đang được đẩy/thu hồi ở phiên khác, vui lòng thử lại sau.", 409)
    try:
        sem = asyncio.Semaphore(WITHDRAW_CONCURRENCY)

        async def _inspect(j: Dict[str, Any]) -> str:
            async with sem:
                return await _inspect_job(j, expected_wf)

        states = dict(zip((j["job_id"] for j in jobs), await asyncio.gather(*[_inspect(j) for j in jobs])))

        reason_id = ""
        if any(s == "active" for s in states.values()):
            reason = await resolve_failed_reason(configured_reason_id, requested_reason_id)
            reason_id = reason["id"]
            if not reason_id:
                raise WithdrawError(
                    "Chưa xác định được lý do thất bại trên Base. Hãy nhập 'ID lý do thất bại' trong Cấu hình Base "
                    "hoặc chọn lý do trước khi thu hồi."
                )

        note = f"Thu hồi lô {plan['batch_code']} từ App bởi {actor}"

        async def _withdraw(j: Dict[str, Any]) -> tuple:
            state = states[j["job_id"]]
            if state == "already":
                return j, "already", ""
            if state == "done":
                return j, "failed", "Thẻ đã hoàn thành trên Base, không thu hồi để tránh mất dữ liệu."
            if state == "wrong_workflow":
                return j, "failed", "Thẻ không thuộc workflow Dọn máy, bỏ qua."
            if state == "unknown":
                return j, "failed", "Không xác minh được trạng thái thẻ trên Base, bỏ qua để tránh thu hồi nhầm."
            async with sem:
                res = await base_client.mark_job_failed(j["job_id"], base_username, reason_id, note)
            if res.get("ok"):
                return j, "withdrawn", ""
            if res.get("not_found"):
                return j, "already", "Thẻ không còn tồn tại trên Base."
            return j, "failed", str(res.get("error") or "Base từ chối thu hồi")

        done = await asyncio.gather(*[_withdraw(j) for j in jobs])
        outcomes = {j["job_id"]: out for j, out, _err in done}

        db_state = await asyncio.to_thread(_apply_withdraw_to_db, db, plan, outcomes)
    finally:
        release_serials(plan["serials"].keys())

    for j, out, err in done:
        if out == "withdrawn":
            result["withdrawn_jobs"] += 1
        elif out == "already":
            result["already_withdrawn"] += 1
        else:
            result["failed_jobs"] += 1
    result["affected_items"] = db_state["rejected"]
    result["partial_serials"] = db_state["partial"]
    result["warnings"].extend(db_state["warnings"])
    result["complete"] = result["failed_jobs"] == 0 and not db_state["warnings"] and plan["scan_ok"]
    result["results"] = [
        {
            "job_id": j["job_id"],
            "serial_number": j.get("serial_number"),
            "part_type": j.get("part_type"),
            "name": j.get("name"),
            "source": j["source"],
            "status": out,
            "error": err,
        }
        for j, out, err in done
    ][:MAX_RESULT_ROWS]

    logger.info(
        f"[INVENTORY-AUDIT] withdraw_batch actor={actor} batch={plan['batch_code']} "
        f"at={datetime.now(timezone.utc).isoformat()} jobs={result['total_jobs']} "
        f"withdrawn={result['withdrawn_jobs']} already={result['already_withdrawn']} "
        f"failed={result['failed_jobs']} rejected_items={result['affected_items']}"
    )
    return result
