"""Test đối soát/thu hồi thẻ Base Dọn máy với Supabase và Base API giả lập.

Chạy: python -m unittest discover -s tests -t .
"""
import asyncio
import copy
import sys
import types
import unittest
from unittest import mock

# database.py thoát tiến trình nếu thiếu cấu hình Supabase nên thay bằng stub trước khi import ứng dụng
_db_stub = types.ModuleType("database")
_db_stub.settings = types.SimpleNamespace(
    SECRET_KEY="x" * 32, SUPABASE_URL="", SUPABASE_KEY="", SUPABASE_SERVICE_ROLE_KEY=""
)
_db_stub.supabase = None
_db_stub.supabase_admin = None
sys.modules["database"] = _db_stub

from fastapi import HTTPException  # noqa: E402

from services import inventory_reconcile as svc  # noqa: E402

WF = "19844"


class _Result:
    def __init__(self, data):
        self.data = data
        self.count = len(data)


class _Query:
    def __init__(self, db, table):
        self.db, self.table = db, table
        self.op, self.payload, self.filters = "select", None, []

    def select(self, *_a, **_k):
        self.op = "select"
        return self

    def insert(self, payload):
        self.op, self.payload = "insert", payload
        return self

    def upsert(self, payload, **_k):
        self.op, self.payload = "upsert", payload
        return self

    def update(self, payload):
        self.op, self.payload = "update", payload
        return self

    def delete(self):
        self.op = "delete"
        return self

    def eq(self, col, val):
        self.filters.append(("eq", col, val))
        return self

    def in_(self, col, vals):
        self.filters.append(("in", col, list(vals)))
        return self

    def is_(self, col, val):
        self.filters.append(("is", col, val))
        return self

    def order(self, *_a, **_k):
        return self

    def range(self, a, b):
        self._range = (a, b)
        return self

    def limit(self, _n):
        return self

    def _match(self, row):
        for kind, col, val in self.filters:
            if kind == "eq" and row.get(col) != val:
                return False
            if kind == "in" and row.get(col) not in val:
                return False
            if kind == "is" and not (val == "null" and row.get(col) is None):
                return False
        return True

    def execute(self):
        rows = self.db.tables.setdefault(self.table, [])
        if self.op == "insert":
            items = self.payload if isinstance(self.payload, list) else [self.payload]
            out = []
            for item in items:
                jid = item.get("base_job_id")
                if self.table == svc.TABLE_SYNC and jid and any(r.get("base_job_id") == jid for r in rows):
                    raise Exception("23505 duplicate key value violates unique constraint")
                row = copy.deepcopy(item)
                row.setdefault("id", f"{self.table}-{len(rows) + 1}")
                rows.append(row)
                out.append(copy.deepcopy(row))
            return _Result(out)
        if self.op == "upsert":
            return _Result([])
        matched = [r for r in rows if self._match(r)]
        if self.op == "update":
            for r in matched:
                r.update(self.payload)
            return _Result(copy.deepcopy(matched))
        if self.op == "delete":
            for r in matched:
                rows.remove(r)
            return _Result(copy.deepcopy(matched))
        rng = getattr(self, "_range", None)
        if rng:
            matched = matched[rng[0]:rng[1] + 1]
        return _Result(copy.deepcopy(matched))


class FakeDB:
    def __init__(self, serials=None, sync=None):
        self.tables = {svc.TABLE_SERIALS: serials or [], svc.TABLE_SYNC: sync or []}

    def table(self, name):
        return _Query(self, name)

    def serial(self, sid):
        return next(r for r in self.tables[svc.TABLE_SERIALS] if r["id"] == sid)

    def sync_rows(self):
        return self.tables[svc.TABLE_SYNC]


def job(jid, name, serial, **extra):
    base = {
        "id": jid,
        "name": name,
        "custom_so_serial": serial,
        "workflow_id": WF,
        "state": "active",
        "stage": {"name": "Tiếp Nhận Thiết Bị", "metatype": ""},
    }
    base.update(extra)
    return base


class FakeBase:
    def __init__(self, jobs=None, details=None, fail_results=None, reasons=None):
        self.jobs = jobs or []
        self.details = details or {}
        self.fail_results = fail_results or {}
        self.reasons = reasons if reasons is not None else [{"id": "R1", "name": "Thu hồi từ App"}]
        self.fail_calls = []
        self.detail_calls = []

    async def get_token_and_wf(self, _app="cleaning"):
        return "tok", WF

    async def fetch_jobs(self, _app="cleaning", max_items=None, **_k):
        # Thẻ đã bị đánh dấu thất bại vẫn nằm trong danh sách nhưng state=failed, code ứng dụng phải bỏ qua
        return [copy.deepcopy(j) for j in self.jobs][: max_items or None]

    async def fetch_job_detail(self, job_id, preferred_apps=None):
        self.detail_calls.append(job_id)
        if job_id in self.details:
            return copy.deepcopy(self.details[job_id])
        found = next((j for j in self.jobs if j["id"] == job_id), None)
        return copy.deepcopy(found) if found else None

    async def mark_job_failed(self, job_id, username, reason_id, note=""):
        self.fail_calls.append((job_id, username, reason_id))
        res = self.fail_results.get(job_id, {"ok": True})
        if res.get("ok"):
            for j in self.jobs:
                if j["id"] == job_id:
                    j["state"] = "failed"
        return res

    async def fetch_workflow_failed_reasons(self, _app="cleaning"):
        return self.reasons


def serial_row(sid, number, status="pending", batch="LO1"):
    return {"id": sid, "serial_number": number, "status": status, "batch_code": batch, "model_name": "Epson L1300"}


class ReconcileTests(unittest.IsolatedAsyncioTestCase):
    def _patch(self, fake_base):
        p = mock.patch.object(svc, "base_client", fake_base)
        p.start()
        self.addCleanup(p.stop)
        svc._job_serial_cache.clear()

    async def test_external_import_is_linked_and_promoted(self):
        db = FakeDB(serials=[serial_row("s1", "SN001")])
        self._patch(FakeBase(jobs=[job("101", "211226 Epson L1300", "SN001")]))

        res = await svc.reconcile_inventory_with_base(db, actor="Admin")

        self.assertEqual((res["linked_serials"], res["matched_jobs"], res["affected_items"]), (1, 1, 1))
        self.assertEqual(db.serial("s1")["status"], "verified")
        row = db.sync_rows()[0]
        self.assertEqual((row["base_job_id"], row["part_type"], row["batch_code"]), ("101", "full", "LO1"))
        self.assertIn("đối soát", row["synced_by"])

    async def test_repeated_reconcile_does_not_duplicate(self):
        db = FakeDB(serials=[serial_row("s1", "SN001")])
        self._patch(FakeBase(jobs=[job("101", "211226 Epson L1300", "SN001")]))

        await svc.reconcile_inventory_with_base(db, actor="Admin")
        db.serial("s1")["status"] = "pending"  # giả lập đơn bị kẹt pending dù đã có liên kết
        res = await svc.reconcile_inventory_with_base(db, actor="Admin")

        self.assertEqual(len(db.sync_rows()), 1)
        self.assertEqual((res["matched_jobs"], res["already_linked"]), (0, 1))
        self.assertEqual(db.serial("s1")["status"], "verified")

    async def test_split_serial_links_head_and_body(self):
        db = FakeDB(serials=[serial_row("s1", "SN001")])
        self._patch(FakeBase(jobs=[
            job("101", "211226 Epson L1300 ( Đầu phun )", "SN001"),
            job("102", "211226 Epson L1300 ( Cơ máy )", "SN001"),
        ]))

        res = await svc.reconcile_inventory_with_base(db, actor="Admin")

        self.assertEqual((res["matched_jobs"], res["linked_serials"]), (2, 1))
        self.assertEqual({r["part_type"] for r in db.sync_rows()}, {"head", "body"})

    async def test_foreign_workflow_failed_and_unknown_serial_are_ignored(self):
        db = FakeDB(serials=[serial_row("s1", "SN001"), serial_row("s2", "SN002")])
        self._patch(FakeBase(jobs=[
            job("101", "211226 A", "SN001", workflow_id="18190"),
            job("102", "211226 B", "SN002", state="failed"),
            job("103", "211226 C", "NOPE999"),
        ]))

        res = await svc.reconcile_inventory_with_base(db, actor="Admin")

        self.assertEqual(res["matched_jobs"], 0)
        self.assertEqual(res["unmatched_serials"], 2)
        self.assertEqual(db.sync_rows(), [])
        self.assertEqual(len(db.tables[svc.TABLE_SERIALS]), 2)  # không tự tạo serial mới
        self.assertTrue(all(r["status"] == "pending" for r in db.tables[svc.TABLE_SERIALS]))

    async def test_serial_is_normalized_and_missing_serial_uses_detail(self):
        db = FakeDB(serials=[serial_row("s1", "sn 001"), serial_row("s2", "SN002")])
        fake = FakeBase(
            jobs=[job("101", "211226 A", "SN001"), job("102", "211226 B", "")],
            details={"102": job("102", "211226 B", "sn002")},
        )
        self._patch(fake)

        res = await svc.reconcile_inventory_with_base(db, actor="Admin")

        self.assertEqual(res["matched_jobs"], 2)
        self.assertEqual(fake.detail_calls, ["102"])

    async def test_link_for_selected_rows_returns_serial_jobs(self):
        db = FakeDB(serials=[serial_row("s1", "SN001"), serial_row("s2", "SN002")])
        self._patch(FakeBase(jobs=[job("101", "211226 A", "SN001")]))
        rows = [r for r in db.tables[svc.TABLE_SERIALS] if r["id"] == "s1"]

        res = await svc.reconcile_inventory_with_base(db, actor="Admin", serial_rows=rows, wait=True)

        self.assertEqual(list(res["serial_jobs"]), ["s1"])
        self.assertEqual(res["serial_jobs"]["s1"][0]["status"], "linked")
        self.assertEqual(db.serial("s2")["status"], "pending")

    async def test_busy_reconcile_is_rejected(self):
        db = FakeDB(serials=[serial_row("s1", "SN001")])
        self._patch(FakeBase())
        async with svc._reconcile_lock:
            with self.assertRaises(svc.ReconcileBusy):
                await svc.reconcile_inventory_with_base(db, actor="Admin")


class WithdrawTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        svc.IN_FLIGHT_SERIAL_IDS.clear()
        svc._job_serial_cache.clear()

    def _patch(self, fake_base):
        p = mock.patch.object(svc, "base_client", fake_base)
        p.start()
        self.addCleanup(p.stop)

    def _batch_db(self):
        serials = [
            serial_row("s1", "SN001", "verified"),
            serial_row("s2", "SN002", "verified"),
            serial_row("s3", "SN003", "pending"),
        ]
        sync = [
            {"serial_id": "s1", "serial_number": "SN001", "part_type": "head", "base_job_id": "101", "batch_code": "LO1", "base_workflow_id": 19844},
            {"serial_id": "s1", "serial_number": "SN001", "part_type": "body", "base_job_id": "102", "batch_code": "LO1", "base_workflow_id": 19844},
            {"serial_id": "s2", "serial_number": "SN002", "part_type": "full", "base_job_id": "103", "batch_code": "LO1", "base_workflow_id": 19844},
        ]
        return FakeDB(serials=serials, sync=sync)

    def _jobs(self):
        return [
            job("101", "211226 M ( Đầu phun )", "SN001"),
            job("102", "211226 M ( Cơ máy )", "SN001"),
            job("103", "211226 N", "SN002"),
            job("104", "211226 M", "SN001"),  # thẻ cùng serial tạo ngoài App
        ]

    async def _withdraw(self, db, **kw):
        return await svc.withdraw_batch(db, batch_code="LO1", actor="Admin", base_username="boss", **kw)

    async def test_withdraws_all_cards_of_batch_including_external_ones(self):
        db = self._batch_db()
        fake = FakeBase(jobs=self._jobs())
        self._patch(fake)

        res = await self._withdraw(db)

        self.assertEqual((res["withdrawn_jobs"], res["failed_jobs"]), (4, 0))
        self.assertEqual({c[0] for c in fake.fail_calls}, {"101", "102", "103", "104"})
        self.assertEqual(db.sync_rows(), [])
        self.assertEqual(db.serial("s1")["status"], "rejected")
        self.assertEqual(db.serial("s2")["status"], "rejected")
        self.assertEqual(db.serial("s3")["status"], "pending")  # đơn chưa từng đẩy giữ nguyên
        self.assertEqual(svc.IN_FLIGHT_SERIAL_IDS, set())

    async def test_partial_failure_keeps_mapping_and_status(self):
        db = self._batch_db()
        fake = FakeBase(jobs=self._jobs(), fail_results={"102": {"ok": False, "error": "HTTP 500"}})
        self._patch(fake)

        res = await self._withdraw(db)

        self.assertEqual(res["failed_jobs"], 1)
        self.assertFalse(res["complete"])
        self.assertEqual([r["base_job_id"] for r in db.sync_rows()], ["102"])
        self.assertEqual(db.serial("s1")["status"], "verified")  # còn thẻ hoạt động
        self.assertEqual(db.serial("s2")["status"], "rejected")
        self.assertEqual(res["partial_serials"], 1)

    async def test_retry_after_partial_failure_and_second_call_is_idempotent(self):
        db = self._batch_db()
        fake = FakeBase(jobs=self._jobs(), fail_results={"102": {"ok": False, "error": "HTTP 500"}})
        self._patch(fake)
        await self._withdraw(db)

        fake.fail_results = {}
        retry = await self._withdraw(db)
        self.assertEqual(retry["failed_jobs"], 0)
        self.assertEqual(db.serial("s1")["status"], "rejected")
        self.assertEqual(db.sync_rows(), [])

        calls_before = len(fake.fail_calls)
        again = await self._withdraw(db)
        self.assertEqual((again["total_jobs"], again["withdrawn_jobs"]), (0, 0))
        self.assertEqual(len(fake.fail_calls), calls_before)

    async def test_already_failed_on_base_is_cleaned_without_new_fail_call(self):
        db = self._batch_db()
        jobs = self._jobs()
        for j in jobs:
            if j["id"] in {"101", "102"}:
                j["state"] = "failed"
        fake = FakeBase(jobs=jobs)
        self._patch(fake)

        res = await self._withdraw(db)

        self.assertEqual(res["already_withdrawn"], 2)
        self.assertEqual({c[0] for c in fake.fail_calls}, {"103", "104"})
        self.assertEqual(db.sync_rows(), [])

    async def test_done_cards_are_not_withdrawn(self):
        db = self._batch_db()
        jobs = self._jobs()
        jobs[2]["state"] = "done"
        fake = FakeBase(jobs=jobs)
        self._patch(fake)

        res = await self._withdraw(db)

        self.assertNotIn("103", {c[0] for c in fake.fail_calls})
        self.assertEqual(res["failed_jobs"], 1)
        self.assertEqual(db.serial("s2")["status"], "verified")
        self.assertEqual([r["base_job_id"] for r in db.sync_rows()], ["103"])

    async def test_missing_failed_reason_aborts_before_touching_anything(self):
        db = self._batch_db()
        fake = FakeBase(jobs=self._jobs(), reasons=[])
        self._patch(fake)

        with self.assertRaises(svc.WithdrawError):
            await self._withdraw(db)

        self.assertEqual(fake.fail_calls, [])
        self.assertEqual(len(db.sync_rows()), 3)
        self.assertEqual(svc.IN_FLIGHT_SERIAL_IDS, set())  # khóa luôn được giải phóng

    async def test_busy_serials_block_withdraw(self):
        db = self._batch_db()
        self._patch(FakeBase(jobs=self._jobs()))
        svc.claim_serials(["s1"])

        with self.assertRaises(svc.WithdrawError) as ctx:
            await self._withdraw(db)

        self.assertEqual(ctx.exception.status_code, 409)

    async def test_unassigned_batch_label_is_rejected(self):
        self._patch(FakeBase())
        with self.assertRaises(svc.WithdrawError):
            await svc.plan_batch_withdrawal(FakeDB(), svc.UNASSIGNED_BATCH_LABEL)


class PushGuardTests(unittest.IsolatedAsyncioTestCase):
    """/sync-base không được tạo thẻ trùng khi thẻ đã có trên Base và luôn nhả khóa serial."""

    @classmethod
    def setUpClass(cls):
        from routers import inventory_admin as inv

        cls.inv = inv

    def setUp(self):
        svc.IN_FLIGHT_SERIAL_IDS.clear()
        svc._job_serial_cache.clear()
        inv = self.inv
        patches = [
            mock.patch.object(inv, "_get_base_cleaning_config", return_value={"workflow_id": 19844, "creator_username": "boss"}),
            mock.patch.object(inv, "_resolve_base_create_target", return_value="tok"),
            mock.patch.object(inv, "_resolve_user_base_username", return_value="boss"),
            mock.patch.object(inv, "_broadcast_ws", new=mock.AsyncMock()),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def _body(self, sid="s1"):
        return self.inv.SyncBaseBatchRequest(
            items=[self.inv.SyncBaseItemInput(serial_id=sid, model_name="Epson L1300", is_split=False)]
        )

    async def test_existing_base_card_is_linked_and_no_card_created(self):
        inv = self.inv
        db = FakeDB(serials=[dict(serial_row("s1", "SN001"), created_at="2026-12-20T01:00:00+00:00")])
        fake = FakeBase(jobs=[job("101", "211226 Epson L1300", "SN001")])
        create_api = mock.Mock(side_effect=AssertionError("không được tạo thẻ mới"))
        with mock.patch.object(svc, "base_client", fake), \
                mock.patch.object(inv, "_db", return_value=db), \
                mock.patch.object(inv, "_post_to_base_webhook", create_api):
            res = await inv.sync_items_to_base(self._body(), user={"role": "admin"})

        create_api.assert_not_called()
        self.assertEqual((res["success_count"], res["skipped_count"], res["failed_count"]), (0, 1, 0))
        self.assertTrue(res["results"][0]["base_matched"])
        self.assertEqual(db.serial("s1")["status"], "verified")
        self.assertEqual([r["base_job_id"] for r in db.sync_rows()], ["101"])
        self.assertEqual(svc.IN_FLIGHT_SERIAL_IDS, set())

    async def test_base_scan_failure_blocks_push_and_releases_claim(self):
        inv = self.inv
        db = FakeDB(serials=[serial_row("s1", "SN001")])
        failing = FakeBase()
        failing.fetch_jobs = mock.AsyncMock(return_value=None)
        create_api = mock.Mock()
        with mock.patch.object(svc, "base_client", failing), \
                mock.patch.object(inv, "_db", return_value=db), \
                mock.patch.object(inv, "_post_to_base_webhook", create_api):
            with self.assertRaises(HTTPException) as ctx:
                await inv.sync_items_to_base(self._body(), user={"role": "admin"})

        self.assertEqual(ctx.exception.status_code, 502)
        create_api.assert_not_called()
        self.assertEqual(svc.IN_FLIGHT_SERIAL_IDS, set())

    async def test_claim_released_when_worker_raises(self):
        inv = self.inv
        db = FakeDB(serials=[serial_row("s1", "SN001")])
        with mock.patch.object(inv, "_db", return_value=db), \
                mock.patch.object(inv, "_link_existing_base_cards", new=mock.AsyncMock(return_value={})), \
                mock.patch.object(inv, "_chunked_in_select", side_effect=RuntimeError("db down")):
            with self.assertRaises(RuntimeError):
                await inv.sync_items_to_base(self._body(), user={"role": "admin"})
            await asyncio.sleep(0)

        self.assertEqual(svc.IN_FLIGHT_SERIAL_IDS, set())

    async def test_concurrent_push_of_same_serial_gets_409(self):
        svc.claim_serials(["s1"])
        with self.assertRaises(HTTPException) as ctx:
            await self.inv.sync_items_to_base(self._body(), user={"role": "admin"})
        self.assertEqual(ctx.exception.status_code, 409)


if __name__ == "__main__":
    unittest.main()
