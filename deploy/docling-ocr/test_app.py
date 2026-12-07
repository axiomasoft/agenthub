"""Unit tests for deploy/docling-ocr/app.py (no real docling/fastapi needed)."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time
import types
import unittest

HERE = Path(__file__).resolve().parent


def _install_mock_packages(
    stub_dir: Path,
    init_log: Path,
    *,
    convert_log: Path | None = None,
    slot1_init_sleep: float = 0.0,
) -> None:
    """Write minimal fastapi, pypdf, and docling stubs importable by spawned workers."""
    fastapi_pkg = stub_dir / "fastapi"
    fastapi_pkg.mkdir(parents=True, exist_ok=True)
    (fastapi_pkg / "__init__.py").write_text(
        '''
import types


class HTTPException(Exception):
    def __init__(self, status_code: int, detail: str = "") -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


class Request:
    def __init__(self, state=None) -> None:
        self.state = state if state is not None else types.SimpleNamespace()


class UploadFile:
    def __init__(self, data: bytes) -> None:
        self._data = data
        self._offset = 0

    async def read(self, size: int = -1) -> bytes:
        if size < 0:
            chunk = self._data[self._offset :]
            self._offset = len(self._data)
            return chunk
        chunk = self._data[self._offset : self._offset + size]
        self._offset += len(chunk)
        return chunk


def File(default=...):
    return default


class FastAPI:
    def __init__(self, *args, **kwargs) -> None:
        self.lifespan = kwargs.get("lifespan")
        self.middlewares = []

    def add_middleware(self, cls, **kwargs) -> None:
        self.middlewares.append((cls, kwargs))

    def get(self, _path: str):
        return lambda fn: fn

    def post(self, _path: str):
        return lambda fn: fn
''',
        encoding="utf-8",
    )

    pypdf_pkg = stub_dir / "pypdf"
    pypdf_pkg.mkdir(parents=True, exist_ok=True)
    (pypdf_pkg / "__init__.py").write_text(
        '''
class _MediaBox:
    width = 612.0
    height = 792.0


class _Page:
    mediabox = _MediaBox()


class PdfReader:
    def __init__(self, _path: str) -> None:
        self.pages = [_Page()]
''',
        encoding="utf-8",
    )

    docling_pkg = stub_dir / "docling"
    (docling_pkg / "datamodel").mkdir(parents=True, exist_ok=True)
    (docling_pkg / "__init__.py").write_text("", encoding="utf-8")
    (docling_pkg / "datamodel" / "__init__.py").write_text("", encoding="utf-8")
    (docling_pkg / "datamodel" / "base_models.py").write_text(
        "class InputFormat:\n    PDF = 'pdf'\n",
        encoding="utf-8",
    )
    (docling_pkg / "datamodel" / "pipeline_options.py").write_text(
        "class PdfPipelineOptions:\n    def __init__(self, artifacts_path=None):\n        self.artifacts_path = artifacts_path\n",
        encoding="utf-8",
    )
    convert_log_literal = repr(str(convert_log)) if convert_log is not None else "None"
    (docling_pkg / "document_converter.py").write_text(
        f'''
import os
from pathlib import Path
import time

_INIT_LOG = Path({str(init_log)!r})
_CONVERT_LOG_PATH = {convert_log_literal}
_SLOT1_INIT_SLEEP = {slot1_init_sleep!r}


class PdfFormatOption:
    def __init__(self, pipeline_options=None) -> None:
        self.pipeline_options = pipeline_options


class _FakeTable:
    def export_to_html(self, doc=None) -> str:
        return "<table><tr><td>ok</td></tr></table>"


class _FakeDocument:
    tables = [_FakeTable()]


class _FakeResult:
    document = _FakeDocument()


class DocumentConverter:
    def __init__(self, format_options=None) -> None:
        if _SLOT1_INIT_SLEEP > 0.0 and os.environ.get("DOCLING_OCR_SLOT_ID") == "1":
            time.sleep(_SLOT1_INIT_SLEEP)
        with _INIT_LOG.open("a", encoding="utf-8") as fh:
            fh.write(f"{{os.getpid()}}\\n")

    def convert(self, pdf_path: str) -> _FakeResult:
        if _CONVERT_LOG_PATH is not None:
            with Path(_CONVERT_LOG_PATH).open("a", encoding="utf-8") as fh:
                fh.write(f"{{os.getpid()}}:{{pdf_path}}\\n")
        raw = Path(pdf_path).read_bytes()
        if b"STUCK" in raw:
            time.sleep(10.0)
        elif b"SLOW" in raw:
            time.sleep(0.35)
        return _FakeResult()
''',
        encoding="utf-8",
    )


class FakeUpload:
    def __init__(self, data: bytes, *, read_delay: float = 0.0) -> None:
        self._data = data
        self._offset = 0
        self._read_delay = read_delay

    async def read(self, size: int = -1) -> bytes:
        if self._read_delay > 0.0:
            await asyncio.sleep(self._read_delay)
        if size < 0:
            chunk = self._data[self._offset :]
            self._offset = len(self._data)
            return chunk
        chunk = self._data[self._offset : self._offset + size]
        self._offset += len(chunk)
        return chunk


def make_request(*, deadline: float | None = None) -> types.SimpleNamespace:
    state = types.SimpleNamespace()
    if deadline is not None:
        state.deadline = deadline
    return types.SimpleNamespace(state=state)


class DoclingOcrPoolTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="docling-test-")
        self.tmp_path = Path(self._tmp.name)
        self.stub_dir = self.tmp_path / "stubs"
        self.init_log = self.tmp_path / "converter_inits.log"
        self.convert_log = self.tmp_path / "converter_calls.log"
        _install_mock_packages(
            self.stub_dir,
            self.init_log,
            convert_log=self.convert_log,
        )

        self._orig_sys_path = list(sys.path)
        self._orig_pythonpath = os.environ.get("PYTHONPATH")
        self._orig_env = {
            k: os.environ.get(k)
            for k in (
                "DOCLING_OCR_WORKERS",
                "DOCLING_OCR_MAX_TASKS_PER_CHILD",
                "DOCLING_OCR_QUEUE_WAIT_SECONDS",
                "DOCLING_OCR_MAX_QUEUE_DEPTH",
                "OCR_CONVERT_TIMEOUT_SECS",
                "DOCLING_OCR_TOTAL_TIMEOUT_SECS",
            )
        }

        sys.path.insert(0, str(HERE))
        sys.path.insert(0, str(self.stub_dir))
        os.environ["PYTHONPATH"] = (
            f"{self.stub_dir}{os.pathsep}{self._orig_pythonpath}"
            if self._orig_pythonpath
            else str(self.stub_dir)
        )
        os.environ["DOCLING_OCR_WORKERS"] = "1"
        os.environ["DOCLING_OCR_MAX_TASKS_PER_CHILD"] = "50"
        os.environ["DOCLING_OCR_QUEUE_WAIT_SECONDS"] = "2.0"
        os.environ["DOCLING_OCR_MAX_QUEUE_DEPTH"] = "4"
        os.environ["OCR_CONVERT_TIMEOUT_SECS"] = "5"
        os.environ["DOCLING_OCR_TOTAL_TIMEOUT_SECS"] = "110"

        self._reload_app_module()

    def _reload_app_module(self) -> None:
        for name in ("app", "fastapi", "pypdf", "docling"):
            for key in [k for k in sys.modules if k == name or k.startswith(f"{name}.")]:
                sys.modules.pop(key, None)
        self.app_mod = importlib.import_module("app")

    def tearDown(self) -> None:
        self.app_mod._shutdown_all_pools(force=True)
        sys.path[:] = self._orig_sys_path
        if self._orig_pythonpath is None:
            os.environ.pop("PYTHONPATH", None)
        else:
            os.environ["PYTHONPATH"] = self._orig_pythonpath
        for key, val in self._orig_env.items():
            if val is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = val
        self._tmp.cleanup()

    async def test_lifespan_preloads_and_reuses_worker_and_rotates_on_max_tasks(self) -> None:
        async with self.app_mod.lifespan(self.app_mod.app):
            pool = self.app_mod._get_loop_state()
            self.assertEqual(len(pool.all_slots), 1)
            self.assertEqual(pool.free_slots.qsize(), 1)
            prewarm_pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(
                len(prewarm_pids),
                1,
                f"Expected converter prewarmed at lifespan startup, got {prewarm_pids}",
            )
            for _ in range(3):
                res = await self.app_mod.extract_tables(
                    make_request(), FakeUpload(b"%PDF-1.4\nfast")
                )
                self.assertEqual(res["page_count"], 1)
                self.assertEqual(res["table_count"], 1)

        pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(pids), 1, f"Expected single converter init across 3 calls, got {pids}")

        # Verify max_tasks_per_child=2 rotates worker after 2 tasks (warmup + 1st request)
        self.init_log.unlink()
        self.app_mod.MAX_TASKS_PER_CHILD = 2
        async with self.app_mod.lifespan(self.app_mod.app):
            for _ in range(3):
                await self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nfast"))

        rotated_pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(
            len(rotated_pids), 2, f"Expected worker rotation after 2 tasks, got {rotated_pids}"
        )
        self.assertNotEqual(rotated_pids[0], rotated_pids[1])

    async def test_uneven_worker_init_waits_for_all_distinct_slots(self) -> None:
        # Finding #3: Slot 0 initializes immediately while slot 1 sleeps 0.25s.
        # Lifespan must NOT yield until BOTH distinct worker PIDs are initialized.
        _install_mock_packages(
            self.stub_dir,
            self.init_log,
            convert_log=self.convert_log,
            slot1_init_sleep=0.25,
        )
        self._reload_app_module()
        self.app_mod.OCR_WORKERS = 2

        t0 = time.monotonic()
        async with self.app_mod.lifespan(self.app_mod.app):
            startup_elapsed = time.monotonic() - t0
            self.assertGreaterEqual(
                startup_elapsed,
                0.20,
                f"Lifespan yielded before slow slot 1 finished init ({startup_elapsed:.3f}s)",
            )
            prewarm_pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(
                len(set(prewarm_pids)),
                2,
                f"Expected 2 distinct prewarmed workers before first request, got {prewarm_pids}",
            )
            pool = self.app_mod._get_loop_state()
            self.assertEqual(pool.free_slots.qsize(), 2)
            self.assertEqual(
                len({slot.worker_pid for slot in pool.all_slots if slot.worker_pid is not None}),
                2,
            )

    async def test_wait_queue_waits_instead_of_instant_503_and_times_out(self) -> None:
        async with self.app_mod.lifespan(self.app_mod.app):
            # 1) Concurrent request waits up to QUEUE_WAIT_SECONDS and succeeds instead of instant 503
            self.app_mod.QUEUE_WAIT_SECONDS = 2.5
            res1, res2 = await asyncio.gather(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW")),
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nFAST")),
            )
            self.assertEqual(res1["table_count"], 1)
            self.assertEqual(res2["table_count"], 1)

            # 2) If wait exceeds QUEUE_WAIT_SECONDS (while deadline remains), returns 503
            self.app_mod.QUEUE_WAIT_SECONDS = 0.1
            slow_task = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            with self.assertRaises(self.app_mod.HTTPException) as ctx:
                await self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(ctx.exception.status_code, 503)
            await slow_task

            # 3) Queue depth cap rejects excess queued requests with 503 immediately
            self.app_mod.QUEUE_WAIT_SECONDS = 2.0
            self.app_mod.MAX_QUEUE_DEPTH = 1
            holder = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            waiter = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nFAST"))
            )
            await asyncio.sleep(0.03)
            with self.assertRaises(self.app_mod.HTTPException) as cap_ctx:
                await self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(cap_ctx.exception.status_code, 503)
            self.assertIn("full", cap_ctx.exception.detail)
            await asyncio.gather(holder, waiter)

    async def test_stuck_pdf_times_out_and_recovers_pool(self) -> None:
        self.app_mod.CONVERT_TIMEOUT_SECS = 0.25
        async with self.app_mod.lifespan(self.app_mod.app):
            with self.assertRaises(self.app_mod.HTTPException) as ctx:
                await self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSTUCK"))
            self.assertEqual(ctx.exception.status_code, 504)

            # Pool must recover cleanly for subsequent requests
            self.app_mod.CONVERT_TIMEOUT_SECS = 5.0
            recovered = await self.app_mod.extract_tables(
                make_request(), FakeUpload(b"%PDF-1.4\nFAST")
            )
            self.assertEqual(recovered["table_count"], 1)

    async def test_timeout_kills_only_timed_out_slot_healthy_slot_finishes_200(self) -> None:
        # Finding #2: Slot A hangs and times out while slot B runs concurrently and returns 200.
        self.app_mod.OCR_WORKERS = 2
        self.app_mod.CONVERT_TIMEOUT_SECS = 5.0
        async with self.app_mod.lifespan(self.app_mod.app):
            pool = self.app_mod._get_loop_state()
            initial_pids = {slot.slot_id: slot.worker_pid for slot in pool.all_slots}
            self.assertEqual(len(set(initial_pids.values())), 2)

            req_a = make_request(deadline=time.monotonic() + 0.15)
            req_b = make_request(deadline=time.monotonic() + 5.0)
            task_a = asyncio.create_task(
                self.app_mod.extract_tables(req_a, FakeUpload(b"%PDF-1.4\nSTUCK"))
            )
            task_b = asyncio.create_task(
                self.app_mod.extract_tables(req_b, FakeUpload(b"%PDF-1.4\nSLOW"))
            )

            res_a, res_b = await asyncio.gather(task_a, task_b, return_exceptions=True)
            self.assertIsInstance(res_a, self.app_mod.HTTPException)
            self.assertEqual(res_a.status_code, 504)  # type: ignore[union-attr]
            self.assertIsInstance(res_b, dict)
            self.assertEqual(res_b["table_count"], 1)  # type: ignore[index]

            # One slot must retain its exact original PID (never killed), while the timed-out
            # slot was replaced with a brand-new worker PID.
            self.assertEqual(pool.free_slots.qsize(), 2)
            final_pids = {slot.slot_id: slot.worker_pid for slot in pool.all_slots}
            preserved = [
                sid for sid in initial_pids if initial_pids[sid] == final_pids.get(sid)
            ]
            replaced = [
                sid for sid in initial_pids if initial_pids[sid] != final_pids.get(sid)
            ]
            self.assertEqual(len(preserved), 1, f"Expected 1 untouched slot, got {final_pids}")
            self.assertEqual(len(replaced), 1, f"Expected 1 replaced slot, got {final_pids}")

    async def test_simultaneous_cancellation_retains_tempdir_and_permit_until_reaped(self) -> None:
        # Finding #1: Cancel 2 active conversions simultaneously; neither deletes its tempdir
        # nor releases its permit until its worker process is confirmed reaped.
        self.app_mod.OCR_WORKERS = 2
        self.app_mod.CONVERT_TIMEOUT_SECS = 10.0

        async with self.app_mod.lifespan(self.app_mod.app):
            pool = self.app_mod._get_loop_state()
            observations: list[dict[str, object]] = []
            orig_kill_and_reap = self.app_mod.WorkerSlot.kill_and_reap

            def instrumented_kill_and_reap(slot_self, *, grace_secs: float = 0.0) -> None:
                # Worker process must still be alive when reap begins, tempdir still present,
                # reaped_event unset, and free_slots empty (permit still held).
                alive_before = slot_self.worker_alive()
                reaped_before = slot_self.reaped_event.is_set()
                free_before = pool.free_slots.qsize()
                tempdirs_before = [
                    p
                    for p in Path(tempfile.gettempdir()).glob("docling-*")
                    if p.is_dir()
                ]
                orig_kill_and_reap(slot_self, grace_secs=grace_secs)
                alive_after = slot_self.worker_alive()
                observations.append(
                    {
                        "slot_id": slot_self.slot_id,
                        "alive_before": alive_before,
                        "reaped_before": reaped_before,
                        "free_before": free_before,
                        "tempdirs_before_count": len(tempdirs_before),
                        "alive_after": alive_after,
                    }
                )

            self.app_mod.WorkerSlot.kill_and_reap = instrumented_kill_and_reap
            try:
                t1 = asyncio.create_task(
                    self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSTUCK"))
                )
                t2 = asyncio.create_task(
                    self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSTUCK"))
                )

                # Wait until both workers have started convert() and both slots are held
                deadline = time.monotonic() + 3.0
                while time.monotonic() < deadline:
                    calls = (
                        self.convert_log.read_text(encoding="utf-8").strip().splitlines()
                        if self.convert_log.exists()
                        else []
                    )
                    if len(calls) >= 2 and pool.free_slots.qsize() == 0:
                        break
                    await asyncio.sleep(0.02)

                self.assertEqual(pool.free_slots.qsize(), 0)
                active_tempdirs = [
                    Path(line.split(":", 1)[1]).parent
                    for line in self.convert_log.read_text(encoding="utf-8").strip().splitlines()
                ]
                self.assertEqual(len(active_tempdirs), 2)
                for d in active_tempdirs:
                    self.assertTrue(d.exists())

                t1.cancel()
                t2.cancel()
                results = await asyncio.gather(t1, t2, return_exceptions=True)
                self.assertIsInstance(results[0], asyncio.CancelledError)
                self.assertIsInstance(results[1], asyncio.CancelledError)
            finally:
                self.app_mod.WorkerSlot.kill_and_reap = orig_kill_and_reap

            self.assertEqual(len(observations), 2)
            for obs in observations:
                self.assertTrue(obs["alive_before"], f"Expected worker alive before reap: {obs}")
                self.assertFalse(obs["reaped_before"], f"Expected reaped_event unset before reap: {obs}")
                self.assertEqual(obs["free_before"], 0, f"Permit released before reap: {obs}")
                self.assertGreaterEqual(obs["tempdirs_before_count"], 1)
                self.assertFalse(obs["alive_after"], f"Worker still alive after reap: {obs}")

            # After reaping completes, both tempdirs must be cleaned up and both permits restored
            for d in active_tempdirs:
                self.assertFalse(d.exists(), f"Tempdir {d} was not deleted after reap")
            self.assertEqual(pool.free_slots.qsize(), 2)

            # Fresh replacement workers handle subsequent conversions cleanly
            res = await self.app_mod.extract_tables(
                make_request(), FakeUpload(b"%PDF-1.4\nFAST")
            )
            self.assertEqual(res["table_count"], 1)

    async def test_queued_request_cancellation_does_not_leak_permit(self) -> None:
        self.app_mod.QUEUE_WAIT_SECONDS = 2.0
        async with self.app_mod.lifespan(self.app_mod.app):
            holder = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            waiter = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nFAST"))
            )
            await asyncio.sleep(0.03)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            await holder

            pool = self.app_mod._get_loop_state()
            self.assertEqual(pool.free_slots.qsize(), self.app_mod.OCR_WORKERS)
            follow_up = await self.app_mod.extract_tables(
                make_request(), FakeUpload(b"%PDF-1.4\nFAST")
            )
            self.assertEqual(follow_up["table_count"], 1)

    async def test_cancel_mid_conversion_preserves_ownership_and_bounds_shutdown(self) -> None:
        self.app_mod.QUEUE_WAIT_SECONDS = 2.0
        self.app_mod.CONVERT_TIMEOUT_SECS = 5.0
        async with self.app_mod.lifespan(self.app_mod.app):
            active = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.05)
            active.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await active

            follow_up = await self.app_mod.extract_tables(
                make_request(), FakeUpload(b"%PDF-1.4\nFAST")
            )
            self.assertEqual(follow_up["table_count"], 1)

        # Now cancel mid-conversion of a 10s STUCK PDF and ensure lifespan shutdown is bounded
        self.app_mod.SHUTDOWN_TIMEOUT_SECS = 0.5
        self.app_mod.CONVERT_TIMEOUT_SECS = 10.0
        async with self.app_mod.lifespan(self.app_mod.app):
            stuck = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSTUCK"))
            )
            await asyncio.sleep(0.05)
            stuck.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await stuck
            shutdown_start = time.monotonic()
        elapsed_shutdown = time.monotonic() - shutdown_start
        self.assertLess(
            elapsed_shutdown,
            2.0,
            f"Lifespan shutdown should terminate stuck worker quickly, took {elapsed_shutdown:.2f}s",
        )

    async def test_shared_end_to_end_deadline_subtracts_queue_wait(self) -> None:
        self.app_mod.TOTAL_TIMEOUT_SECS = 1.4
        self.app_mod.CONVERT_TIMEOUT_SECS = 110.0
        self.app_mod.QUEUE_WAIT_SECONDS = 2.0
        async with self.app_mod.lifespan(self.app_mod.app):
            holder = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            t0 = time.monotonic()
            with self.assertRaises(self.app_mod.HTTPException) as ctx:
                await self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSTUCK"))
            elapsed = time.monotonic() - t0
            self.assertEqual(ctx.exception.status_code, 504)
            self.assertLess(elapsed, 1.75)
            await holder

    async def test_exhausted_deadline_rejects_504_before_dispatch_with_no_leftover_worker(self) -> None:
        # Finding #4: Exhausted / tight deadline rejects 504 immediately BEFORE dispatch
        # (never granting an extra 1s floor) and leaves zero running workers.
        async with self.app_mod.lifespan(self.app_mod.app):
            pool = self.app_mod._get_loop_state()
            initial_pid = pool.all_slots[0].worker_pid

            # 1) Already-exhausted deadline at entry -> immediate 504, zero worker calls
            t0 = time.monotonic()
            with self.assertRaises(self.app_mod.HTTPException) as expired_ctx:
                await self.app_mod.extract_tables(
                    make_request(deadline=time.monotonic() - 0.01),
                    FakeUpload(b"%PDF-1.4\nSTUCK"),
                )
            self.assertEqual(expired_ctx.exception.status_code, 504)
            self.assertLess(time.monotonic() - t0, 0.1)
            self.assertFalse(self.convert_log.exists(), "Worker must NOT be invoked on expired deadline")
            self.assertEqual(pool.free_slots.qsize(), 1)
            self.assertEqual(pool.all_slots[0].worker_pid, initial_pid)

            # 2) Tight deadline exhausted during slow upload -> immediate 504, zero worker calls
            t1 = time.monotonic()
            with self.assertRaises(self.app_mod.HTTPException) as upload_ctx:
                await self.app_mod.extract_tables(
                    make_request(deadline=time.monotonic() + 0.06),
                    FakeUpload(b"%PDF-1.4\nSTUCK", read_delay=0.25),
                )
            self.assertEqual(upload_ctx.exception.status_code, 504)
            self.assertLess(time.monotonic() - t1, 0.20)
            self.assertFalse(self.convert_log.exists(), "Worker must NOT be invoked when upload exhausts budget")

            # 3) Tight deadline exhausted while waiting in queue -> 504 before dispatch
            holder = asyncio.create_task(
                self.app_mod.extract_tables(make_request(), FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            with self.assertRaises(self.app_mod.HTTPException) as queue_ctx:
                await self.app_mod.extract_tables(
                    make_request(deadline=time.monotonic() + 0.08),
                    FakeUpload(b"%PDF-1.4\nSTUCK"),
                )
            self.assertEqual(queue_ctx.exception.status_code, 504)
            await holder
            calls = self.convert_log.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(len(calls), 1, f"Only holder should have run in worker, got {calls}")

            # 4) ASGI _DeadlineMiddleware sets scope['state']['deadline'] before multipart
            #    and returns HTTP 504 if body upload stalls past TOTAL_TIMEOUT_SECS.
            self.app_mod.TOTAL_TIMEOUT_SECS = 0.08
            recorded_deadline: list[float] = []
            sent_messages: list[dict[str, object]] = []

            async def downstream_app(scope, receive, send) -> None:
                recorded_deadline.append(scope["state"]["deadline"])
                # Simulate FastAPI/python-multipart reading request body chunks
                await receive()
                await send({"type": "http.response.start", "status": 200, "headers": []})
                await send({"type": "http.response.body", "body": b"{}"})

            async def slow_receive() -> dict[str, object]:
                await asyncio.sleep(0.3)
                return {"type": "http.request", "body": b"", "more_body": False}

            async def capture_send(msg: dict[str, object]) -> None:
                sent_messages.append(msg)

            mw = self.app_mod._DeadlineMiddleware(downstream_app)
            scope: dict[str, object] = {"type": "http", "method": "POST", "path": "/extract-tables"}
            t2 = time.monotonic()
            await mw(scope, slow_receive, capture_send)
            self.assertLess(time.monotonic() - t2, 0.25)
            self.assertEqual(len(recorded_deadline), 1)
            self.assertEqual(sent_messages[0]["status"], 504)
            body = json.loads(bytes(sent_messages[1]["body"]).decode("utf-8"))  # type: ignore[arg-type]
            self.assertIn("deadline", body["detail"].lower())


if __name__ == "__main__":
    unittest.main()
