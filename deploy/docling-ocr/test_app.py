"""Unit tests for deploy/docling-ocr/app.py (no real docling/fastapi needed)."""

from __future__ import annotations

import asyncio
import importlib
import os
from pathlib import Path
import sys
import tempfile
import time
import types
import unittest

HERE = Path(__file__).resolve().parent


def _install_mock_packages(stub_dir: Path, init_log: Path) -> None:
    """Write minimal fastapi, pypdf, and docling stubs importable by spawned workers."""
    fastapi_pkg = stub_dir / "fastapi"
    fastapi_pkg.mkdir(parents=True, exist_ok=True)
    (fastapi_pkg / "__init__.py").write_text(
        '''
class HTTPException(Exception):
    def __init__(self, status_code: int, detail: str = "") -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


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
    (docling_pkg / "document_converter.py").write_text(
        f'''
import os
from pathlib import Path
import time

_INIT_LOG = Path({str(init_log)!r})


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
        with _INIT_LOG.open("a", encoding="utf-8") as fh:
            fh.write(f"{{os.getpid()}}\\n")

    def convert(self, pdf_path: str) -> _FakeResult:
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


class DoclingOcrPoolTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="docling-test-")
        self.tmp_path = Path(self._tmp.name)
        self.stub_dir = self.tmp_path / "stubs"
        self.init_log = self.tmp_path / "converter_inits.log"
        _install_mock_packages(self.stub_dir, self.init_log)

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

        # Drop cached modules so each test gets fresh stubs and app config
        for name in ("app", "fastapi", "pypdf", "docling"):
            for key in [k for k in sys.modules if k == name or k.startswith(f"{name}.")]:
                sys.modules.pop(key, None)

        self.app_mod = importlib.import_module("app")

    def tearDown(self) -> None:
        self.app_mod._shutdown_executor(force=True)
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
            self.assertIsNotNone(self.app_mod._executor)
            # Pre-warm must initialize DocumentConverter during lifespan startup BEFORE first request
            prewarm_pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(
                len(prewarm_pids),
                1,
                f"Expected converter prewarmed at lifespan startup, got {prewarm_pids}",
            )
            for _ in range(3):
                res = await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nfast"))
                self.assertEqual(res["page_count"], 1)
                self.assertEqual(res["table_count"], 1)

        self.assertIsNone(self.app_mod._executor)
        pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(pids), 1, f"Expected single converter init across 3 calls, got {pids}")

        # Now verify max_tasks_per_child=2 replaces worker after 2 tasks
        self.init_log.unlink()
        self.app_mod.MAX_TASKS_PER_CHILD = 2
        async with self.app_mod.lifespan(self.app_mod.app):
            for _ in range(3):
                await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nfast"))

        rotated_pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(len(rotated_pids), 2, f"Expected worker rotation after 2 tasks, got {rotated_pids}")
        self.assertNotEqual(rotated_pids[0], rotated_pids[1])

    async def test_lifespan_prewarms_all_spawn_workers_when_multi_worker(self) -> None:
        self.app_mod.OCR_WORKERS = 2
        self.app_mod._loop_states.clear()
        async with self.app_mod.lifespan(self.app_mod.app):
            prewarm_pids = self.init_log.read_text(encoding="utf-8").strip().splitlines()
            self.assertEqual(
                len(set(prewarm_pids)),
                2,
                f"Expected 2 distinct prewarmed workers before first request, got {prewarm_pids}",
            )

    async def test_wait_queue_waits_instead_of_instant_503_and_times_out(self) -> None:
        async with self.app_mod.lifespan(self.app_mod.app):
            # 1) Concurrent request waits up to QUEUE_WAIT_SECONDS and succeeds instead of instant 503
            self.app_mod.QUEUE_WAIT_SECONDS = 2.5
            res1, res2 = await asyncio.gather(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSLOW")),
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST")),
            )
            self.assertEqual(res1["table_count"], 1)
            self.assertEqual(res2["table_count"], 1)

            # 2) If wait exceeds QUEUE_WAIT_SECONDS, second request returns 503
            self.app_mod.QUEUE_WAIT_SECONDS = 0.1
            slow_task = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            with self.assertRaises(self.app_mod.HTTPException) as ctx:
                await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(ctx.exception.status_code, 503)
            await slow_task

            # 3) Queue depth cap rejects excess queued requests with 503 immediately
            self.app_mod.QUEUE_WAIT_SECONDS = 2.0
            self.app_mod.MAX_QUEUE_DEPTH = 1
            holder = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            waiter = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            )
            await asyncio.sleep(0.03)
            with self.assertRaises(self.app_mod.HTTPException) as cap_ctx:
                await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(cap_ctx.exception.status_code, 503)
            self.assertIn("full", cap_ctx.exception.detail)
            await asyncio.gather(holder, waiter)

    async def test_stuck_pdf_times_out_and_recovers_pool(self) -> None:
        self.app_mod.CONVERT_TIMEOUT_SECS = 0.25
        async with self.app_mod.lifespan(self.app_mod.app):
            with self.assertRaises(self.app_mod.HTTPException) as ctx:
                await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSTUCK"))
            self.assertEqual(ctx.exception.status_code, 504)

            # Pool must recover cleanly for subsequent requests
            self.app_mod.CONVERT_TIMEOUT_SECS = 5.0
            recovered = await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(recovered["table_count"], 1)

    async def test_queued_request_cancellation_does_not_leak_semaphore_permit(self) -> None:
        self.app_mod.QUEUE_WAIT_SECONDS = 2.0
        async with self.app_mod.lifespan(self.app_mod.app):
            holder = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            waiter = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            )
            await asyncio.sleep(0.03)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            await holder

            # Slot must be released immediately once holder finishes; next request succeeds
            state = self.app_mod._get_loop_state()
            self.assertEqual(state.slots._value, self.app_mod.OCR_WORKERS)
            follow_up = await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(follow_up["table_count"], 1)

    async def test_cancel_mid_conversion_preserves_ownership_and_bounds_shutdown(self) -> None:
        self.app_mod.QUEUE_WAIT_SECONDS = 2.0
        self.app_mod.CONVERT_TIMEOUT_SECS = 5.0
        async with self.app_mod.lifespan(self.app_mod.app):
            active = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.05)
            active.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await active

            # While worker is still finishing SLOW (~0.35s), slot must remain held and tempdir intact;
            # subsequent request queues safely and succeeds once owned conversion completes.
            follow_up = await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nFAST"))
            self.assertEqual(follow_up["table_count"], 1)

        # Now cancel mid-conversion of a 10s STUCK PDF and ensure lifespan shutdown is bounded
        self.app_mod.SHUTDOWN_TIMEOUT_SECS = 0.5
        self.app_mod.CONVERT_TIMEOUT_SECS = 10.0
        shutdown_start = 0.0
        async with self.app_mod.lifespan(self.app_mod.app):
            stuck = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSTUCK"))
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
        self.assertIsNone(self.app_mod._executor)

    async def test_shared_end_to_end_deadline_subtracts_queue_wait(self) -> None:
        self.app_mod.TOTAL_TIMEOUT_SECS = 1.4
        self.app_mod.CONVERT_TIMEOUT_SECS = 110.0
        self.app_mod.QUEUE_WAIT_SECONDS = 2.0
        async with self.app_mod.lifespan(self.app_mod.app):
            holder = asyncio.create_task(
                self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSLOW"))
            )
            await asyncio.sleep(0.03)
            t0 = time.monotonic()
            with self.assertRaises(self.app_mod.HTTPException) as ctx:
                await self.app_mod.extract_tables(FakeUpload(b"%PDF-1.4\nSTUCK"))
            elapsed = time.monotonic() - t0
            self.assertEqual(ctx.exception.status_code, 504)
            # Total end-to-end (queue wait + remaining convert timeout) is bounded by ~1.4s (+ reap overhead),
            # not 0.35s + 1.4s = 1.75s+
            self.assertLess(elapsed, 1.75)
            await holder


if __name__ == "__main__":
    unittest.main()
