"""Опциональный автономный HTTP-сайдкар табличного OCR PDF-сканов (Docling, MIT).

Инварианты безопасности и отказоустойчивости:
- Работает полностью офлайн (HF_HUB_OFFLINE=1, веса в /models) в Docker-сети `internal: true`.
- Весь разбор PDF (PdfReader, подсчёт пикселей и DocumentConverter.convert) выполняется
  в постоянном пуле дочерних процессов (ProcessPoolExecutor, multiprocessing spawn)
  с предзагруженным DocumentConverter в каждом воркере и max_tasks_per_child=50,
  не блокируя asyncio event loop и гарантируя жёсткое завершение зависшего воркера по таймауту.
- Очередь ожидания слота ограничена таймаутом (DOCLING_OCR_QUEUE_WAIT_SECONDS=15s) и глубиной,
  возвращая HTTP 503 только при исчерпании ожидания или переполнении очереди.
- Результат передаётся через временный JSON-файл в `tmp_dir` (а не через IPC pipe),
  что полностью исключает pipe-deadlock при большом HTML (до 32 MiB)!
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
import concurrent.futures
from concurrent.futures.process import BrokenProcessPool
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import json
import multiprocessing as mp
import os
from pathlib import Path
import tempfile
import threading
import time
import weakref

from fastapi import FastAPI, File, HTTPException, UploadFile

MAX_UPLOAD_BYTES = int(os.environ.get("OCR_MAX_UPLOAD_BYTES", str(50 * 1024 * 1024)))
MAX_PAGES = int(os.environ.get("OCR_MAX_PAGES", "200"))
MAX_PIXELS_PER_PAGE = int(os.environ.get("OCR_MAX_PIXELS_PER_PAGE", "25000000"))
MAX_OUTPUT_BYTES = int(os.environ.get("OCR_MAX_OUTPUT_BYTES", str(32 * 1024 * 1024)))
TOTAL_TIMEOUT_SECS = float(os.environ.get("DOCLING_OCR_TOTAL_TIMEOUT_SECS", "110.0"))
CONVERT_TIMEOUT_SECS = float(
    os.environ.get("OCR_CONVERT_TIMEOUT_SECS", str(TOTAL_TIMEOUT_SECS))
)
SHUTDOWN_TIMEOUT_SECS = float(os.environ.get("DOCLING_OCR_SHUTDOWN_TIMEOUT_SECS", "2.0"))
RENDER_DPI = int(os.environ.get("OCR_RENDER_DPI", "200"))
ARTIFACTS_PATH = os.environ.get("DOCLING_ARTIFACTS_PATH", "/models")
OCR_WORKERS = max(1, int(os.environ.get("DOCLING_OCR_WORKERS", "1")))
MAX_TASKS_PER_CHILD = max(1, int(os.environ.get("DOCLING_OCR_MAX_TASKS_PER_CHILD", "50")))
QUEUE_WAIT_SECONDS = float(os.environ.get("DOCLING_OCR_QUEUE_WAIT_SECONDS", "15.0"))
MAX_QUEUE_DEPTH = max(1, int(os.environ.get("DOCLING_OCR_MAX_QUEUE_DEPTH", "16")))

_mp_ctx = mp.get_context("spawn")
_executor_lock = threading.Lock()
_executor: concurrent.futures.ProcessPoolExecutor | None = None

_CONVERTER: object | None = None
_WORKER_PID: int | None = None
_WORKER_TASKS: int = 0


@dataclass
class _LoopQueueState:
    slots: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(OCR_WORKERS))
    waiting: int = 0
    active_tasks: set[asyncio.Task[dict[str, object]]] = field(default_factory=set)


_loop_states: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _LoopQueueState] = (
    weakref.WeakKeyDictionary()
)


def _get_loop_state() -> _LoopQueueState:
    loop = asyncio.get_running_loop()
    state = _loop_states.get(loop)
    if state is None:
        state = _LoopQueueState(slots=asyncio.Semaphore(OCR_WORKERS))
        _loop_states[loop] = state
    return state


def _build_converter() -> object:
    from docling.datamodel.base_models import InputFormat
    from docling.datamodel.pipeline_options import PdfPipelineOptions
    from docling.document_converter import DocumentConverter, PdfFormatOption

    opts = PdfPipelineOptions(artifacts_path=Path(ARTIFACTS_PATH))
    return DocumentConverter(
        format_options={InputFormat.PDF: PdfFormatOption(pipeline_options=opts)}
    )


def _init_worker() -> None:
    global _CONVERTER, _WORKER_PID, _WORKER_TASKS
    _WORKER_PID = os.getpid()
    _WORKER_TASKS = 0
    _CONVERTER = _build_converter()


def _create_executor() -> concurrent.futures.ProcessPoolExecutor:
    return concurrent.futures.ProcessPoolExecutor(
        max_workers=OCR_WORKERS,
        mp_context=_mp_ctx,
        initializer=_init_worker,
        max_tasks_per_child=MAX_TASKS_PER_CHILD,
    )


def _ensure_executor() -> concurrent.futures.ProcessPoolExecutor:
    with _executor_lock:
        global _executor
        if _executor is None:
            _executor = _create_executor()
        return _executor


def _warmup_worker(pause_secs: float = 0.0) -> int:
    if pause_secs > 0.0:
        time.sleep(pause_secs)
    return _WORKER_PID or os.getpid()


def _warmup_executor() -> None:
    executor = _ensure_executor()
    pause_secs = 0.05 if OCR_WORKERS > 1 else 0.0
    futures = [executor.submit(_warmup_worker, pause_secs) for _ in range(OCR_WORKERS)]
    try:
        for fut in futures:
            fut.result()
    except Exception:
        _shutdown_executor(force=True)
        raise


def _terminate_and_reap_procs(procs: list[object], *, grace_secs: float) -> None:
    if not procs:
        return
    if grace_secs > 0.0:
        for proc in procs:
            try:
                if proc.is_alive():  # type: ignore[attr-defined]
                    proc.terminate()  # type: ignore[attr-defined]
            except Exception:  # pragma: no cover
                pass
        deadline = time.monotonic() + grace_secs
        for proc in procs:
            remaining = max(0.0, deadline - time.monotonic())
            try:
                if proc.is_alive():  # type: ignore[attr-defined]
                    proc.join(timeout=remaining)  # type: ignore[attr-defined]
            except Exception:  # pragma: no cover
                pass
    for proc in procs:
        try:
            if proc.is_alive():  # type: ignore[attr-defined]
                proc.kill()  # type: ignore[attr-defined]
            proc.join(timeout=0.5)  # type: ignore[attr-defined]
        except Exception:  # pragma: no cover
            pass


def _shutdown_executor(*, force: bool = False) -> None:
    with _executor_lock:
        global _executor
        executor = _executor
        _executor = None
    if executor is None:
        return
    if force:
        processes = getattr(executor, "_processes", None)
        procs = list(processes.values()) if processes else []
        executor.shutdown(wait=False, cancel_futures=True)
        _terminate_and_reap_procs(procs, grace_secs=min(0.25, SHUTDOWN_TIMEOUT_SECS))
    else:
        executor.shutdown(wait=True, cancel_futures=True)


def _reset_executor(failed_executor: concurrent.futures.ProcessPoolExecutor) -> None:
    with _executor_lock:
        global _executor
        if _executor is not failed_executor:
            return
        _executor = None
    processes = getattr(failed_executor, "_processes", None)
    procs = list(processes.values()) if processes else []
    failed_executor.shutdown(wait=False, cancel_futures=True)
    _terminate_and_reap_procs(procs, grace_secs=0.0)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    await asyncio.to_thread(_warmup_executor)
    try:
        yield
    finally:
        state = _loop_states.get(asyncio.get_running_loop())
        if state is not None and state.active_tasks:
            active = list(state.active_tasks)
            for task in active:
                task.cancel()
            try:
                async with asyncio.timeout(SHUTDOWN_TIMEOUT_SECS):
                    await asyncio.gather(*active, return_exceptions=True)
            except TimeoutError:
                pass
        await asyncio.to_thread(_shutdown_executor, force=True)


app = FastAPI(title="agenthub-docling-ocr", version="0.4.0", lifespan=lifespan)


def _worker_convert(pdf_path: str, result_path: str) -> dict[str, int]:
    global _CONVERTER, _WORKER_PID, _WORKER_TASKS
    out_file = Path(result_path)
    try:
        from pypdf import PdfReader

        reader = PdfReader(pdf_path)
        page_count = len(reader.pages)
        if page_count > MAX_PAGES:
            out_file.write_text(
                json.dumps({"status": 422, "detail": f"PDF page count {page_count} exceeds {MAX_PAGES}"}),
                encoding="utf-8",
            )
            return {"worker_pid": os.getpid(), "worker_tasks": _WORKER_TASKS}

        for idx, page in enumerate(reader.pages, start=1):
            w_pts = float(page.mediabox.width)
            h_pts = float(page.mediabox.height)
            est_pixels = int((w_pts / 72.0 * RENDER_DPI) * (h_pts / 72.0 * RENDER_DPI))
            if est_pixels > MAX_PIXELS_PER_PAGE:
                out_file.write_text(
                    json.dumps({
                        "status": 422,
                        "detail": f"Page {idx} estimated pixels ({est_pixels}) exceeds {MAX_PIXELS_PER_PAGE}",
                    }),
                    encoding="utf-8",
                )
                return {"worker_pid": os.getpid(), "worker_tasks": _WORKER_TASKS}

        if _CONVERTER is None:
            _init_worker()

        _WORKER_TASKS += 1
        result = _CONVERTER.convert(pdf_path)  # type: ignore[attr-defined]

        tables_html: list[str] = []
        total_bytes = 0
        for table in result.document.tables:
            html = table.export_to_html(doc=result.document)
            encoded_len = len(html.encode("utf-8"))
            if total_bytes + encoded_len > MAX_OUTPUT_BYTES:
                out_file.write_text(
                    json.dumps({"status": 422, "detail": "OCR output exceeds MAX_OUTPUT_BYTES"}),
                    encoding="utf-8",
                )
                return {"worker_pid": os.getpid(), "worker_tasks": _WORKER_TASKS}
            total_bytes += encoded_len
            tables_html.append(html)

        out_file.write_text(
            json.dumps({
                "status": 200,
                "page_count": page_count,
                "table_count": len(tables_html),
                "tables_html": tables_html,
            }),
            encoding="utf-8",
        )
    except Exception as exc:  # pragma: no cover
        out_file.write_text(json.dumps({"status": 500, "detail": str(exc)}), encoding="utf-8")
    return {"worker_pid": _WORKER_PID or os.getpid(), "worker_tasks": _WORKER_TASKS}


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/extract-tables")
async def extract_tables(file: UploadFile = File(...)) -> dict[str, object]:
    state = _get_loop_state()
    if state.waiting >= MAX_QUEUE_DEPTH:
        raise HTTPException(status_code=503, detail="OCR worker queue is full")

    request_started = time.monotonic()
    state.waiting += 1
    acquired = False
    try:
        try:
            async with asyncio.timeout(QUEUE_WAIT_SECONDS):
                await state.slots.acquire()
            acquired = True
        except TimeoutError as exc:
            raise HTTPException(status_code=503, detail="OCR worker is busy") from exc
    finally:
        state.waiting -= 1

    slot_handed_off = False
    try:
        data = await file.read(MAX_UPLOAD_BYTES + 1)
        if len(data) > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="PDF exceeds MAX_UPLOAD_BYTES")
        if not data.startswith(b"%PDF-"):
            raise HTTPException(status_code=400, detail="Invalid PDF magic header")

        elapsed_queue_wait = time.monotonic() - request_started
        remaining_convert_timeout = min(
            CONVERT_TIMEOUT_SECS,
            max(1.0, TOTAL_TIMEOUT_SECS - elapsed_queue_wait),
        )

        task = asyncio.create_task(_extract(data, remaining_convert_timeout))
        state.active_tasks.add(task)

        def _on_done(done_task: asyncio.Task[dict[str, object]]) -> None:
            state.active_tasks.discard(done_task)
            try:
                if not done_task.cancelled():
                    _ = done_task.exception()
            finally:
                state.slots.release()

        task.add_done_callback(_on_done)
        slot_handed_off = True
        return await asyncio.shield(task)
    finally:
        if acquired and not slot_handed_off:
            state.slots.release()


async def _extract(data: bytes, convert_timeout: float) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="docling-") as tmp_dir:
        pdf_path = Path(tmp_dir) / "input.pdf"
        result_path = Path(tmp_dir) / "result.json"
        pdf_path.write_bytes(data)

        executor = _ensure_executor()
        loop = asyncio.get_running_loop()
        try:
            async with asyncio.timeout(convert_timeout):
                await loop.run_in_executor(
                    executor, _worker_convert, str(pdf_path), str(result_path)
                )
        except TimeoutError as exc:
            await asyncio.to_thread(_reset_executor, executor)
            raise HTTPException(
                status_code=504,
                detail="OCR conversion timed out and worker was killed",
            ) from exc
        except BrokenProcessPool as exc:
            await asyncio.to_thread(_reset_executor, executor)
            raise HTTPException(
                status_code=502,
                detail="OCR worker terminated without result (OOM or crash)",
            ) from exc
        except asyncio.CancelledError:
            await asyncio.to_thread(_reset_executor, executor)
            raise

        if not result_path.exists():
            raise HTTPException(status_code=502, detail="OCR worker terminated without result (OOM or crash)")

        payload = json.loads(result_path.read_text(encoding="utf-8"))
        status = int(payload.get("status", 500))
        if status != 200:
            raise HTTPException(status_code=status, detail=payload.get("detail", "OCR error"))

        return {
            "page_count": payload["page_count"],
            "table_count": payload["table_count"],
            "tables_html": payload["tables_html"],
        }
