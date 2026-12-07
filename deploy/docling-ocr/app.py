"""Опциональный автономный HTTP-сайдкар табличного OCR PDF-сканов (Docling, MIT).

Инварианты безопасности и отказоустойчивости:
- Работает полностью офлайн (HF_HUB_OFFLINE=1, веса в /models) в Docker-сети `internal: true`.
- Пул состоит из N изолированных слотов (`WorkerSlot`), каждый со своим однопроцессным
  `ProcessPoolExecutor(max_workers=1, mp_context=spawn, max_tasks_per_child=50)` и
  предзагруженным `DocumentConverter`.
- Старт `lifespan` дожидается прогрева и готовности ВСЕХ N отдельных слотов до приёма запросов.
- При таймауте или отмене запроса принудительно завершается (kill + reap) ТОЛЬКО слот этого
  запроса и заменяется свежим слотом, не затрагивая параллельные конвертации в других слотах.
- `TemporaryDirectory` и разрешение (слот в очереди) удерживаются до подтверждённого
  завершения/reap дочернего процесса воркера.
- Единый сквозной дедлайн (`deadline = monotonic() + TOTAL_TIMEOUT_SECS`) устанавливается
  в ASGI middleware на входе запроса ДО разбора multipart и проверяется на всех этапах.
- Результат передаётся через временный JSON-файл в `tmp_dir` (без IPC pipe-deadlock).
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
import time
import weakref

from fastapi import FastAPI, File, HTTPException, Request, UploadFile

MAX_UPLOAD_BYTES = int(os.environ.get("OCR_MAX_UPLOAD_BYTES", str(50 * 1024 * 1024)))
MAX_PAGES = int(os.environ.get("OCR_MAX_PAGES", "200"))
MAX_PIXELS_PER_PAGE = int(os.environ.get("OCR_MAX_PIXELS_PER_PAGE", "25000000"))
MAX_OUTPUT_BYTES = int(os.environ.get("OCR_MAX_OUTPUT_BYTES", str(32 * 1024 * 1024)))
TOTAL_TIMEOUT_SECS = float(
    os.environ.get("DOCLING_OCR_TOTAL_TIMEOUT_SECS", os.environ.get("TOTAL_BUDGET_SEC", "110.0"))
)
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

_CONVERTER: object | None = None
_WORKER_PID: int | None = None
_WORKER_TASKS: int = 0
_SLOT_ID: int = 0


def _build_converter() -> object:
    from docling.datamodel.base_models import InputFormat
    from docling.datamodel.pipeline_options import PdfPipelineOptions
    from docling.document_converter import DocumentConverter, PdfFormatOption

    opts = PdfPipelineOptions(artifacts_path=Path(ARTIFACTS_PATH))
    return DocumentConverter(
        format_options={InputFormat.PDF: PdfFormatOption(pipeline_options=opts)}
    )


def _init_worker(slot_id: int = 0) -> None:
    global _CONVERTER, _WORKER_PID, _WORKER_TASKS, _SLOT_ID
    _SLOT_ID = slot_id
    os.environ["DOCLING_OCR_SLOT_ID"] = str(slot_id)
    _WORKER_PID = os.getpid()
    _WORKER_TASKS = 0
    _CONVERTER = _build_converter()


def _warmup_worker() -> int:
    return _WORKER_PID or os.getpid()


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
            proc.join(timeout=2.0)  # type: ignore[attr-defined]
        except Exception:  # pragma: no cover
            pass


@dataclass
class WorkerSlot:
    slot_id: int
    executor: concurrent.futures.ProcessPoolExecutor | None = None
    worker_pid: int | None = None
    reaped_event: asyncio.Event = field(default_factory=asyncio.Event)

    def start_and_warmup(self) -> int:
        executor = concurrent.futures.ProcessPoolExecutor(
            max_workers=1,
            mp_context=_mp_ctx,
            initializer=_init_worker,
            initargs=(self.slot_id,),
            max_tasks_per_child=MAX_TASKS_PER_CHILD,
        )
        self.executor = executor
        try:
            fut = executor.submit(_warmup_worker)
            pid = int(fut.result())
            self.worker_pid = pid
            return pid
        except Exception:
            self.kill_and_reap(grace_secs=0.0)
            raise

    def kill_and_reap(self, *, grace_secs: float = 0.0) -> None:
        executor = self.executor
        self.executor = None
        if executor is None:
            return
        processes = getattr(executor, "_processes", None)
        procs = list(processes.values()) if processes else []
        executor.shutdown(wait=False, cancel_futures=True)
        _terminate_and_reap_procs(procs, grace_secs=grace_secs)

    def worker_alive(self) -> bool:
        executor = self.executor
        if executor is None:
            return False
        processes = getattr(executor, "_processes", None)
        if not processes:
            return False
        return any(getattr(proc, "is_alive", lambda: False)() for proc in processes.values())


@dataclass
class _PoolState:
    free_slots: asyncio.Queue[WorkerSlot] = field(default_factory=asyncio.Queue)
    all_slots: list[WorkerSlot] = field(default_factory=list)
    waiting: int = 0
    active_tasks: set[asyncio.Task[object]] = field(default_factory=set)
    cleanup_tasks: set[asyncio.Task[None]] = field(default_factory=set)
    closing: bool = False
    initialized: bool = False
    _init_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def replace_slot(self, old: WorkerSlot, new: WorkerSlot) -> None:
        for idx, item in enumerate(self.all_slots):
            if item is old:
                self.all_slots[idx] = new
                return
        self.all_slots.append(new)


_loop_states: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _PoolState] = (
    weakref.WeakKeyDictionary()
)


def _get_loop_state() -> _PoolState:
    loop = asyncio.get_running_loop()
    state = _loop_states.get(loop)
    if state is None:
        state = _PoolState()
        _loop_states[loop] = state
    return state


async def _startup_pool(pool: _PoolState) -> None:
    async with pool._init_lock:
        if pool.initialized or pool.closing:
            return
        slots = [WorkerSlot(slot_id=i) for i in range(OCR_WORKERS)]
        pool.all_slots = list(slots)
        try:
            await asyncio.gather(*(asyncio.to_thread(slot.start_and_warmup) for slot in slots))
        except Exception:
            await asyncio.gather(
                *(asyncio.to_thread(slot.kill_and_reap, grace_secs=0.0) for slot in slots),
                return_exceptions=True,
            )
            pool.all_slots.clear()
            raise
        for slot in slots:
            pool.free_slots.put_nowait(slot)
        pool.initialized = True


async def _shutdown_pool(pool: _PoolState) -> None:
    pool.closing = True
    active = list(pool.active_tasks)
    if active:
        for task in active:
            task.cancel()
        try:
            async with asyncio.timeout(SHUTDOWN_TIMEOUT_SECS):
                await asyncio.gather(*active, return_exceptions=True)
        except TimeoutError:
            pass
    cleanups = list(pool.cleanup_tasks)
    if cleanups:
        try:
            async with asyncio.timeout(SHUTDOWN_TIMEOUT_SECS):
                await asyncio.gather(*cleanups, return_exceptions=True)
        except TimeoutError:
            pass
    while not pool.free_slots.empty():
        try:
            pool.free_slots.get_nowait()
        except asyncio.QueueEmpty:
            break
    slots = list(pool.all_slots)
    pool.all_slots.clear()
    pool.initialized = False
    if slots:
        grace = min(0.25, SHUTDOWN_TIMEOUT_SECS)
        await asyncio.gather(
            *(asyncio.to_thread(slot.kill_and_reap, grace_secs=grace) for slot in slots),
            return_exceptions=True,
        )


def _shutdown_all_pools(*, force: bool = True) -> None:
    for pool in list(_loop_states.values()):
        pool.closing = True
        for slot in list(pool.all_slots):
            slot.kill_and_reap(grace_secs=0.0 if force else min(0.25, SHUTDOWN_TIMEOUT_SECS))
        pool.all_slots.clear()
        pool.initialized = False
    _loop_states.clear()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    loop = asyncio.get_running_loop()
    pool = _PoolState()
    _loop_states[loop] = pool
    await _startup_pool(pool)
    try:
        yield
    finally:
        try:
            await _shutdown_pool(pool)
        finally:
            if _loop_states.get(loop) is pool:
                _loop_states.pop(loop, None)


class _DeadlineMiddleware:
    """Establishes the end-to-end request deadline at ingress before multipart parsing."""

    def __init__(self, asgi_app: object) -> None:
        self.app = asgi_app

    async def __call__(self, scope: dict[str, object], receive: object, send: object) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)  # type: ignore[misc]
            return

        deadline = time.monotonic() + TOTAL_TIMEOUT_SECS
        state = scope.get("state")
        if not isinstance(state, dict):
            state = {}
            scope["state"] = state
        state["deadline"] = deadline

        response_started = False

        async def timed_receive() -> dict[str, object]:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise TimeoutError("OCR request deadline exceeded during upload")
            async with asyncio.timeout(remaining):
                return await receive()  # type: ignore[misc]

        async def tracked_send(message: dict[str, object]) -> None:
            nonlocal response_started
            if message.get("type") == "http.response.start":
                response_started = True
            await send(message)  # type: ignore[misc]

        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                raise TimeoutError("OCR request deadline exceeded")
            async with asyncio.timeout(remaining):
                await self.app(scope, timed_receive, tracked_send)  # type: ignore[misc]
        except TimeoutError:
            if not response_started:
                body = json.dumps({"detail": "OCR request deadline exceeded"}).encode("utf-8")
                await send({  # type: ignore[misc]
                    "type": "http.response.start",
                    "status": 504,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(body)).encode("ascii")),
                    ],
                })
                await send({"type": "http.response.body", "body": body})  # type: ignore[misc]


app = FastAPI(title="agenthub-docling-ocr", version="0.5.0", lifespan=lifespan)
app.add_middleware(_DeadlineMiddleware)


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
            _init_worker(_SLOT_ID)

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


def _read_result_json(result_path: Path) -> dict[str, object] | None:
    if not result_path.exists():
        return None
    return json.loads(result_path.read_text(encoding="utf-8"))


def _resolve_deadline(request: Request | None) -> float:
    state = getattr(request, "state", None)
    deadline = getattr(state, "deadline", None)
    if isinstance(deadline, (int, float)):
        return float(deadline)
    return time.monotonic() + TOTAL_TIMEOUT_SECS


def _remaining_budget(deadline: float) -> float:
    return deadline - time.monotonic()


async def _reap_and_replace(
    pool: _PoolState,
    slot: WorkerSlot,
    tmp_dir: tempfile.TemporaryDirectory[str],
) -> None:
    try:
        grace = min(0.1, SHUTDOWN_TIMEOUT_SECS)
        await asyncio.to_thread(slot.kill_and_reap, grace_secs=grace)
        slot.reaped_event.set()
    finally:
        # Tempdir must stay intact until the worker process is confirmed reaped.
        tmp_dir.cleanup()

    if pool.closing:
        return

    replacement = WorkerSlot(slot_id=slot.slot_id)
    try:
        await asyncio.to_thread(replacement.start_and_warmup)
    except Exception:
        await asyncio.to_thread(replacement.kill_and_reap, grace_secs=0.0)
        if not pool.closing:
            pool.replace_slot(slot, replacement)
            pool.free_slots.put_nowait(replacement)
        return

    if pool.closing:
        await asyncio.to_thread(replacement.kill_and_reap, grace_secs=0.0)
        return

    pool.replace_slot(slot, replacement)
    pool.free_slots.put_nowait(replacement)


async def _spawn_and_await_cleanup(
    pool: _PoolState,
    slot: WorkerSlot,
    tmp_dir: tempfile.TemporaryDirectory[str],
) -> None:
    cleanup_task = asyncio.create_task(_reap_and_replace(pool, slot, tmp_dir))
    pool.cleanup_tasks.add(cleanup_task)
    cleanup_task.add_done_callback(pool.cleanup_tasks.discard)
    try:
        await asyncio.shield(cleanup_task)
    except asyncio.CancelledError:
        # cleanup_task remains tracked in pool.cleanup_tasks and owns tmp_dir + slot
        # until the worker process is reaped.
        pass


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/extract-tables")
async def extract_tables(
    request: Request,
    file: UploadFile = File(...),
) -> dict[str, object]:
    if file is Ellipsis and hasattr(request, "read"):
        file = request  # type: ignore[assignment]
        request = None  # type: ignore[assignment]

    deadline = _resolve_deadline(request)
    if _remaining_budget(deadline) <= 0.0:
        raise HTTPException(status_code=504, detail="OCR request deadline exceeded")

    pool = _get_loop_state()
    if not pool.initialized:
        await _startup_pool(pool)

    current_task = asyncio.current_task()
    if current_task is not None:
        pool.active_tasks.add(current_task)
    try:
        remaining = _remaining_budget(deadline)
        if remaining <= 0.0:
            raise HTTPException(status_code=504, detail="OCR request deadline exceeded")
        try:
            async with asyncio.timeout(remaining):
                data = await file.read(MAX_UPLOAD_BYTES + 1)
        except TimeoutError as exc:
            raise HTTPException(status_code=504, detail="OCR upload timed out") from exc

        if len(data) > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="PDF exceeds MAX_UPLOAD_BYTES")
        if not data.startswith(b"%PDF-"):
            raise HTTPException(status_code=400, detail="Invalid PDF magic header")

        remaining = _remaining_budget(deadline)
        if remaining <= 0.0:
            raise HTTPException(status_code=504, detail="OCR request deadline exceeded")

        if pool.waiting >= MAX_QUEUE_DEPTH:
            raise HTTPException(status_code=503, detail="OCR worker queue is full")

        pool.waiting += 1
        slot: WorkerSlot | None = None
        try:
            wait_budget = min(QUEUE_WAIT_SECONDS, remaining)
            try:
                async with asyncio.timeout(wait_budget):
                    slot = await pool.free_slots.get()
            except TimeoutError as exc:
                if _remaining_budget(deadline) <= 0.0:
                    raise HTTPException(
                        status_code=504, detail="OCR request deadline exceeded"
                    ) from exc
                raise HTTPException(status_code=503, detail="OCR worker is busy") from exc
        finally:
            pool.waiting -= 1

        return await _extract_on_slot(pool, slot, data, deadline)
    finally:
        if current_task is not None:
            pool.active_tasks.discard(current_task)


async def _extract_on_slot(
    pool: _PoolState,
    slot: WorkerSlot,
    data: bytes,
    deadline: float,
) -> dict[str, object]:
    remaining = _remaining_budget(deadline)
    if remaining <= 0.0:
        pool.free_slots.put_nowait(slot)
        raise HTTPException(status_code=504, detail="OCR request deadline exceeded")

    tmp_dir = tempfile.TemporaryDirectory(prefix="docling-")
    dispatched = False
    slot_disposed = False
    try:
        pdf_path = Path(tmp_dir.name) / "input.pdf"
        result_path = Path(tmp_dir.name) / "result.json"

        remaining = _remaining_budget(deadline)
        if remaining <= 0.0:
            raise HTTPException(status_code=504, detail="OCR request deadline exceeded")
        async with asyncio.timeout(remaining):
            await asyncio.to_thread(pdf_path.write_bytes, data)

        convert_budget = min(CONVERT_TIMEOUT_SECS, _remaining_budget(deadline))
        if convert_budget <= 0.0:
            raise HTTPException(status_code=504, detail="OCR request deadline exceeded")

        if slot.executor is None:
            raise BrokenProcessPool("OCR worker slot has no active executor")

        loop = asyncio.get_running_loop()
        dispatched = True
        async with asyncio.timeout(convert_budget):
            await loop.run_in_executor(
                slot.executor, _worker_convert, str(pdf_path), str(result_path)
            )
        dispatched = False

        remaining = _remaining_budget(deadline)
        if remaining <= 0.0:
            raise HTTPException(status_code=504, detail="OCR request deadline exceeded")

        async with asyncio.timeout(remaining):
            payload = await asyncio.to_thread(_read_result_json, result_path)

        tmp_dir.cleanup()
        pool.free_slots.put_nowait(slot)
        slot_disposed = True

        if payload is None:
            raise HTTPException(
                status_code=502,
                detail="OCR worker terminated without result (OOM or crash)",
            )

        status = int(payload.get("status", 500))
        if status != 200:
            raise HTTPException(status_code=status, detail=payload.get("detail", "OCR error"))

        return {
            "page_count": payload["page_count"],
            "table_count": payload["table_count"],
            "tables_html": payload["tables_html"],
        }
    except TimeoutError as exc:
        if not dispatched:
            if not slot_disposed:
                tmp_dir.cleanup()
                pool.free_slots.put_nowait(slot)
                slot_disposed = True
            raise HTTPException(status_code=504, detail="OCR request deadline exceeded") from exc
        slot_disposed = True
        await _spawn_and_await_cleanup(pool, slot, tmp_dir)
        raise HTTPException(
            status_code=504,
            detail="OCR conversion timed out and worker was killed",
        ) from exc
    except BrokenProcessPool as exc:
        slot_disposed = True
        await _spawn_and_await_cleanup(pool, slot, tmp_dir)
        raise HTTPException(
            status_code=502,
            detail="OCR worker terminated without result (OOM or crash)",
        ) from exc
    except asyncio.CancelledError:
        if not slot_disposed:
            if dispatched:
                slot_disposed = True
                await _spawn_and_await_cleanup(pool, slot, tmp_dir)
            else:
                tmp_dir.cleanup()
                pool.free_slots.put_nowait(slot)
                slot_disposed = True
        raise
    except HTTPException:
        if not slot_disposed:
            tmp_dir.cleanup()
            pool.free_slots.put_nowait(slot)
            slot_disposed = True
        raise
    except BaseException:
        if not slot_disposed:
            if dispatched:
                slot_disposed = True
                await _spawn_and_await_cleanup(pool, slot, tmp_dir)
            else:
                tmp_dir.cleanup()
                pool.free_slots.put_nowait(slot)
                slot_disposed = True
        raise
