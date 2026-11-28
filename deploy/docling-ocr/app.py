"""Опциональный автономный HTTP-сайдкар табличного OCR PDF-сканов (Docling, MIT).

Инварианты безопасности и отказоустойчивости:
- Работает полностью офлайн (HF_HUB_OFFLINE=1, веса в /models) в Docker-сети `internal: true`.
- Весь разбор PDF (PdfReader, подсчёт пикселей и DocumentConverter.convert) выполняется
  в отдельном дочернем процессе (multiprocessing spawn), не блокируя asyncio event loop
  и гарантируя жёсткое завершение `proc.kill()` по таймауту!
- Результат передаётся через временный JSON-файл в `tmp_dir` (а не `multiprocessing.Queue`),
  что полностью исключает pipe-deadlock при большом HTML (до 32 MiB)!
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing as mp
import os
import tempfile
from pathlib import Path

from fastapi import FastAPI, File, HTTPException, UploadFile

MAX_UPLOAD_BYTES = int(os.environ.get("OCR_MAX_UPLOAD_BYTES", str(50 * 1024 * 1024)))
MAX_PAGES = int(os.environ.get("OCR_MAX_PAGES", "200"))
MAX_PIXELS_PER_PAGE = int(os.environ.get("OCR_MAX_PIXELS_PER_PAGE", "25000000"))
MAX_OUTPUT_BYTES = int(os.environ.get("OCR_MAX_OUTPUT_BYTES", str(32 * 1024 * 1024)))
CONVERT_TIMEOUT_SECS = int(os.environ.get("OCR_CONVERT_TIMEOUT_SECS", "110"))
RENDER_DPI = int(os.environ.get("OCR_RENDER_DPI", "200"))
ARTIFACTS_PATH = os.environ.get("DOCLING_ARTIFACTS_PATH", "/models")

app = FastAPI(title="agenthub-docling-ocr", version="0.3.0")
_mp_ctx = mp.get_context("spawn")
_ocr_slots = asyncio.Semaphore(1)


def _worker_convert(pdf_path: str, result_path: str) -> None:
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
            return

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
                return

        from docling.datamodel.base_models import InputFormat
        from docling.datamodel.pipeline_options import PdfPipelineOptions
        from docling.document_converter import DocumentConverter, PdfFormatOption

        opts = PdfPipelineOptions(artifacts_path=Path(ARTIFACTS_PATH))
        converter = DocumentConverter(
            format_options={InputFormat.PDF: PdfFormatOption(pipeline_options=opts)}
        )
        result = converter.convert(pdf_path)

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
                return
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


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/extract-tables")
async def extract_tables(file: UploadFile = File(...)) -> dict[str, object]:
    if _ocr_slots.locked():
        raise HTTPException(status_code=503, detail="OCR worker is busy")

    async with _ocr_slots:
        data = await file.read(MAX_UPLOAD_BYTES + 1)
        if len(data) > MAX_UPLOAD_BYTES:
            raise HTTPException(status_code=413, detail="PDF exceeds MAX_UPLOAD_BYTES")
        if not data.startswith(b"%PDF-"):
            raise HTTPException(status_code=400, detail="Invalid PDF magic header")
        return await _extract(data)


async def _extract(data: bytes) -> dict[str, object]:
    with tempfile.TemporaryDirectory(prefix="docling-") as tmp_dir:
        pdf_path = Path(tmp_dir) / "input.pdf"
        result_path = Path(tmp_dir) / "result.json"
        pdf_path.write_bytes(data)

        proc = _mp_ctx.Process(target=_worker_convert, args=(str(pdf_path), str(result_path)))
        proc.start()

        try:
            deadline = asyncio.get_running_loop().time() + CONVERT_TIMEOUT_SECS
            while proc.is_alive():
                if asyncio.get_running_loop().time() >= deadline:
                    raise HTTPException(status_code=504, detail="OCR conversion timed out and worker was killed")
                await asyncio.sleep(0.025)
        finally:
            if proc.is_alive():
                proc.kill()
            await asyncio.to_thread(proc.join, 5)
            if not proc.is_alive():
                proc.close()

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
