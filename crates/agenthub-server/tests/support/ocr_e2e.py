"""Runs inside the OCR image on Compose's internal network."""

import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import urllib.error
import urllib.request

from pypdf import PdfWriter
from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))
BOUNDARY = b"agenthub-e2e-ocr"
BASE = "http://127.0.0.1:8091"


def pdf(width=610, height=780, table=True):
    writer = PdfWriter()
    page = writer.add_blank_page(width, height)
    if table:
        font = DictionaryObject({
            NameObject("/Type"): NameObject("/Font"),
            NameObject("/Subtype"): NameObject("/Type1"),
            NameObject("/BaseFont"): NameObject("/Helvetica"),
        })
        page[NameObject("/Resources")] = DictionaryObject({
            NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})
        })
        lines = b"0.8 w 60 550 m 440 550 l 440 700 l 60 700 l h S 60 600 m 440 600 l S 60 650 m 440 650 l S 240 550 m 240 700 l S "
        labels = [(78,675,"Item"),(260,675,"Quantity"),(78,625,"Concrete"),(260,625,"18"),(78,575,"Steel"),(260,575,"24")]
        for x,y,text in labels:
            lines += f"BT /F1 14 Tf {x} {y} Td ({text}) Tj ET ".encode()
        stream = DecodedStreamObject()
        stream.set_data(lines)
        page[NameObject("/Contents")] = writer._add_object(stream)
    data = io.BytesIO()
    writer.write(data)
    return data.getvalue()


def post(data):
    parts = b"--" + BOUNDARY + b'\r\nContent-Disposition: form-data; name="file"; filename="test.pdf"\r\nContent-Type: application/pdf\r\n\r\n'
    request = urllib.request.Request(BASE + "/extract-tables",
        parts + data + b"\r\n--" + BOUNDARY + b"--\r\n",
        {"Content-Type": "multipart/form-data; boundary=" + BOUNDARY.decode()})
    try:
        with HTTP.open(request, timeout=140) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


@contextlib.contextmanager
def server(timeout):
    env = dict(os.environ, OCR_CONVERT_TIMEOUT_SECS=str(timeout))
    process = subprocess.Popen([sys.executable, "-m", "uvicorn", "app:app", "--host", "127.0.0.1", "--port", "8091"], env=env)
    try:
        for _ in range(200):
            try:
                with HTTP.open(BASE + "/healthz", timeout=1) as health:
                    assert health.status == 200
                    break
            except OSError:
                if process.poll() is not None:
                    raise RuntimeError("OCR exited before readiness")
                time.sleep(0.05)
        else:
            raise RuntimeError("OCR did not become healthy")
        yield process
    finally:
        process.terminate()
        process.wait(timeout=10)


assert os.environ["HF_HUB_OFFLINE"] == "1"
assert not any(row.split()[1] == "00000000" for row in Path("/proc/net/route").read_text().splitlines()[1:])
with server(110):
    status, body = post(pdf())
    assert status == 200, body
    assert body["page_count"] == 1, body
    assert any("<table" in table for table in body["tables_html"]), body
    status, body = post(pdf(10000, 10000, False))
    assert status == 422 and "pixels" in body["detail"], body

with server(0.05) as process:
    status, body = post(pdf())
    assert status == 504 and "killed" in body["detail"], body
    children = Path(f"/proc/{process.pid}/task/{process.pid}/children").read_text().split()
    for child in children:
        assert b"spawn_main" not in Path(f"/proc/{child}/cmdline").read_bytes()
