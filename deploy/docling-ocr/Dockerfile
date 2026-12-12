FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DOCLING_ARTIFACTS_PATH=/models \
    HF_HUB_OFFLINE=1

WORKDIR /app
# The offline OCR worker runs on CPU. Resolve just the two CPU wheels from
# PyTorch, then the remaining stack from PyPI, using the Docling 2.25 APIs.
RUN pip install --no-cache-dir --no-deps --index-url https://download.pytorch.org/whl/cpu \
      torch==2.8.0+cpu torchvision==0.23.0+cpu && \
    pip install --no-cache-dir --only-binary=:all: \
      torch==2.8.0+cpu torchvision==0.23.0+cpu \
      fastapi==0.115.6 \
      uvicorn==0.34.0 \
      python-multipart==0.0.20 \
      docling==2.25.0 \
      docling-core==2.25.0 \
      docling-parse==3.4.0 \
      docling-ibm-models==3.4.0 \
      transformers==4.53.3 \
      pypdf==5.3.0 && \
    pip check && python -c "from docling.document_converter import DocumentConverter"

# Предзагрузка весов моделей Docling на этапе сборки образа для 100% автономной работы в сети internal: true!
# ВАЖНО: Docling 2.25.0 ожидает pathlib.Path в output_dir (вызывает output_dir.mkdir(...))!
RUN mkdir -p /models && \
    HF_HUB_OFFLINE=0 python3 -c "from pathlib import Path; from docling.utils.model_downloader import download_models; download_models(output_dir=Path('/models'), with_code_formula=False, with_picture_classifier=False)" && \
    chmod -R a+rX /models

COPY app.py /app/app.py
RUN useradd --system --uid 1000 ocruser
USER ocruser

EXPOSE 8091
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8091", "--workers", "1"]
