# Спецификация 06 — Изолированный `ingest-worker`, нормализация смет и `SmetaValidator` (`agenthub-ingest`)

Эталонные артефакты:
- Валидатор: [examples/rust/smeta_validator.rs](../examples/rust/smeta_validator.rs)
- Схемы: [manifest.v1.schema.json](../examples/schemas/manifest.v1.schema.json), [smeta_audit_result.v1.schema.json](../examples/schemas/smeta_audit_result.v1.schema.json)

---

## 1. Изоляция недоверенного парсинга (`ingest-worker`) и безопасная граница чтения

```mermaid
flowchart LR
    Upload["HTTP Multipart (потоково)\nuploads/<job_id>/<uuid>.bin\n(оригинальные имена НЕ в ФС!)"] --> Reg["UploadRegistry (доверенный)\nfile_id -> {path, size, sha256}"]
    Reg --> IW["bwrap --unshare-net + cgroup v2\nagenthub-server ingest-worker\nmemory.max=512M, pids.max=32, 60s"]
    IW --> Stg["staging/<job_id>/\nnormalized/ + source_index.json + manifest.json"]
    Stg --> Sup["Supervisor SnapshotPublisher\n1. O_NOFOLLOW без symlink и '..'\n2. Сверка raw SHA-256 с UploadRegistry\n3. Запрет перезаписи reserved preset names\n4. Запись compiled preset files\n5. chmod a-w -R"]
    Sup --> Snap["snapshots/<job_id>/ (RO)\nЖивёт до терминального статуса job!"]
```

### Обязательные инварианты границы чтения основного процесса
1. `ingest-worker` запускается как субкоманда `agenthub-server ingest-worker --spec /in/ingest_spec.json --out /staging` внутри `BwrapProfile::Ingest` (`--unshare-net`, без секретов, без профилей CLI).
2. **Основной процесс (`SnapshotPublisher`) НЕ доверяет самоотчёту `ingest-worker`:** при публикации `snapshot_dir`:
   - Все пути в `manifest.json` валидируются по [manifest.v1.schema.json](../examples/schemas/manifest.v1.schema.json) (строго запрещены `..`), затем с виртуального пути снимается обязательный префикс `"/workspace/"` (`path.strip_prefix("/workspace/")`), и полученный относительный путь проверяется на отсутствие `Component::ParentDir`, `Component::RootDir` и `Component::Prefix`.
   - Открытие каждого файла внутри закреплённого каталога выполняется **покомпонентным обходом `openat` с флагами `O_NOFOLLOW | O_DIRECTORY`** на каждом промежуточном каталоге и `O_NOFOLLOW` на конечном файле, с проверкой `fstat` → `is_file()` (отсекает symlink в промежуточных папках, FIFO и device-файлы!).
   - Для каждого `files[]` в `manifest.json` проверяется, что `file_id` принадлежит `UploadRegistry` этой `job_id`, а `sha256` совпадает с хешем, посчитанным **HTTP-сервером при приёме upload**!
   - Зарезервированные имена доверенных файлов (`AGENTS.md`, `AGENTS.override.md`, `.agents`, `system_prompt.md`, `task_instructions.md`, `schema.json`, `manifest.json`) запрещено создавать `ingest-worker` — их **единолично** записывает `SnapshotPublisher`!
   - При чтении `/out/result.json` после CLI-попытки используется покомпонентный `openat` + `O_NOFOLLOW` + `fstat::is_file()` + `io::Read::take(max_result_artifact_bytes + 1)` (`16 MiB`).
3. **Срок жизни snapshot:** `snapshots/<job_id>/` сохраняется до перехода `execution_jobs` в терминальный статус (переживает все repair-ходы и fallback!), и удаляется после завершения job (или фоновым `RetentionCleaner`).

---

## 2. Жёсткие лимиты и определение формата (`magic.rs`, `zip_guard.rs`)

| Контур | Параметры (все присутствуют в `agenthub.example.toml`) | Дефолт |
|---|---|---|
| Multipart | `max_total_upload_bytes` / `max_part_bytes` / `max_files` / `max_parts` / `upload_timeout_secs` | `100 MiB` / `50 MiB` / `32` / `48` / `120 s` |
| ZIP (`.xlsx`/`.xlsb`) | `max_zip_entries` / `max_zip_entry_uncompressed_bytes` / `max_zip_total_uncompressed_bytes` / `max_zip_compression_ratio` | `2_000` / `32 MiB` / `128 MiB` / `100` |
| ZIP безопасность | Path traversal (`..`, `/`), symlink, вложенные архивы | **Отказ** |
| Таблицы | `max_sheets` / `max_rows_per_sheet` / `max_cols_per_sheet` / `max_cells_per_workbook` / `max_shared_strings_bytes` | `64` / `50_000` / `256` / `500_000` / `32 MiB` |
| OLE/BIFF (`.xls`) | `max_ole_file_bytes` / `max_ole_streams` | `32 MiB` / `256` |
| XML/GGE | `max_xml_depth` / `max_xml_nodes` / `max_xml_attrs_per_node` / `max_xml_text_bytes`, запрет `<!DOCTYPE`/DTD/XXE | `64` / `500_000` / `128` / `64 MiB` |
| JSON Schema | Root `"type": "object"`, запрет внешних `$ref`, `max_schema_bytes` | `256 KiB` |
| PDF / `docling-ocr` | `max_pdf_pages` / `max_ocr_pixels_per_page` / `max_ocr_output_bytes` / `timeout_secs` | `200` / `25_000_000` / `32 MiB` / `120 s` |

### Точное ветвление magic-детектора (`magic.rs`)
- `PK\x03\x04` (ZIP):
  - содержит `xl/workbook.xml` → `DetectedFormat::Xlsx`;
  - содержит `xl/workbook.bin` → `DetectedFormat::Xlsb`;
  - иначе → отклонить неизвестный ZIP.
- `D0 CF 11 E0 A1 B1 1A E1` → `DetectedFormat::Xls` (OLE2/BIFF).
- `%PDF-` → `DetectedFormat::Pdf`.
- XML prolog / корневой тег (`<Construction>`, `<Object>`, `<LocalEstimate>`, `<?xml`) → `DetectedFormat::XmlGge`.
- Текст (UTF-8 / CP1251 с разделителями `;`/`,`) → `Csv` / `Txt`.

---

## 3. Точный API `calamine =0.26.1` и сохранение десятичной точности (`xlsx_normalizer.rs`)

1. **Pre-scan до `calamine` (отдельно для XLSX и XLSB!):**
   - Общий потоковый `zip_guard::verify_zip_bounds(path, limits)` проверяет все записи ZIP через `io::Read::take(max_entry + 1)`, лимит записей, compression ratio и запрет path traversal/symlink.
   - Для **`.xlsx` (XML-листы):** проверяет `xl/sharedStrings.xml` <= `max_shared_strings_bytes` И потоковым `quick-xml` сканирует каждый `xl/worksheets/sheet*.xml` — проверяя не только `<dimension ref="..."/>`, но и **фактические координаты `r="..."` ячеек** (защита от отсутствующего или заниженного `<dimension>`!) и подсчитывая фактическое число строк/колонок/ячеек **до** вызова `calamine::Xlsx`!
   - Для **`.xlsb` (бинарные листы):** проверяет размер каждого бинарного `xl/worksheets/sheet*.bin` и `xl/sharedStrings.bin` по лимиту распакованных байт `max_zip_entry_uncompressed_bytes` + проверяет габариты `BrtWsDim` / фактический счётчик строк и ячеек при чтении записей до материализации.
   - Для **`.xls` (OLE2/BIFF):** проверка `size <= max_ole_file_bytes` и числа OLE-потоков `<= max_ole_streams`.
2. **Верифицированные методы `calamine =0.26.1`:**
   - Для `Xlsx`: `workbook.load_merged_regions()?` + `workbook.merged_regions_by_sheet(sheet)` (или `workbook.worksheet_merge_cells(sheet)` — НЕ выдуманный `merge_cells_by_sheet_name`!).
   - Формулы: `workbook.worksheet_formula(sheet)` + раскрытие shared formulas.
3. **Сохранение точных десятичных строк (без потерь `f64`):**
   - Для **`.xlsx`**: из предварительно проверенного ZIP-контейнера `quick-xml` извлекает сырые строковые значения `<v>` числовых ячеек (`t="n"` / без `t`) параллельно с формулами/merged regions из `calamine`, сохраняя точную десятичную запись (например `"12450.50"`).
   - Для двоичных **`.xls` / `.xlsb`**: преобразование `f64` → `Decimal::from_f64_retain(v)` с нормализацией двоичного шума до 6 знаков после запятой (явно фиксируется в `normalized/workbook_summary.json` флагом `binary_float_source: true`).
4. **Выходные артефакты в `/workspace/normalized/`:**
   - `workbook_summary.json` — список листов, шапки 12 граф, флаги бинарного источника.
   - `formula_audit.json` — подозрительные ручные подмены (`hardcoded_override_in_formula_column`) и пустые кэшированные значения (`missing_cached_value`), с явной пометкой возможного устаревания `cached_value`.
   - `section_NN.json` — нарезанные разделы ЛСР с точными координатами `"sheet"` и `"cell"` (`"ЛСР!H15"`).
   - **`source_index.json` (`EstimateSourceIndex`)** — доверенный детерминированный индекс исходной сметы, строго совпадающий по схеме с [examples/rust/smeta_validator.rs](../examples/rust/smeta_validator.rs):
     - `expected_sections: Map<source_ref, { section_id, limited_charges_total, document_reported_section_total }>`
     - `expected_lines: Map<source_ref, { section_id, position_no, qty, unit_price, combined_coeff, price_index, document_reported_total }>`
     - `expected_document_grand_total: Option<Decimal>`
     Основной процесс загружает `source_index.json` из неизменяемого snapshot и передаёт напрямую в `SmetaValidator`!

---

## 4. `gge_xml.rs`, `pdf_sidecar.rs` и `SmetaValidator` (`rust_decimal`)

- **`gge_xml.rs` (`quick-xml`):** потоковый парсер, мгновенный отказ на `Event::DocType`, счётчики глубины/узлов/атрибутов/байт текста, генерация `normalized/gge_tree.json` + `normalized/source_index.json` с `xml_path` и `Decimal`-строками.
- **`pdf_sidecar.rs`:** вызывается **из основного процесса** по изолированной сети `ocr_internal` (`http://docling-ocr:8091/extract-tables` в Compose или `http://127.0.0.1:8091` в systemd) с таймаутом и лимитом ответа; HTML-таблицы санитизируются и добавляются в snapshot до `chmod a-w`.
- **`SmetaValidator` ([examples/rust/smeta_validator.rs](../examples/rust/smeta_validator.rs)):**
  - Реализует трейт `agenthub_core::validation::ResponseValidator` (определённый в Phase 1, что разрывает циклическую зависимость Phase 4 ↔ Phase 5!).
  - Проверяет:
    1. JSON Schema ([smeta_audit_result.v1.schema.json](../examples/schemas/smeta_audit_result.v1.schema.json), `minItems: 1`, `BoundedDecimal` max 15 целых + 6 дробных знаков).
    2. Полноту и уникальность всех `source_ref` относительно доверенного `EstimateSourceIndex` (непустая смета с `sections: []` или пропущенной/выдуманной строкой отклоняется!).
    3. Совпадение `qty`, `unit_price`, `document_reported_total`, `document_reported_section_total`, `document_reported_grand_total` с `EstimateSourceIndex`.
    4. Десятичную арифметику **строго через `checked_mul`/`checked_add`/`checked_sub`** (переполнение → `decimal_overflow`, без паники!), с независимым суммированием `expected_line` в разделы и смету (без накопления допуска).
    5. Согласованность флагов `source_discrepancy` на всех 3 уровнях (строка, раздел, сводка): реальное расхождение в исходной смете при верном `recalculated_total` модели принимается как валидный бизнес-ответ аудитора (0 ремонтов!).
  - `SmetaGuardrail` (`impl embacle::guardrail::Guardrail`) делегирует в `SmetaValidator`.
