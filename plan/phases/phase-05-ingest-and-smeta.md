# Фаза 5 — Изолированный `ingest-worker`, нормализация смет и `SmetaValidator` (`agenthub-ingest`)

**Цель фазы:** реализовать детерминированный, защищённый от атак на парсеры конвейер подготовки документов (`.xlsx`, `.xls`, `.xlsb`, `.xml`, `.gge`, `.pdf`, `.csv`, `.txt`), выполняемый в изолированном подпроцессе `agenthub-server ingest-worker` внутри `bwrap --unshare-net` + cgroup v2, а также валидатор смет `SmetaValidator` на `rust_decimal` и адаптер `SmetaGuardrail` (`impl embacle::guardrail::Guardrail`).

**Опорные спецификации и примеры:**
- [specs/06-ingest-and-smeta-guardrail.md](../specs/06-ingest-and-smeta-guardrail.md)
- [examples/rust/smeta_validator.rs](../examples/rust/smeta_validator.rs)
- [examples/schemas/manifest.v1.schema.json](../examples/schemas/manifest.v1.schema.json)
- [examples/schemas/smeta_audit_result.v1.schema.json](../examples/schemas/smeta_audit_result.v1.schema.json)

---

## Задачи фазы

1. **`limits.rs` и `magic.rs` (защита от враждебных входов):**
   - `IngestLimits`:
     - `max_total_upload_bytes` (100 MiB), `max_part_bytes` (50 MiB), `max_files = 32`, **`max_parts = 48`** (32 файла + до 16 полей формы — строго согласовано с API и `agenthub.example.toml`!),
     - ZIP-контейнеры (`.xlsx`/`.xlsb`): `max_zip_entries = 2_000`, `max_zip_entry_uncompressed_bytes = 32 MiB`, `max_zip_total_uncompressed_bytes = 128 MiB`, `max_zip_compression_ratio = 100`, запрет вложенных архивов и path traversal в zip entry names,
     - Таблицы: `max_sheets = 64`, `max_rows_per_sheet = 50_000`, `max_cols_per_sheet = 256`, `max_cells_per_workbook = 500_000`, `max_shared_strings_bytes = 32 MiB`, отдельные лимиты OLE/BIFF для `.xls`,
     - XML/GGE: `max_xml_depth = 64`, `max_xml_nodes = 500_000`, `max_xml_attrs_per_node = 128`, `max_xml_text_bytes = 64 MiB`, **жёсткое отклонение `<!DOCTYPE` / DTD / `<!ENTITY` / внешних ссылок**,
     - JSON Schema: валидация, запрет внешних `$ref` (`http://`, `https://`, `file://`), обязательный root `"type": "object"`, `max_schema_bytes = 256 KiB`,
     - PDF/OCR: `max_pdf_pages = 200`, `max_ocr_pixels_per_page = 25_000_000`, `max_ocr_output_bytes = 32 MiB`, таймаут на документ.
   - Определение формата по magic bytes: ZIP + `xl/workbook.xml` → `Xlsx`, ZIP + `xl/workbook.bin` → `Xlsb`, OLE2 `D0 CF 11 E0` → `Xls`, `%PDF-` → `Pdf`, XML prolog / `<Construction>` / `<Object>` → `XmlGge`. **Не доверять** расширению и имени файла!
2. **`xlsx_normalizer.rs` (`calamine =0.26.1` + ZIP pre-scanner + raw XML decimal):**
   - Перед открытием книги: общий потоковый ZIP pre-scanner (`zip`), а для `.xlsx` — потоковый `quick-xml` скан `xl/sharedStrings.xml` и фактических координат ячеек `r="..."` (а не только `<dimension>`); для бинарного `.xlsb` — проверка лимитов распакованных `sheet*.bin`/`sharedStrings.bin` и счётчика записей до материализации.
   - Использовать верифицированные методы `calamine =0.26.1`: `load_merged_regions()` + `merged_regions_by_sheet()` / `worksheet_merge_cells()` и `worksheet_formula()`.
   - Для `.xlsx` сохранять исходные десятичные строки `<v>` напрямую из XML листа (без потерь `f64`), для `.xls`/`.xlsb` применять задокументированное преобразование `f64 -> Decimal` с флагом `binary_float_source: true`.
   - Генерировать `workbook_summary.json`, `formula_audit.json`, `section_NN.json` и доверенный **`source_index.json` (`EstimateSourceIndex`)**!
3. **`gge_xml.rs` (`quick-xml`):**
   - Потоковый разбор `.xml`/`.gge`, мгновенный отказ на `Event::DocType`, генерация `gge_tree.json` и `source_index.json` с `xml_path` и десятичными строками.
4. **`pdf_sidecar.rs`:**
   - HTTP-клиент к автономному сайдкару `docling-ocr` (в основном процессе, с лимитами страниц/пикселей/времени/объёма) + нарезка `raw/pdf_pages/page_NNN.pdf`.
5. **`worker.rs` (`ingest-worker`):**
   - Вход по серверным UUID-путям, генерация `manifest.json` (валидируется по строгому [manifest.v1.schema.json](../examples/schemas/manifest.v1.schema.json) без `..`), проверка `O_NOFOLLOW` и сверка raw SHA-256 с `UploadRegistry` на стороне supervisor.
6. **`smeta_validator.rs` и `smeta_guardrail.rs` (`rust_decimal`, `checked_*`, `EstimateSourceIndex`):**
   - Реализует `agenthub_core::validation::ResponseValidator` и `embacle::guardrail::Guardrail`.
   - Сверяет ответ с `EstimateSourceIndex`: непустая смета не проходит с `sections: []`, проверяются полнота/уникальность `source_ref` и исходные числа, используется `checked_mul`/`checked_add`/`checked_sub` (overflow → `decimal_overflow`), разделы и сводка суммируют независимо пересчитанные `expected_line`, различаются `source_discrepancy = true` (валидный ответ аудитора!) и ошибка модели.

---

## Гейт приёмки фазы 5

- `cargo test -p agenthub-ingest` + совместный тест `SmetaValidator` + `SmetaRepairExecutor` (`cargo test -p agenthub-runners --test ...`):
  1. ZIP-bomb, XML `<!DOCTYPE`/XXE, path traversal (`../../AGENTS.md`, `..` в manifest) и XLSB (`xl/workbook.bin`) проходят проверки.
  2. `xlsx_normalizer`: программно сгенерированный `.xlsx` с 2-этажной шапкой, формулой `=F2*G2` и ручной подменой → шапка раскрыта, `formula_audit.json` и `source_index.json` точны, десятичные строки без артефактов `f64`.
  3. `SmetaValidator` (`rust_decimal`): (а) корректная смета проходит; (б) реальное расхождение в исходном Excel (`source_discrepancy: true` с верным пересчётом) проходит без ремонта; (в) пустой `sections: []`, выдуманная координата, пропущенная строка, ошибка пересчёта модели и переполнение Decimal отклонены с точным `json_pointer`.
  4. Совместный тест `SmetaRepairExecutor` + реальный `SmetaValidator` + `mock_cli_harness.sh` (`MOCK_MODE=repair_once`): битый ответ на ходе 1 → точечный ремонт на ходе 2 на том же маршруте → успех!
- `cargo clippy -p agenthub-ingest --all-targets -- -D warnings` — 0 предупреждений.
