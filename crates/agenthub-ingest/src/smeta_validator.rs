//! Эталонный детерминированный валидатор строительных смет на `rust_decimal`.
//!
//! Закрытые инварианты:
//! 1. Сверка с доверенным `EstimateSourceIndex`:
//!    - полнота и уникальность И строк, И разделов;
//!    - принадлежность каждой строки своему `section_id` (нельзя переставить позицию в другой раздел!);
//!    - сверка `qty`, `unit_price`, `combined_coeff`, `price_index`, `limited_charges_total`,
//!      `document_reported_total`, `document_reported_section_total`, `document_reported_grand_total`!
//! 2. ВСЯ десятичная арифметика (включая сравнения разниц!) строго через `checked_mul` / `checked_add` / `checked_sub` —
//!    переполнение возвращает `ValidationDiagnostic { rule: "decimal_overflow", ... }`, без паники!
//! 3. Суммы разделов и сметы складываются из НЕЗАВИСИМО пересчитанных `expected_line`.

use std::collections::{BTreeMap, HashSet};

pub use agenthub_core::models::MethodologyConfig;
use agenthub_core::validation::{ResponseValidator, ValidationDiagnostic};
use serde_json::Value;

use crate::{IngestError, Result};

use rust_decimal::RoundingStrategy;
use rust_decimal::prelude::*;
use serde::{Deserialize, Serialize};

/// Доверенный индекс исходной сметы, сгенерированный `ingest-worker` из неизменяемого snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EstimateSourceIndex {
    pub expected_sections: BTreeMap<String, SourceSectionExpectation>,
    pub expected_lines: BTreeMap<String, SourceLineExpectation>,
    #[serde(with = "rust_decimal::serde::str_option")]
    pub expected_document_grand_total: Option<Decimal>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceSectionExpectation {
    pub section_id: String,
    #[serde(with = "rust_decimal::serde::str")]
    pub limited_charges_total: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub document_reported_section_total: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceLineExpectation {
    pub section_id: String,
    pub position_no: String,
    #[serde(with = "rust_decimal::serde::str")]
    pub qty: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub unit_price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub combined_coeff: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub price_index: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub document_reported_total: Decimal,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SmetaAuditOutput {
    pub methodology_version: String,
    pub sections: Vec<SmetaSection>,
    pub summary: SmetaSummary,
    pub findings: Vec<SmetaFinding>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SmetaFinding {
    pub source_ref: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SmetaSection {
    pub section_id: String,
    pub source_ref: String,
    pub lines: Vec<SmetaLine>,
    #[serde(with = "rust_decimal::serde::str")]
    pub limited_charges_total: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub document_reported_section_total: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub recalculated_section_total: Decimal,
    pub source_discrepancy: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SmetaLine {
    pub position_no: String,
    pub source_ref: String,
    #[serde(with = "rust_decimal::serde::str")]
    pub qty: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub unit_price: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub combined_coeff: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub price_index: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub document_reported_total: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub recalculated_total: Decimal,
    pub source_discrepancy: bool,
    #[serde(with = "rust_decimal::serde::str")]
    pub discrepancy_delta: Decimal,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SmetaSummary {
    #[serde(with = "rust_decimal::serde::str")]
    pub recalculated_subtotal: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub recalculated_vat: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub recalculated_grand_total: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub document_reported_grand_total: Decimal,
    pub source_discrepancy: bool,
}

fn round_money(val: Decimal, scale: u32) -> Decimal {
    val.round_dp_with_strategy(scale, RoundingStrategy::MidpointAwayFromZero)
}

fn push_overflow(
    diags: &mut Vec<ValidationDiagnostic>,
    ptr: String,
    source_ref: Option<String>,
    op: &str,
) {
    diags.push(ValidationDiagnostic {
        rule: "decimal_overflow".into(),
        json_pointer: ptr,
        source_ref,
        expected: Some("bounded Decimal without overflow".into()),
        actual: Some(op.into()),
        message: format!("Переполнение десятичной арифметики при операции {op}"),
    });
}

fn abs_diff_checked(a: Decimal, b: Decimal) -> Option<Decimal> {
    a.checked_sub(b).map(|d| d.abs())
}

pub fn validate_smeta_against_source(
    output: &SmetaAuditOutput,
    source: &EstimateSourceIndex,
    cfg: &MethodologyConfig,
) -> std::result::Result<(), Vec<ValidationDiagnostic>> {
    let mut diags = Vec::new();
    let mut seen_section_refs = HashSet::new();
    let mut seen_line_refs = HashSet::new();

    for (i, finding) in output.findings.iter().enumerate() {
        let reference = &finding.source_ref;
        if !source.expected_sections.contains_key(reference)
            && !source.expected_lines.contains_key(reference)
        {
            diags.push(ValidationDiagnostic {
                rule: "unknown_finding_source_ref".into(),
                json_pointer: format!("/findings/{i}/source_ref"),
                source_ref: Some(reference.clone()),
                expected: Some("known section or line ref from source_index.json".into()),
                actual: Some(reference.clone()),
                message: "Замечание ссылается на неизвестный раздел или позицию".into(),
            });
        }
    }

    if output.methodology_version != cfg.version {
        diags.push(ValidationDiagnostic {
            rule: "methodology_version_mismatch".into(),
            json_pointer: "/methodology_version".into(),
            source_ref: None,
            expected: Some(cfg.version.clone()),
            actual: Some(output.methodology_version.clone()),
            message: "Несоответствие версии методики расчёта".into(),
        });
    }

    if !source.expected_lines.is_empty() && output.sections.is_empty() {
        diags.push(ValidationDiagnostic {
            rule: "empty_sections_for_non_empty_source".into(),
            json_pointer: "/sections".into(),
            source_ref: None,
            expected: Some(format!("{} source line(s)", source.expected_lines.len())),
            actual: Some("0 sections".into()),
            message: "Модель вернула пустой список разделов по непустой исходной смете".into(),
        });
    }

    let mut independent_grand_subtotal = Decimal::ZERO;
    let mut section_locations = BTreeMap::new();

    for (s_idx, sec) in output.sections.iter().enumerate() {
        let sec_ptr = format!("/sections/{s_idx}");
        if !seen_section_refs.insert(sec.source_ref.clone()) {
            diags.push(ValidationDiagnostic {
                rule: "duplicate_section_source_ref".into(),
                json_pointer: format!("{sec_ptr}/source_ref"),
                source_ref: Some(sec.source_ref.clone()),
                expected: Some("unique section source_ref".into()),
                actual: Some(sec.source_ref.clone()),
                message: "Дублирование раздела исходной сметы".into(),
            });
        }

        let (trusted_limited_charges, trusted_sec_reported) = if let Some(src_sec) =
            source.expected_sections.get(&sec.source_ref)
        {
            section_locations
                .entry(src_sec.section_id.as_str())
                .or_insert(s_idx);
            if sec.section_id != src_sec.section_id {
                diags.push(ValidationDiagnostic {
                    rule: "section_id_mismatch".into(),
                    json_pointer: format!("{sec_ptr}/section_id"),
                    source_ref: Some(sec.source_ref.clone()),
                    expected: Some(src_sec.section_id.clone()),
                    actual: Some(sec.section_id.clone()),
                    message: "Идентификатор раздела не совпадает с source_index".into(),
                });
            }
            if sec.limited_charges_total != src_sec.limited_charges_total {
                diags.push(ValidationDiagnostic {
                    rule: "source_limited_charges_mismatch".into(),
                    json_pointer: format!("{sec_ptr}/limited_charges_total"),
                    source_ref: Some(sec.source_ref.clone()),
                    expected: Some(src_sec.limited_charges_total.to_string()),
                    actual: Some(sec.limited_charges_total.to_string()),
                    message: "Лимитированные начисления раздела изменены относительно источника"
                        .into(),
                });
            }
            if sec.document_reported_section_total != src_sec.document_reported_section_total {
                diags.push(ValidationDiagnostic {
                    rule: "source_section_total_mismatch".into(),
                    json_pointer: format!("{sec_ptr}/document_reported_section_total"),
                    source_ref: Some(sec.source_ref.clone()),
                    expected: Some(src_sec.document_reported_section_total.to_string()),
                    actual: Some(sec.document_reported_section_total.to_string()),
                    message: "Сумма раздела документа изменена относительно исходного индекса"
                        .into(),
                });
            }
            (
                src_sec.limited_charges_total,
                src_sec.document_reported_section_total,
            )
        } else {
            // Любая ссылка на раздел, отсутствующая в доверенном source_index, ВСЕГДА отклоняется (даже при пустом индексе)!
            diags.push(ValidationDiagnostic {
                rule: "unknown_section_source_ref".into(),
                json_pointer: format!("{sec_ptr}/source_ref"),
                source_ref: Some(sec.source_ref.clone()),
                expected: Some("known section ref from source_index.json".into()),
                actual: Some(sec.source_ref.clone()),
                message: "Ссылка на раздел отсутствует в доверенном source_index.json".into(),
            });
            (
                sec.limited_charges_total,
                sec.document_reported_section_total,
            )
        };

        let mut independent_sec_sum = Decimal::ZERO;

        for (l_idx, line) in sec.lines.iter().enumerate() {
            let line_ptr = format!("{sec_ptr}/lines/{l_idx}");
            if !seen_line_refs.insert(line.source_ref.clone()) {
                diags.push(ValidationDiagnostic {
                    rule: "duplicate_source_ref".into(),
                    json_pointer: format!("{line_ptr}/source_ref"),
                    source_ref: Some(line.source_ref.clone()),
                    expected: Some("unique source_ref".into()),
                    actual: Some(line.source_ref.clone()),
                    message: "Дублирование исходной позиции сметы".into(),
                });
            }

            let (qty, unit_price, coeff, index, trusted_line_reported) = if let Some(src_line) =
                source.expected_lines.get(&line.source_ref)
            {
                if src_line.section_id != sec.section_id {
                    diags.push(ValidationDiagnostic {
                        rule: "line_wrong_section".into(),
                        json_pointer: format!("{line_ptr}/source_ref"),
                        source_ref: Some(line.source_ref.clone()),
                        expected: Some(src_line.section_id.clone()),
                        actual: Some(sec.section_id.clone()),
                        message: "Позиция перемещена в чужой раздел сметы".into(),
                    });
                }
                if line.position_no != src_line.position_no {
                    diags.push(ValidationDiagnostic {
                        rule: "position_no_mismatch".into(),
                        json_pointer: format!("{line_ptr}/position_no"),
                        source_ref: Some(line.source_ref.clone()),
                        expected: Some(src_line.position_no.clone()),
                        actual: Some(line.position_no.clone()),
                        message: "Номер позиции изменён относительно исходной сметы".into(),
                    });
                }
                for (field, actual_v, exp_v, rule) in [
                    ("qty", line.qty, src_line.qty, "source_qty_mismatch"),
                    (
                        "unit_price",
                        line.unit_price,
                        src_line.unit_price,
                        "source_unit_price_mismatch",
                    ),
                    (
                        "combined_coeff",
                        line.combined_coeff,
                        src_line.combined_coeff,
                        "source_coeff_mismatch",
                    ),
                    (
                        "price_index",
                        line.price_index,
                        src_line.price_index,
                        "source_index_mismatch",
                    ),
                    (
                        "document_reported_total",
                        line.document_reported_total,
                        src_line.document_reported_total,
                        "source_reported_total_mismatch",
                    ),
                ] {
                    if actual_v != exp_v {
                        diags.push(ValidationDiagnostic {
                            rule: rule.into(),
                            json_pointer: format!("{line_ptr}/{field}"),
                            source_ref: Some(line.source_ref.clone()),
                            expected: Some(exp_v.to_string()),
                            actual: Some(actual_v.to_string()),
                            message: format!("Поле {field} не совпадает с исходным документом"),
                        });
                    }
                }
                // Пересчёт и дельта опираются строго на ДОВЕРЕННЫЕ значения из source_index!
                (
                    src_line.qty,
                    src_line.unit_price,
                    src_line.combined_coeff,
                    src_line.price_index,
                    src_line.document_reported_total,
                )
            } else {
                // Любая ссылка на позицию, отсутствующая в доверенном source_index, ВСЕГДА отклоняется!
                diags.push(ValidationDiagnostic {
                    rule: "unknown_line_source_ref".into(),
                    json_pointer: format!("{line_ptr}/source_ref"),
                    source_ref: Some(line.source_ref.clone()),
                    expected: Some("known line ref from source_index.json".into()),
                    actual: Some(line.source_ref.clone()),
                    message: "Выдуманная или отсутствующая в source_index.json ссылка на позицию"
                        .into(),
                });
                (
                    line.qty,
                    line.unit_price,
                    line.combined_coeff,
                    line.price_index,
                    line.document_reported_total,
                )
            };

            let Some(expected_line_raw) = qty
                .checked_mul(unit_price)
                .and_then(|v| v.checked_mul(coeff))
                .and_then(|v| v.checked_mul(index))
            else {
                push_overflow(
                    &mut diags,
                    format!("{line_ptr}/recalculated_total"),
                    Some(line.source_ref.clone()),
                    "qty * unit_price * coeff * index",
                );
                continue;
            };
            let expected_line = round_money(expected_line_raw, cfg.rounding_scale);

            match abs_diff_checked(line.recalculated_total, expected_line) {
                Some(d) if d > cfg.line_tolerance => diags.push(ValidationDiagnostic {
                    rule: "line_recalculation_error".into(),
                    json_pointer: format!("{line_ptr}/recalculated_total"),
                    source_ref: Some(line.source_ref.clone()),
                    expected: Some(expected_line.to_string()),
                    actual: Some(line.recalculated_total.to_string()),
                    message: format!("Ошибка пересчёта модели в позиции {}", line.position_no),
                }),
                None => push_overflow(
                    &mut diags,
                    format!("{line_ptr}/recalculated_total"),
                    Some(line.source_ref.clone()),
                    "recalc diff",
                ),
                _ => {}
            }

            // Дельта и флаг source_discrepancy рассчитываются строго от ДОВЕРЕННОГО trusted_line_reported!
            let Some(expected_delta_raw) = trusted_line_reported.checked_sub(expected_line) else {
                push_overflow(
                    &mut diags,
                    format!("{line_ptr}/discrepancy_delta"),
                    Some(line.source_ref.clone()),
                    "delta sub",
                );
                continue;
            };
            let expected_delta = round_money(expected_delta_raw, cfg.rounding_scale);

            match abs_diff_checked(line.discrepancy_delta, expected_delta) {
                Some(d) if d > cfg.line_tolerance => diags.push(ValidationDiagnostic {
                    rule: "discrepancy_delta_mismatch".into(),
                    json_pointer: format!("{line_ptr}/discrepancy_delta"),
                    source_ref: Some(line.source_ref.clone()),
                    expected: Some(expected_delta.to_string()),
                    actual: Some(line.discrepancy_delta.to_string()),
                    message:
                        "discrepancy_delta не равен document_reported_total - recalculated_total"
                            .into(),
                }),
                None => push_overflow(
                    &mut diags,
                    format!("{line_ptr}/discrepancy_delta"),
                    Some(line.source_ref.clone()),
                    "delta diff",
                ),
                _ => {}
            }

            let line_has_diff = expected_delta.abs() > cfg.line_tolerance;
            if line_has_diff != line.source_discrepancy {
                diags.push(ValidationDiagnostic {
                    rule: "source_discrepancy_flag_mismatch".into(),
                    json_pointer: format!("{line_ptr}/source_discrepancy"),
                    source_ref: Some(line.source_ref.clone()),
                    expected: Some(line_has_diff.to_string()),
                    actual: Some(line.source_discrepancy.to_string()),
                    message: "Флаг source_discrepancy противоречит дельте строки".into(),
                });
            }

            match independent_sec_sum.checked_add(expected_line) {
                Some(sum) => independent_sec_sum = sum,
                None => push_overflow(
                    &mut diags,
                    format!("{sec_ptr}/recalculated_section_total"),
                    Some(sec.source_ref.clone()),
                    "section sum",
                ),
            }
        }

        let Some(expected_sec_raw) = independent_sec_sum.checked_add(trusted_limited_charges)
        else {
            push_overflow(
                &mut diags,
                format!("{sec_ptr}/recalculated_section_total"),
                Some(sec.source_ref.clone()),
                "section + limited_charges",
            );
            continue;
        };
        let expected_section = round_money(expected_sec_raw, cfg.rounding_scale);

        match abs_diff_checked(sec.recalculated_section_total, expected_section) {
            Some(d) if d > cfg.section_tolerance => diags.push(ValidationDiagnostic {
                rule: "section_total_mismatch".into(),
                json_pointer: format!("{sec_ptr}/recalculated_section_total"),
                source_ref: Some(sec.source_ref.clone()),
                expected: Some(expected_section.to_string()),
                actual: Some(sec.recalculated_section_total.to_string()),
                message: format!(
                    "Итог раздела {} не сходится с независимым пересчётом",
                    sec.section_id
                ),
            }),
            None => push_overflow(
                &mut diags,
                format!("{sec_ptr}/recalculated_section_total"),
                Some(sec.source_ref.clone()),
                "section total diff",
            ),
            _ => {}
        }

        // Флаг расхождения раздела рассчитывается строго от ДОВЕРЕННОГО trusted_sec_reported!
        match abs_diff_checked(trusted_sec_reported, expected_section) {
            Some(diff) => {
                let sec_has_diff = diff > cfg.section_tolerance;
                if sec_has_diff != sec.source_discrepancy {
                    diags.push(ValidationDiagnostic {
                        rule: "section_source_discrepancy_flag_mismatch".into(),
                        json_pointer: format!("{sec_ptr}/source_discrepancy"),
                        source_ref: Some(sec.source_ref.clone()),
                        expected: Some(sec_has_diff.to_string()),
                        actual: Some(sec.source_discrepancy.to_string()),
                        message: "Флаг source_discrepancy раздела не совпадает с дельтой".into(),
                    });
                }
            }
            None => push_overflow(
                &mut diags,
                format!("{sec_ptr}/source_discrepancy"),
                Some(sec.source_ref.clone()),
                "section disc diff",
            ),
        }

        match independent_grand_subtotal.checked_add(expected_section) {
            Some(sum) => independent_grand_subtotal = sum,
            None => push_overflow(
                &mut diags,
                "/summary/recalculated_subtotal".into(),
                None,
                "grand subtotal",
            ),
        }
    }

    // Проверка полноты И разделов, И строк!
    for missing_sec in source.expected_sections.keys() {
        if !seen_section_refs.contains(missing_sec) {
            diags.push(ValidationDiagnostic {
                rule: "missing_source_section".into(),
                json_pointer: "/sections".into(),
                source_ref: Some(missing_sec.clone()),
                expected: Some(missing_sec.clone()),
                actual: Some("omitted".into()),
                message: format!("Раздел исходной сметы {missing_sec} пропущен в ответе модели"),
            });
        }
    }
    for (missing_ref, expected_line) in &source.expected_lines {
        if !seen_line_refs.contains(missing_ref) {
            diags.push(ValidationDiagnostic {
                rule: "missing_source_line".into(),
                json_pointer: section_locations
                    .get(expected_line.section_id.as_str())
                    .map_or_else(|| "/sections".into(), |i| format!("/sections/{i}/lines")),
                source_ref: Some(missing_ref.clone()),
                expected: Some(missing_ref.clone()),
                actual: Some("omitted".into()),
                message: format!("Позиция исходной сметы {missing_ref} пропущена в ответе модели"),
            });
        }
    }

    let expected_subtotal = round_money(independent_grand_subtotal, cfg.rounding_scale);
    let Some(expected_vat_raw) = expected_subtotal.checked_mul(cfg.vat_rate) else {
        push_overflow(&mut diags, "/summary/recalculated_vat".into(), None, "vat");
        return Err(diags);
    };
    let expected_vat = round_money(expected_vat_raw, cfg.rounding_scale);
    let Some(expected_grand_raw) = expected_subtotal.checked_add(expected_vat) else {
        push_overflow(
            &mut diags,
            "/summary/recalculated_grand_total".into(),
            None,
            "grand_total",
        );
        return Err(diags);
    };
    let expected_grand = round_money(expected_grand_raw, cfg.rounding_scale);

    let Some(expected_doc_grand) = source.expected_document_grand_total else {
        diags.push(ValidationDiagnostic {
            rule: "missing_source_grand_total".into(),
            json_pointer: "/summary/document_reported_grand_total".into(),
            source_ref: None,
            expected: Some("non-null expected_document_grand_total in source_index.json".into()),
            actual: Some("null".into()),
            message:
                "Отсутствует доверенный итог документа в source_index.json — сверка невозможна"
                    .into(),
        });
        return Err(diags);
    };

    if output.summary.document_reported_grand_total != expected_doc_grand {
        diags.push(ValidationDiagnostic {
            rule: "source_grand_total_mismatch".into(),
            json_pointer: "/summary/document_reported_grand_total".into(),
            source_ref: None,
            expected: Some(expected_doc_grand.to_string()),
            actual: Some(output.summary.document_reported_grand_total.to_string()),
            message: "Итог исходного документа изменён относительно source_index".into(),
        });
    }

    for (ptr, actual_v, exp_v, rule, msg) in [
        (
            "/summary/recalculated_subtotal",
            output.summary.recalculated_subtotal,
            expected_subtotal,
            "grand_subtotal_mismatch",
            "Промежуточный итог сметы не равен сумме разделов",
        ),
        (
            "/summary/recalculated_vat",
            output.summary.recalculated_vat,
            expected_vat,
            "vat_mismatch",
            "НДС не соответствует subtotal * vat_rate",
        ),
        (
            "/summary/recalculated_grand_total",
            output.summary.recalculated_grand_total,
            expected_grand,
            "grand_total_mismatch",
            "Итоговая сумма сметы не равна subtotal + НДС",
        ),
    ] {
        match abs_diff_checked(actual_v, exp_v) {
            Some(d) if d > cfg.section_tolerance => diags.push(ValidationDiagnostic {
                rule: rule.into(),
                json_pointer: ptr.into(),
                source_ref: None,
                expected: Some(exp_v.to_string()),
                actual: Some(actual_v.to_string()),
                message: msg.into(),
            }),
            None => push_overflow(&mut diags, ptr.into(), None, rule),
            _ => {}
        }
    }

    match abs_diff_checked(expected_doc_grand, expected_grand) {
        Some(diff) => {
            let grand_has_diff = diff > cfg.section_tolerance;
            if grand_has_diff != output.summary.source_discrepancy {
                diags.push(ValidationDiagnostic {
                    rule: "summary_source_discrepancy_flag_mismatch".into(),
                    json_pointer: "/summary/source_discrepancy".into(),
                    source_ref: None,
                    expected: Some(grand_has_diff.to_string()),
                    actual: Some(output.summary.source_discrepancy.to_string()),
                    message: "Флаг source_discrepancy сводки противоречит дельте итога".into(),
                });
            }
        }
        None => push_overflow(
            &mut diags,
            "/summary/source_discrepancy".into(),
            None,
            "summary disc diff",
        ),
    }

    if diags.is_empty() { Ok(()) } else { Err(diags) }
}

pub struct SmetaValidator {
    source: EstimateSourceIndex,
    methodology: MethodologyConfig,
    schema: jsonschema::Validator,
}

impl SmetaValidator {
    pub fn new(source: EstimateSourceIndex, methodology: MethodologyConfig) -> Result<Self> {
        if source.expected_document_grand_total.is_none() {
            return Err(IngestError::invalid("missing source document grand total"));
        }
        if methodology.rounding_scale > Decimal::MAX_SCALE
            || methodology.line_tolerance < Decimal::ZERO
            || methodology.section_tolerance < Decimal::ZERO
            || methodology.vat_rate < Decimal::ZERO
        {
            return Err(IngestError::invalid("invalid estimate methodology"));
        }
        let mut section_ids = HashSet::new();
        if source
            .expected_sections
            .values()
            .any(|section| !section_ids.insert(section.section_id.as_str()))
        {
            return Err(IngestError::invalid(
                "ambiguous section IDs in source index",
            ));
        }
        let line_sections: HashSet<_> = source
            .expected_lines
            .values()
            .map(|line| line.section_id.as_str())
            .collect();
        if section_ids.is_empty() || section_ids != line_sections {
            return Err(IngestError::invalid(
                "incomplete section coverage in source index",
            ));
        }
        let schema = serde_json::from_str(include_str!(
            "../../../config/schemas/smeta_audit_result.v1.schema.json"
        ))?;
        let schema = jsonschema::validator_for(&schema)
            .map_err(|error| IngestError::invalid(error.to_string()))?;
        Ok(Self {
            source,
            methodology,
            schema,
        })
    }
}

fn invalid_response(rule: &str, pointer: String, message: String) -> ValidationDiagnostic {
    ValidationDiagnostic {
        rule: rule.into(),
        json_pointer: pointer,
        source_ref: None,
        expected: Some("smeta_audit_result.v1".into()),
        actual: Some("invalid response".into()),
        message,
    }
}

impl ResponseValidator for SmetaValidator {
    fn validate(&self, raw_json: &str) -> std::result::Result<(), Vec<ValidationDiagnostic>> {
        let value: Value = serde_json::from_str(raw_json).map_err(|error| {
            vec![invalid_response(
                "invalid_json",
                String::new(),
                error.to_string(),
            )]
        })?;
        let diagnostics: Vec<_> = self
            .schema
            .iter_errors(&value)
            .map(|error| {
                let mut pointer = error.instance_path.to_string();
                if let jsonschema::error::ValidationErrorKind::Required { property } = &error.kind
                    && let Some(property) = property.as_str()
                {
                    pointer.push('/');
                    pointer.push_str(&property.replace('~', "~0").replace('/', "~1"));
                }
                if pointer == "/sections"
                    && value["sections"].as_array().is_some_and(Vec::is_empty)
                    && (!self.source.expected_lines.is_empty()
                        || !self.source.expected_sections.is_empty())
                {
                    return invalid_response(
                        "empty_sections_for_non_empty_source",
                        pointer,
                        "В ответе пропущены все разделы исходной сметы".into(),
                    );
                }
                invalid_response("schema_validation", pointer, error.to_string())
            })
            .collect();
        if !diagnostics.is_empty() {
            return Err(diagnostics);
        }
        let output = serde_json::from_value(value).map_err(|error| {
            vec![invalid_response(
                "invalid_smeta_result",
                String::new(),
                error.to_string(),
            )]
        })?;
        validate_smeta_against_source(&output, &self.source, &self.methodology)
    }
}
