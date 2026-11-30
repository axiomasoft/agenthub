use agenthub_core::validation::{ResponseValidator, ValidationDiagnostic};
use agenthub_ingest::{
    EstimateSourceIndex, IngestError, SmetaGuardrail, SmetaValidator, gge_xml::normalize_gge,
};
use embacle::{
    guardrail::Guardrail,
    types::{ChatRequest, ChatResponse},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use super::support::{GGE, LINE_REF, SECTION_REF, TestResult, methodology, output, validator};

fn source() -> TestResult<EstimateSourceIndex> {
    Ok(normalize_gge(GGE.as_bytes(), &Default::default())?.source_index)
}

#[test]
fn missing_document_total_is_rejected_during_validator_construction() -> TestResult {
    let mut incomplete = source()?;
    incomplete.expected_document_grand_total = None;
    assert!(matches!(
        SmetaValidator::new(incomplete.clone(), methodology()),
        Err(IngestError::Invalid(message)) if message.contains("source document grand total")
    ));
    incomplete.expected_document_grand_total = Some(Decimal::ZERO);
    assert!(SmetaValidator::new(incomplete.clone(), methodology()).is_ok());
    incomplete.expected_lines.clear();
    assert!(matches!(
        SmetaValidator::new(incomplete, methodology()),
        Err(IngestError::Invalid(message)) if message.contains("incomplete section coverage")
    ));
    Ok(())
}

fn diagnostic(
    validator: &impl ResponseValidator,
    value: &Value,
    rule: &str,
    pointer: &str,
) -> TestResult<ValidationDiagnostic> {
    let diagnostics = validator
        .validate(&value.to_string())
        .err()
        .ok_or("unexpectedly valid")?;
    diagnostics
        .into_iter()
        .find(|d| d.rule == rule && d.json_pointer == pointer)
        .ok_or_else(|| format!("no {rule} diagnostic at {pointer}").into())
}

#[test]
fn correct_estimate_and_real_discrepancies_pass() -> TestResult {
    assert!(
        validator(source()?)?
            .validate(&output().to_string())
            .is_ok()
    );
    let mut source = source()?;
    let section = source
        .expected_sections
        .get_mut(SECTION_REF)
        .ok_or("missing section")?;
    section.document_reported_section_total = Decimal::new(1199900, 2);
    source
        .expected_lines
        .get_mut(LINE_REF)
        .ok_or("missing line")?
        .document_reported_total = Decimal::new(1199900, 2);
    source.expected_document_grand_total = Some(Decimal::new(1439800, 2));
    let mut audit = output();
    let line = &mut audit["sections"][0]["lines"][0];
    line["document_reported_total"] = json!("11999.00");
    line["source_discrepancy"] = json!(true);
    line["discrepancy_delta"] = json!("-1.00");
    audit["sections"][0]["document_reported_section_total"] = json!("11999.00");
    audit["sections"][0]["source_discrepancy"] = json!(true);
    audit["summary"]["document_reported_grand_total"] = json!("14398.00");
    audit["summary"]["source_discrepancy"] = json!(true);
    let validator = validator(source)?;
    assert!(validator.validate(&audit.to_string()).is_ok());
    for (path, rule) in [
        (
            "/sections/0/lines/0/source_discrepancy",
            "source_discrepancy_flag_mismatch",
        ),
        (
            "/sections/0/source_discrepancy",
            "section_source_discrepancy_flag_mismatch",
        ),
        (
            "/summary/source_discrepancy",
            "summary_source_discrepancy_flag_mismatch",
        ),
    ] {
        let mut invalid = audit.clone();
        *invalid.pointer_mut(path).ok_or("invalid test path")? = json!(false);
        diagnostic(validator.as_ref(), &invalid, rule, path)?;
    }
    Ok(())
}

#[test]
fn response_schema_source_membership_and_arithmetic_diagnostics_point_to_fields() -> TestResult {
    let trusted = validator(source()?)?;
    let mut audit = output();
    audit["findings"] = json!([{"severity":"warning","category":"other","description":"Проверить расценку","source_ref":LINE_REF}]);
    assert!(trusted.validate(&audit.to_string()).is_ok());
    audit["findings"][0]["source_ref"] = json!("Invented!A1");
    diagnostic(
        trusted.as_ref(),
        &audit,
        "unknown_finding_source_ref",
        "/findings/0/source_ref",
    )?;
    for (path, value, rule) in [
        (
            "/sections",
            json!([]),
            "empty_sections_for_non_empty_source",
        ),
        (
            "/sections/0/lines/0/source_ref",
            json!("Invented!H15"),
            "unknown_line_source_ref",
        ),
        (
            "/sections/0/source_ref",
            json!("Invented!A10"),
            "unknown_section_source_ref",
        ),
        (
            "/sections/0/lines/0/recalculated_total",
            json!("99999.00"),
            "line_recalculation_error",
        ),
        (
            "/sections/0/lines/0/qty",
            json!("11"),
            "source_qty_mismatch",
        ),
        (
            "/sections/0/lines/0/unit_price",
            json!("1.12345678"),
            "schema_validation",
        ),
        ("/sections/0/lines/0/qty", json!(10), "schema_validation"),
        (
            "/summary/recalculated_subtotal",
            json!("11999.00"),
            "grand_subtotal_mismatch",
        ),
        (
            "/summary/document_reported_grand_total",
            json!("14399"),
            "source_grand_total_mismatch",
        ),
    ] {
        let mut audit = output();
        *audit.pointer_mut(path).ok_or("invalid test path")? = value;
        diagnostic(trusted.as_ref(), &audit, rule, path)?;
    }
    let mut omission = source()?;
    omission.expected_lines.insert(
        "missing!H16".into(),
        omission.expected_lines[LINE_REF].clone(),
    );
    let omitted = validator(omission)?;
    let missing = diagnostic(
        omitted.as_ref(),
        &output(),
        "missing_source_line",
        "/sections/0/lines",
    )?;
    assert_eq!(missing.source_ref.as_deref(), Some("missing!H16"));
    let mut duplicated = output();
    let line = duplicated["sections"][0]["lines"][0].clone();
    duplicated["sections"][0]["lines"]
        .as_array_mut()
        .ok_or("missing lines")?
        .push(line);
    diagnostic(
        trusted.as_ref(),
        &duplicated,
        "duplicate_source_ref",
        "/sections/0/lines/1/source_ref",
    )?;
    let section = duplicated["sections"][0].clone();
    duplicated["sections"]
        .as_array_mut()
        .ok_or("missing sections")?
        .push(section);
    diagnostic(
        trusted.as_ref(),
        &duplicated,
        "duplicate_section_source_ref",
        "/sections/1/source_ref",
    )?;
    Ok(())
}

#[test]
fn decimal_overflow_and_independent_totals_are_checked() -> TestResult {
    let mut source = source()?;
    let amount = Decimal::new(999_999_999_999_999, 0);
    let line = source
        .expected_lines
        .get_mut(LINE_REF)
        .ok_or("missing line")?;
    line.qty = amount;
    line.unit_price = amount;
    line.combined_coeff = amount;
    let mut audit = output();
    for name in ["qty", "unit_price", "combined_coeff"] {
        audit["sections"][0]["lines"][0][name] = json!(amount.to_string());
    }
    diagnostic(
        validator(source)?.as_ref(),
        &audit,
        "decimal_overflow",
        "/sections/0/lines/0/recalculated_total",
    )?;

    let mut source = self::source()?;
    let mut audit = output();
    let mut second = audit["sections"][0]["lines"][0].clone();
    second["source_ref"] = json!("second");
    audit["sections"][0]["lines"][0]["recalculated_total"] = json!("12000.01");
    second["recalculated_total"] = json!("12000.01");
    audit["sections"][0]["lines"]
        .as_array_mut()
        .ok_or("missing lines")?
        .push(second);
    source
        .expected_lines
        .insert("second".into(), source.expected_lines[LINE_REF].clone());
    let section = &mut audit["sections"][0];
    section["recalculated_section_total"] = json!("24000.02");
    diagnostic(
        validator(source)?.as_ref(),
        &audit,
        "section_total_mismatch",
        "/sections/0/recalculated_section_total",
    )?;
    Ok(())
}

#[test]
fn embacle_guardrail_delegates_to_validator() -> TestResult {
    let guardrail = SmetaGuardrail::new(validator(source()?)?);
    let request = ChatRequest::new(Vec::new());
    let response: ChatResponse = serde_json::from_value(json!({
        "content": output().to_string(), "model": "mock", "provider": "mock",
        "tool_calls": [], "finish_reason": "stop"
    }))?;
    assert!(guardrail.check_request(&request).is_ok());
    assert!(guardrail.check_response(&request, &response).is_ok());
    let response = ChatResponse {
        content: "{".into(),
        ..response
    };
    let err = guardrail
        .check_response(&request, &response)
        .err()
        .ok_or("invalid JSON passed")?;
    assert!(err.reason.contains("invalid_json"));
    Ok(())
}

#[test]
fn workbook_manual_override_passes_as_a_reported_source_discrepancy() -> TestResult {
    use super::support::{WORKSHEET, xlsx};
    use agenthub_ingest::xlsx_normalizer::normalize_workbook;

    let worksheet = WORKSHEET
        .replace("123456789012345.123456", "1000.00")
        .replace("123456789012346.12", "1001.00")
        .replace("123456789024346.12", "13001.00")
        .replace("148148146829215.34", "15601.20");
    let source = normalize_workbook(&xlsx(&worksheet)?, &Default::default())?.source_index;
    let mut audit = output();
    let section = &mut audit["sections"][0];
    section["source_ref"] = json!("Estimate!A3");
    section["document_reported_section_total"] = json!("13001.00");
    section["recalculated_section_total"] = json!("13000.00");
    section["source_discrepancy"] = json!(true);
    section["lines"][0]["source_ref"] = json!("Estimate!H4");
    let mut line = section["lines"][0].clone();
    line["source_ref"] = json!("Estimate!H5");
    line["position_no"] = json!("2");
    line["qty"] = json!("1");
    line["unit_price"] = json!("1000.00");
    line["document_reported_total"] = json!("1001.00");
    line["recalculated_total"] = json!("1000.00");
    line["source_discrepancy"] = json!(true);
    line["discrepancy_delta"] = json!("1.00");
    section["lines"]
        .as_array_mut()
        .ok_or("missing lines")?
        .push(line);
    audit["summary"] = json!({
        "recalculated_subtotal": "13000.00", "recalculated_vat": "2600.00",
        "recalculated_grand_total": "15600.00", "document_reported_grand_total": "15601.20",
        "source_discrepancy": true
    });
    assert!(validator(source)?.validate(&audit.to_string()).is_ok());
    Ok(())
}
