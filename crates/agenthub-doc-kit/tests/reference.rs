use std::{fs, path::Path, process::Command};

use agenthub_doc_kit::{DocKitError, inspect, reference::build_reference_bundle};

type TestResult = Result<(), Box<dyn std::error::Error>>;

// Generate real Poppler and Calamine inputs without checked-in document data
// or a second set of Rust spreadsheet and PDF dependencies.
fn fixture(path: &Path, mode: &str, count: usize) -> TestResult {
    let status = Command::new("python3")
        .arg("-c")
        .arg(r#"
import sys, zipfile
path, mode, n = sys.argv[1:]
n = int(n)
if path.endswith('.pdf'):
    pages = {
        'short': ['A' * n],
        'blank': ['A' * n, ''],
        'pair': ['FIRST' * 20, 'SECOND' * 20],
        'mixed': [''] * 10 + ['LAST' * 25],
    }[mode]
    objects = ['<< /Type /Catalog /Pages 2 0 R >>',
        f"<< /Type /Pages /Count {len(pages)} /Kids [" +
        ' '.join(f'{4+i*2} 0 R' for i in range(len(pages))) + '] >>',
        '<< /Type /Font /Subtype /Type1 /BaseFont /Courier >>']
    for i, text in enumerate(pages):
        content = f'BT /F1 8 Tf 10 100 Td ({text}) Tj ET\n'
        objects.extend(['<< /Type /Page /Parent 2 0 R /MediaBox [0 0 1000 300] ' +
            f'/Resources << /Font << /F1 3 0 R >> >> /Contents {5+2*i} 0 R >>',
            f'<< /Length {len(content)} >>\nstream\n{content}endstream'])
    pdf = '%PDF-1.4\n'
    offsets = []
    for i, obj in enumerate(objects,1):
        offsets.append(len(pdf))
        pdf += f'{i} 0 obj\n{obj}\nendobj\n'
    start = len(pdf)
    pdf += f'xref\n0 {len(objects)+1}\n0000000000 65535 f \n'
    pdf += ''.join(f'{off:010} 00000 n \n' for off in offsets)
    pdf += f'trailer\n<< /Size {len(objects)+1} /Root 1 0 R >>\nstartxref\n{start}\n%%EOF\n'
    with open(path,'wb') as f:
        f.write(pdf.encode())
    sys.exit(0)

def row(i, text):
    return f'<row r="{i}"><c r="A{i}" t="inlineStr"><is><t>{text}</t></is></c></row>'
if mode == 'numeric':
    rows = ''.join(f'<row r="{i}"><c r="B{i}"><v>{v}</v></c><c r="F{i}"><v>10.045</v></c></row>'
        for i,v in enumerate(['0.0000004', '0.12345678', '1.9999998'],1))
else:
    text = 'я'*1024 if mode == 'big' else 'VISIBLE'
    rows = ''.join(row(i, 'LAST_ROW' if i == 20001 else text) for i in range(1,n+1))
sheets = [('Main','visible',rows)]
if mode == 'hidden':
    sheets.extend([('Настройки','visible',row(1,'SERVICE_DATA')),('Ref','hidden',row(1,'HIDDEN_DATA'))])
if mode == 'second':
    sheets.append(('Next','visible',row(1,'NEXT_DATA')))
ns = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
rel = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
pkg = 'http://schemas.openxmlformats.org/package/2006/relationships'
with zipfile.ZipFile(path, 'w', compression=zipfile.ZIP_DEFLATED) as z:
    names, links = '', ''
    for i,(name,vis,rows) in enumerate(sheets,1):
        names += f'<sheet name="{name}" sheetId="{i}" state="{vis}" r:id="rId{i}"/>'
        links += f'<Relationship Id="rId{i}" Type="{rel}/worksheet" Target="worksheets/sheet{i}.xml"/>'
        z.writestr(f'xl/worksheets/sheet{i}.xml', f'<worksheet xmlns="{ns}"><sheetData>{rows}</sheetData></worksheet>')
    z.writestr('xl/workbook.xml', f'<workbook xmlns="{ns}" xmlns:r="{rel}"><sheets>{names}</sheets></workbook>')
    z.writestr('xl/_rels/workbook.xml.rels', f'<Relationships xmlns="{pkg}">{links}</Relationships>')
    z.writestr('_rels/.rels', f'<Relationships xmlns="{pkg}"><Relationship Id="rId1" Type="{rel}/officeDocument" Target="xl/workbook.xml"/></Relationships>')
    z.writestr('[Content_Types].xml', '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/></Types>')
"#)
        .arg(path).arg(mode).arg(count.to_string()).status()?;
    assert!(status.success());
    Ok(())
}

#[test]
fn scan_threshold_ignores_only_the_trailing_form_feed() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("short.pdf");
    for n in [79, 80, 100] {
        fixture(&file, "short", n)?;
        let summary = inspect::inspect_file(&file, &[])?
            .pdf
            .ok_or("no PDF summary")?;
        assert_eq!(summary.total_text_chars, n);
        assert_eq!(summary.chars_per_page, n as f64);
        assert_eq!(summary.is_likely_scan, n < 80);
        let reference = build_reference_bundle(&file, 65536, None, &[], 20000)?;
        assert!(reference.contains("page:1:line:1"));
        assert_eq!(reference.contains("# OCR_PAGES 1"), n < 80);
    }
    fixture(&file, "blank", 100)?;
    let summary = inspect::inspect_file(&file, &[])?
        .pdf
        .ok_or("no PDF summary")?;
    assert_eq!(summary.chars_per_page, 50.0);
    let reference = build_reference_bundle(&file, 65536, None, &[], 20000)?;
    assert!(reference.contains("# OCR_PAGES 2\n"));
    Ok(())
}

#[test]
fn entire_reference_obeys_page_range_and_is_stable_across_temp_paths() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("long.pdf");
    let other = dir.path().join("different.pdf");
    fixture(&file, "pair", 0)?;
    fs::copy(&file, &other)?;
    let second = build_reference_bundle(&file, 65536, Some((2, 2)), &[], 20000)?;
    assert!(!second.contains("FIRST"));
    assert!(second.contains("page:2:line:1\tSECOND"));
    assert_eq!(
        second,
        build_reference_bundle(&other, 65536, Some((2, 2)), &[], 20000)?
    );
    fixture(&file, "mixed", 0)?;
    let last = build_reference_bundle(&file, 65536, Some((11, 11)), &[], 20000)?;
    assert!(last.contains("page:11:line:1\tLAST"));
    assert!(!last.contains("MISSING_OR_SCAN"));
    assert!(build_reference_bundle(&file, 65536, Some((11, 12)), &[], 20000).is_err());
    Ok(())
}

#[test]
fn workbook_samples_and_dump_share_visibility_and_exclusions() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("sheets.xlsx");
    fixture(&file, "hidden", 1)?;
    let reference = build_reference_bundle(&file, 65536, None, &["настройки".into()], 20000)?;
    assert!(reference.contains("sheet:Main:row:1\tVISIBLE"));
    assert!(!reference.contains("HIDDEN_DATA"));
    assert!(!reference.contains("SERVICE_DATA"));
    Ok(())
}

#[test]
fn byte_limit_includes_manifest_and_only_whole_utf8_rows() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("big.xlsx");
    fixture(&file, "big", 40)?;
    let reference = build_reference_bundle(&file, 65536, None, &[], 20000)?;
    assert!(reference.len() <= 65536);
    assert!(reference.contains("TRUNCATED_AT_BYTE_LIMIT"));
    assert!(reference.contains("sheet:Main:row:1\t"));
    for line in reference.lines().filter(|l| l.starts_with("sheet:")) {
        assert!(line.ends_with(&"я".repeat(1024)));
    }
    assert!(matches!(
        build_reference_bundle(&file, 8, None, &[], 20000),
        Err(DocKitError::LimitExceeded(_))
    ));
    Ok(())
}

#[test]
fn row_limit_signals_only_actual_omissions_including_later_sheets() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("tall.xlsx");
    for n in [19999, 20000, 20001] {
        fixture(&file, "tall", n)?;
        let reference = build_reference_bundle(&file, 2 << 20, None, &[], 20000)?;
        assert_eq!(reference.contains("TRUNCATED_AT_ROW_LIMIT"), n > 20000);
        assert!(reference.contains(&format!("sheet:Main:row:{}\t", n.min(20000))));
        assert!(!reference.contains("LAST_ROW"));
    }
    fixture(&file, "second", 20000)?;
    let reference = build_reference_bundle(&file, 2 << 20, None, &[], 20000)?;
    assert!(reference.contains(r#""last":"sheet:Main:row:20000""#));
    assert!(reference.contains(r#""omitted_rows_in_sheets":["Next"]"#));
    Ok(())
}

#[test]
fn sparse_columns_keep_absolute_indices_and_decimal_precision() -> TestResult {
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("numeric.xlsx");
    fixture(&file, "numeric", 3)?;
    let reference = build_reference_bundle(&file, 65536, None, &[], 20000)?;
    assert!(reference.contains("column_numbers=2,6"));
    for number in ["0.0000004", "0.12345678", "1.9999998"] {
        assert!(reference.contains(&format!("\t{number}\t10.045\n")));
    }
    Ok(())
}
