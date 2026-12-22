use agenthub_doc_kit::{OutputFormat, pdf};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};
type TestResult = Result<(), Box<dyn std::error::Error>>;

fn tool(path: &Path, name: &str, script: &str) -> std::io::Result<()> {
    let file = path.join(name);
    fs::write(&file, format!("#!/bin/sh\necho $$ >> pids\n{script}\n"))?;
    fs::set_permissions(file, fs::Permissions::from_mode(0o755))
}

#[test]
fn bounded_tools_and_no_partial_success() -> TestResult {
    let ok = "echo 'Pages: 2'";
    let hung = "trap '' TERM; exec /bin/sleep 30";
    let orphan = "/bin/sleep 30 & echo $! >>pids; exit 0";
    for (info, text, reason) in [
        ("", "", "poppler-utils"),
        (hung, "", "pdf_timeout"),
        (ok, hung, "pdf_timeout"),
        (ok, orphan, "pdf_timeout"),
        (
            "/bin/sleep .4; echo 'Pages: 2'",
            "/bin/sleep .4; echo partial",
            "pdf_timeout",
        ),
        (
            ok,
            "echo partial; echo secret >&2; exit 7",
            "pdf_nonzero_exit",
        ),
        (
            "echo 'Pages: 1'; exit 2",
            "echo partial",
            "pdf_nonzero_exit",
        ),
        (
            ok,
            "while :; do echo partial; echo secret >&2; done",
            "pdf_output_limit",
        ),
        ("/usr/bin/head -c 1100000 /dev/zero", "", "pdf_output_limit"),
    ] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        fs::write(root.join("test.pdf"), b"%PDF-1.4")?;
        if !info.is_empty() {
            tool(root, "pdfinfo", info)?;
        }
        if !text.is_empty() {
            tool(root, "pdftotext", text)?;
        }
        let start = Instant::now();
        let out = Command::new(env!("CARGO_BIN_EXE_agenthub-doc-kit"))
            .env("PATH", root)
            .env("DOC_KIT_PDF_TIMEOUT_MS", "900")
            .current_dir(root)
            .args(["inspect", "test.pdf"])
            .output()?;
        assert!(start.elapsed() < Duration::from_secs(3));
        assert!(!out.status.success() && out.stdout.is_empty());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(reason), "{reason}: {err}");
        assert!(!err.contains("secret"));
        if !info.is_empty() {
            for pid in fs::read_to_string(root.join("pids"))?.lines() {
                assert!(!Path::new("/proc").join(pid).exists(), "live pid {pid}");
            }
        }
    }
    Ok(())
}

#[test]
fn real_pdf_text_and_range() -> TestResult {
    use std::fmt::Write;
    let mut doc = String::from("%PDF-1.4\n");
    let mut offsets = vec![];
    for object in [
        "<< /Type /Catalog /Pages 2 0 R >>".into(),
        "<< /Type /Pages /Kids [3 0 R 4 0 R] /Count 2 /MediaBox [0 0 300 300] /Resources << /Font << /F 5 0 R >> >> >>".into(),
        "<< /Type /Page /Parent 2 0 R /Contents 6 0 R >>".into(),
        "<< /Type /Page /Parent 2 0 R /Contents 7 0 R >>".into(),
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".into(),
        stream("first"),stream("second")
    ]{
        offsets.push(doc.len());
        writeln!(doc,"{} 0 obj\n{object}\nendobj",offsets.len())?;
    }
    let xref = doc.len();
    doc.push_str("xref\n0 8\n0000000000 65535 f \n");
    for offset in offsets {
        writeln!(doc, "{offset:010} 00000 n ")?;
    }
    writeln!(
        doc,
        "trailer\n<< /Size 8 /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF"
    )?;
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("two.pdf");
    fs::write(&file, doc)?;
    assert_eq!(pdf::summarize_pdf(&file)?.page_count, 2);
    let result = pdf::extract_pdf(&file, Some((2, 2)), OutputFormat::Tsv)?;
    assert!(result.contains("page:2:line:1\tsecond") && !result.contains("first"));
    assert!(pdf::summarize_range(&file, Some((1, 3)), &pdf::PdfBudget::default()).is_err());
    Ok(())
}

fn stream(word: &str) -> String {
    let data = format!("BT /F 12 Tf 10 100 Td ({word}) Tj ET\n");
    format!("<< /Length {} >>\nstream\n{data}endstream", data.len())
}
