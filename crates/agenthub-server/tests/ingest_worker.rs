use std::{fs, process::Command};

use agenthub_ingest::{
    IngestLimits,
    worker::{IngestFile, IngestSpec},
};
use chrono::Utc;
use uuid::Uuid;

#[test]
fn ingest_worker_keeps_document_contents_out_of_stderr() -> Result<(), Box<dyn std::error::Error>> {
    let canary = "PrivateDocumentText";
    let mut cases = vec![(format!("PK\x03\x04{canary}"), "ingest_invalid_input")];
    if cfg!(feature = "pack-document-analysis") {
        cases.push((
            format!("<Object><{canary}></Object>"),
            "ingest_invalid_input",
        ));
    }
    for (document, code) in cases {
        let tmp = tempfile::tempdir()?;
        let file_id = Uuid::new_v4();
        let spec = tmp.path().join("ingest_spec.json");
        let out = tmp.path().join("staging");
        fs::create_dir(&out)?;
        fs::write(tmp.path().join(format!("{file_id}.bin")), document)?;
        fs::write(
            &spec,
            serde_json::to_vec(&IngestSpec {
                job_id: Uuid::new_v4(),
                created_at: Utc::now(),
                limits: IngestLimits::default(),
                pass_through: false,
                zip_profiles: vec![],
                enabled_packs: vec!["document-analysis".into()],
                files: vec![IngestFile {
                    file_id,
                    original_filename: "document.xml".into(),
                    container_profile_id: None,
                }],
            })?,
        )?;
        let output = Command::new(env!("CARGO_BIN_EXE_agenthub-server"))
            .args(["ingest-worker", "--spec"])
            .arg(spec)
            .arg("--out")
            .arg(&out)
            .output()?;
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let stderr = String::from_utf8(output.stderr)?;
        assert!(stderr.contains(code), "{stderr}");
        assert!(!stderr.contains(canary), "{stderr}");
        assert!(!out.join("manifest.json").exists());
    }
    Ok(())
}
