use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    time::Duration,
};

use agenthub_core::{
    config::{CgroupMode, DoclingOcrConfig, SandboxConfig},
    validation::ResponseValidator,
};
use agenthub_ingest::{
    DetectedFormat, IngestError, IngestLimits,
    worker::{
        ArtifactKind, IngestFile, IngestSpec, IngestSupervisor, run_worker, validate_manifest,
        validator_from_snapshot,
    },
};
use agenthub_sandbox::{SnapshotPublisher, UploadRecord, UploadRegistry};
use chrono::Utc;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::support::{GGE, TestResult, WORKSHEET, methodology, output, xlsx};

pub fn setup(
    root: &Path,
    files: &[(&str, &[u8])],
    limits: IngestLimits,
) -> TestResult<(IngestSpec, UploadRegistry)> {
    let upload = root.join("uploads");
    fs::create_dir(&upload)?;
    fs::create_dir(root.join("staging"))?;
    fs::create_dir(root.join("snapshots"))?;
    let mut spec = IngestSpec {
        job_id: Uuid::new_v4(),
        created_at: Utc::now(),
        limits,
        pass_through: false,
        files: Vec::new(),
    };
    let mut registry = UploadRegistry::new();
    for (filename, bytes) in files {
        let file_id = Uuid::new_v4();
        fs::write(upload.join(format!("{file_id}.bin")), bytes)?;
        spec.files.push(IngestFile {
            file_id,
            original_filename: (*filename).into(),
        });
        registry.insert(
            file_id,
            UploadRecord {
                size_bytes: bytes.len() as u64,
                sha256: hex::encode(Sha256::digest(bytes)),
            },
        );
    }
    fs::write(upload.join("ingest_spec.json"), serde_json::to_vec(&spec)?)?;
    Ok((spec, registry))
}

#[tokio::test]
async fn worker_stages_manifest_and_publisher_checks_hashes_and_source_index() -> TestResult {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let workbook = xlsx(WORKSHEET)?;
    let (spec, registry) = setup(
        path,
        &[
            ("estimate.xml", GGE.as_bytes()),
            ("notes.xml", b"name;count\ncement;2"),
            ("invoice.pdf", &workbook),
        ],
        IngestLimits::default(),
    )?;
    let staging = path.join("staging");
    let manifest = run_worker(&path.join("uploads/ingest_spec.json"), &staging).await?;
    assert_eq!(
        manifest
            .files
            .iter()
            .map(|file| file.detected_format)
            .collect::<Vec<_>>(),
        [
            DetectedFormat::XmlGge,
            DetectedFormat::Csv,
            DetectedFormat::Xlsx
        ]
    );
    let bytes = fs::read(staging.join("manifest.json"))?;
    let mut forged: Value = serde_json::from_slice(&bytes)?;
    for candidate in [
        "/workspace/raw/../../AGENTS.md",
        "/workspace/raw/../valid.txt",
        "/workspace/raw/.hidden.txt",
    ] {
        forged["files"][0]["raw_path"] = json!(candidate);
        assert!(validate_manifest(&serde_json::to_vec(&forged)?).is_err());
    }
    forged = serde_json::from_slice(&bytes)?;
    forged["normalized_artifacts"][0]["path"] = json!("/workspace/normalized/../manifest.json");
    assert!(validate_manifest(&serde_json::to_vec(&forged)?).is_err());
    let raw_path = staging.join(format!("raw/{}.xml", spec.files[0].file_id));
    let publish = || {
        SnapshotPublisher::publish(
            &staging,
            &path.join("snapshots"),
            spec.job_id,
            &registry,
            &BTreeMap::new(),
        )
    };
    fs::write(&raw_path, vec![b'x'; GGE.len()])?;
    assert!(publish().is_err());
    fs::write(&raw_path, GGE)?;
    let art = manifest
        .normalized_artifacts
        .iter()
        .find(|a| a.kind == ArtifactKind::SourceIndex)
        .ok_or("missing source index")?;
    let art = staging.join(
        art.path
            .strip_prefix("/workspace/")
            .ok_or("invalid artifact path")?,
    );
    let index = fs::read(&art)?;
    fs::remove_file(&art)?;
    symlink(&raw_path, &art)?;
    assert!(publish().is_err());
    fs::remove_file(&art)?;
    fs::write(&art, index)?;
    fs::write(staging.join("normalized/AGENTS.md"), "unregistered")?;
    assert!(publish().is_err());
    fs::remove_file(staging.join("normalized/AGENTS.md"))?;
    let snapshot = publish()?;
    let validator =
        validator_from_snapshot(&snapshot, spec.files[0].file_id, methodology(), 1 << 20)?;
    assert!(validator.validate(&output().to_string()).is_ok());
    assert!(
        fs::metadata(snapshot.manifest_path)?
            .permissions()
            .readonly()
    );
    Ok(())
}

#[tokio::test]
async fn worker_rejects_path_traversal_before_staging_any_upload() -> TestResult {
    for filename in [
        "../../AGENTS.md",
        "..\\..\\AGENTS.md",
        "/AGENTS.md",
        "C:AGENTS.md",
    ] {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        setup(
            root,
            &[("safe.txt", b"safe"), (filename, GGE.as_bytes())],
            IngestLimits::default(),
        )?;
        let staging = root.join("staging");
        assert!(matches!(
            run_worker(&root.join("uploads/ingest_spec.json"), &staging).await,
            Err(IngestError::Invalid(message)) if message == "unsafe original filename"
        ));
        assert!(fs::read_dir(staging)?.next().is_none());
        assert!(fs::read_dir(root.join("snapshots"))?.next().is_none());
    }
    Ok(())
}

fn sandbox(root: PathBuf, mode: CgroupMode, bwrap_bin: PathBuf) -> SandboxConfig {
    SandboxConfig {
        bwrap_bin,
        cgroup_mode: mode,
        cgroup_root: root,
        ingest_memory_max_bytes: 64 << 20,
        ingest_pids_max: 8,
        attempt_memory_max_bytes: 64 << 20,
        attempt_pids_max: 8,
        scratch_tmpfs_bytes: 1 << 20,
        max_result_artifact_bytes: 1 << 20,
    }
}

const OCR_DISABLED: DoclingOcrConfig = DoclingOcrConfig {
    enabled: false,
    base_url: String::new(),
    timeout_secs: 1,
};

#[tokio::test]
async fn only_fallback_mode_runs_worker_without_a_delegated_cgroup() -> TestResult {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let (spec, registry) = setup(path, &[("safe.txt", b"safe")], IngestLimits::default())?;
    for mode in [CgroupMode::StrictV2, CgroupMode::FallbackProcessGroup] {
        let config = sandbox(path.into(), mode, "/bin/false".into());
        let supervisor = IngestSupervisor {
            sandbox: &config,
            server_bin: &std::env::current_exe()?,
            worker_timeout: Duration::from_secs(10),
            ocr: &OCR_DISABLED,
        };
        let error = supervisor
            .run(
                &path.join("uploads"),
                &path.join("staging"),
                &path.join("snapshots"),
                spec.job_id,
                &registry,
                &BTreeMap::new(),
            )
            .await
            .err()
            .ok_or("unexpected snapshot from the test worker")?;
        let expected = match mode {
            CgroupMode::StrictV2 => "expected delegated cgroup v2",
            CgroupMode::FallbackProcessGroup => "ingest worker failed (exit status: 1)",
        };
        assert_eq!(error.to_string(), expected, "{mode:?}");
    }
    assert!(fs::read_dir(path.join("staging"))?.next().is_none());
    Ok(())
}

#[tokio::test]
async fn cancelling_supervisor_terminates_worker_tree_and_removes_leaf() -> TestResult {
    let Some(cgroup_root) = std::env::var_os("AGENTHUB_TEST_CGROUP_ROOT").map(PathBuf::from) else {
        eprintln!("cgroup test skipped: AGENTHUB_TEST_CGROUP_ROOT needs a delegated cgroup v2");
        return Ok(());
    };
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let (spec, registry) = setup(path, &[("safe.txt", b"safe")], IngestLimits::default())?;
    let bwrap = path.join("test-bwrap");
    let ready = path.join("ready");
    fs::write(
        &bwrap,
        format!(
            "#!/bin/sh\nsleep 30 &\nprintf '%s\\n' \"$!\" > '{}'\nwait\n",
            ready.display()
        ),
    )?;
    fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;
    let config = sandbox(cgroup_root.clone(), CgroupMode::StrictV2, bwrap);
    let own_paths = path.to_owned();
    let supervisor = tokio::spawn(async move {
        IngestSupervisor {
            sandbox: &config,
            server_bin: &std::env::current_exe()?,
            worker_timeout: Duration::from_secs(20),
            ocr: &OCR_DISABLED,
        }
        .run(
            &own_paths.join("uploads"),
            &own_paths.join("staging"),
            &own_paths.join("snapshots"),
            spec.job_id,
            &registry,
            &BTreeMap::new(),
        )
        .await
    });
    let pid = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(value) = fs::read_to_string(&ready)
                && let Ok(pid) = value.trim().parse::<u32>()
            {
                break pid;
            }
            if supervisor.is_finished() {
                return 0;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert_ne!(pid, 0, "supervisor exited before spawning the worker tree");
    let leaf_name = fs::read_to_string(format!("/proc/{pid}/cgroup"))?;
    let leaf_name = leaf_name
        .trim()
        .rsplit('/')
        .next()
        .ok_or("missing worker leaf")?;
    assert!(leaf_name.starts_with("ingest-"));
    let leaf = cgroup_root.join(leaf_name);
    assert_eq!(fs::read_to_string(leaf.join("pids.max"))?.trim(), "8");
    assert_eq!(
        fs::read_to_string(leaf.join("cpu.max"))?.trim(),
        "200000 100000"
    );
    assert_eq!(
        fs::read_to_string(leaf.join("memory.max"))?.trim(),
        "67108864"
    );
    supervisor.abort();
    assert!(matches!(supervisor.await, Err(error) if error.is_cancelled()));
    tokio::time::timeout(Duration::from_secs(6), async {
        while leaf.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(fs::read_dir(path.join("snapshots"))?.next().is_none());
    Ok(())
}

#[tokio::test]
async fn worker_refuses_symlink_inputs_and_over_limit_uploads() -> TestResult {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let (spec, _) = setup(
        path,
        &[("real", b"abc")],
        IngestLimits {
            max_total_upload_bytes: 2,
            ..Default::default()
        },
    )?;
    let staging = path.join("staging");
    let spec_path = path.join("uploads/ingest_spec.json");
    assert!(run_worker(&spec_path, &staging).await.is_err());
    assert!(!staging.join("manifest.json").exists());
    let raw = path.join(format!("uploads/{}.bin", spec.files[0].file_id));
    fs::rename(&raw, path.join("elsewhere"))?;
    symlink(path.join("elsewhere"), raw)?;
    let second = path.join("second");
    fs::create_dir(&second)?;
    assert!(run_worker(&spec_path, &second).await.is_err());
    assert!(!second.join("manifest.json").exists());
    let symlink_spec = path.join("uploads/spec-link.json");
    symlink(&spec_path, &symlink_spec)?;
    assert!(run_worker(&symlink_spec, &second).await.is_err());
    Ok(())
}

#[tokio::test]
async fn pass_through_preserves_normalized_txt_md_json_pdf_with_bounds() -> TestResult {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let txt = b"<p>Hello, normalized text; untouched</p>";
    let md = "# Title\n\n<details>Normalized markdown, with commas</details>\n".as_bytes();
    let json_doc = br#"{"estimate": {"total": "1200.00"}, "items": [1, 2]}"#;
    let pdf_doc = b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n";

    let (mut spec, registry) = setup(
        root,
        &[
            ("notes.txt", txt),
            ("report.md", md),
            ("normalized.json", json_doc),
            ("scan.pdf", pdf_doc),
        ],
        IngestLimits::default(),
    )?;
    spec.pass_through = true;
    fs::write(
        root.join("uploads/ingest_spec.json"),
        serde_json::to_vec(&spec)?,
    )?;

    let staging = root.join("staging");
    let manifest = run_worker(&root.join("uploads/ingest_spec.json"), &staging).await?;
    assert_eq!(
        manifest
            .files
            .iter()
            .map(|f| f.detected_format)
            .collect::<Vec<_>>(),
        [
            DetectedFormat::Txt,
            DetectedFormat::Md,
            DetectedFormat::Json,
            DetectedFormat::Pdf,
        ]
    );
    assert!(manifest.normalized_artifacts.is_empty());
    assert!(manifest.files.iter().all(|f| f.pass_through));

    for (file, expected_bytes) in
        manifest
            .files
            .iter()
            .zip([txt.as_slice(), md, json_doc.as_slice(), pdf_doc.as_slice()])
    {
        let rel = file
            .raw_path
            .strip_prefix("/workspace/")
            .ok_or("invalid raw_path")?;
        assert_eq!(fs::read(staging.join(rel))?, expected_bytes);
    }

    let snapshot = SnapshotPublisher::publish(
        &staging,
        &root.join("snapshots"),
        spec.job_id,
        &registry,
        &BTreeMap::new(),
    )?;
    assert!(snapshot.manifest_path.exists());

    // Sanity bounds in pass_through mode must reject bad magic, invalid UTF-8, and invalid JSON
    for (filename, bad_bytes) in [
        ("bad.pdf", b"not-a-pdf".as_slice()),
        ("bad.md", &[0xff, 0xfe, 0x00]),
        ("bad.txt", b"hello\x00world"),
        ("bad.json", b"{not valid json"),
    ] {
        let bad_dir = tempfile::tempdir()?;
        let bad_root = bad_dir.path();
        let (mut bad_spec, _) = setup(bad_root, &[(filename, bad_bytes)], IngestLimits::default())?;
        bad_spec.pass_through = true;
        let bad_spec_path = bad_root.join("uploads/ingest_spec.json");
        fs::write(&bad_spec_path, serde_json::to_vec(&bad_spec)?)?;
        assert!(
            run_worker(&bad_spec_path, &bad_root.join("staging"))
                .await
                .is_err(),
            "{filename} should be rejected"
        );
    }

    // Disguised binary magic signatures renamed to .txt/.md/.json MUST be rejected even if valid UTF-8
    for (filename, disguised) in [
        (
            "disguised.txt",
            b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n".as_slice(),
        ),
        (
            "disguised.md",
            b"%PDF-1.4\n1 0 obj\n<<>>\nendobj\n%%EOF\n".as_slice(),
        ),
        (
            "bom_disguised.md",
            b"\xef\xbb\xbf %PDF-1.4\n%%EOF\n".as_slice(),
        ),
        ("zip_as_txt.txt", b"PK\x03\x04plain-ascii-zip".as_slice()),
        ("rar_as_md.md", b"Rar!ascii-rar".as_slice()),
        (
            "ole_as_txt.txt",
            b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1".as_slice(),
        ),
    ] {
        let bad_dir = tempfile::tempdir()?;
        let bad_root = bad_dir.path();
        let (mut bad_spec, _) = setup(bad_root, &[(filename, disguised)], IngestLimits::default())?;
        bad_spec.pass_through = true;
        let bad_spec_path = bad_root.join("uploads/ingest_spec.json");
        fs::write(&bad_spec_path, serde_json::to_vec(&bad_spec)?)?;
        assert!(
            run_worker(&bad_spec_path, &bad_root.join("staging"))
                .await
                .is_err(),
            "{filename} with binary magic should be rejected"
        );
    }

    // Unrecognized extension PDF in pass_through mode falls back to normal PDF splitting (file_pass_through=false)
    let split_pdf_bytes = {
        use std::fmt::Write;
        let objects = [
            "<</Type /Catalog /Pages 2 0 R>>",
            "<</Type /Pages /Count 1 /Kids [3 0 R]>>",
            "<</Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources <<>>>>",
        ];
        let mut pdf = "%PDF-1.4\n".to_owned();
        let mut offsets = String::new();
        for (i, object) in objects.iter().enumerate() {
            writeln!(offsets, "{:010} 00000 n ", pdf.len())?;
            writeln!(pdf, "{} 0 obj\n{object}\nendobj", i + 1)?;
        }
        let start = pdf.len();
        write!(
            pdf,
            "xref\n0 4\n0000000000 65535 f \n{offsets}trailer\n<</Size 4 /Root 1 0 R>>\nstartxref\n{start}\n%%EOF\n"
        )?;
        pdf.into_bytes()
    };
    let fallback_dir = tempfile::tempdir()?;
    let fallback_root = fallback_dir.path();
    let (mut fallback_spec, _) = setup(
        fallback_root,
        &[("opaque.bin", &split_pdf_bytes)],
        IngestLimits::default(),
    )?;
    fallback_spec.pass_through = true;
    let fallback_spec_path = fallback_root.join("uploads/ingest_spec.json");
    fs::write(&fallback_spec_path, serde_json::to_vec(&fallback_spec)?)?;
    let fallback_manifest = run_worker(&fallback_spec_path, &fallback_root.join("staging")).await?;
    assert_eq!(
        fallback_manifest.files[0].detected_format,
        DetectedFormat::Pdf
    );
    assert!(!fallback_manifest.files[0].pass_through);
    assert!(
        fallback_manifest
            .normalized_artifacts
            .iter()
            .any(|artifact| artifact.kind == ArtifactKind::PdfPageRef),
        "unrecognized extension PDF must run normal PDF page splitting"
    );
    Ok(())
}
