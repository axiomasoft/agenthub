use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use agenthub_core::config::{
    CgroupMode, SandboxConfig, ZipContainerProfile, ZipHandling, ZipProfileFormat,
};
use agenthub_ingest::{
    DetectedFormat, IngestError, IngestLimits, NormalizeCtx, NormalizedArtifact, Normalizer,
    NormalizerRegistry,
    worker::{
        ArtifactKind, IngestFile, IngestSpec, IngestSupervisor, run_worker, validate_manifest,
        verify_worker_manifest,
    },
};
use agenthub_sandbox::{SnapshotPublisher, UploadRecord, UploadRegistry};
use chrono::Utc;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zip::CompressionMethod;

use super::support::{TestResult, archive};

struct StubXmlNormalizer;
impl Normalizer for StubXmlNormalizer {
    fn id(&self) -> &'static str {
        "stub_xml"
    }
    fn formats(&self) -> &'static [DetectedFormat] {
        &[DetectedFormat::Xml]
    }
    fn normalize(
        &self,
        ctx: &NormalizeCtx<'_>,
    ) -> agenthub_ingest::Result<Vec<NormalizedArtifact>> {
        Ok(vec![ctx.write_json(
            ArtifactKind::XmlTree,
            "xml_tree.json",
            &json!({"ok": true}),
            None,
        )?])
    }
}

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
        zip_profiles: vec![],
        enabled_packs: vec![],
        files: Vec::new(),
    };
    let mut registry = UploadRegistry::new();
    for (filename, bytes) in files {
        let file_id = Uuid::new_v4();
        fs::write(upload.join(format!("{file_id}.bin")), bytes)?;
        spec.files.push(IngestFile {
            file_id,
            original_filename: (*filename).into(),
            container_profile_id: None,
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
async fn worker_stages_manifest_and_publisher_checks_hashes_and_artifacts() -> TestResult {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let xml = b"<Object/>";
    let (spec, registry) = setup(
        path,
        &[("doc.xml", xml), ("notes.csv", b"name;count\ncement;2")],
        IngestLimits::default(),
    )?;
    let mut normalizers = NormalizerRegistry::default();
    normalizers.register(Arc::new(StubXmlNormalizer))?;

    let staging = path.join("staging");
    let manifest = run_worker(
        &path.join("uploads/ingest_spec.json"),
        &staging,
        &normalizers,
    )
    .await?;
    assert_eq!(
        manifest
            .files
            .iter()
            .map(|file| file.detected_format)
            .collect::<Vec<_>>(),
        [DetectedFormat::Xml, DetectedFormat::Csv]
    );
    assert!(!manifest.files[0].pass_through);
    assert!(manifest.files[1].pass_through);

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
    fs::write(&raw_path, vec![b'x'; xml.len()])?;
    assert!(publish().is_err());
    fs::write(&raw_path, xml)?;
    let art = manifest
        .normalized_artifacts
        .iter()
        .find(|a| a.kind == ArtifactKind::XmlTree)
        .ok_or("missing xml_tree")?;
    let art_path = staging.join(
        art.path
            .strip_prefix("/workspace/")
            .ok_or("invalid artifact path")?,
    );
    let tree_bytes = fs::read(&art_path)?;
    fs::remove_file(&art_path)?;
    symlink(&raw_path, &art_path)?;
    assert!(publish().is_err());
    fs::remove_file(&art_path)?;
    fs::write(&art_path, tree_bytes)?;
    fs::write(staging.join("normalized/AGENTS.md"), "unregistered")?;
    assert!(publish().is_err());
    fs::remove_file(staging.join("normalized/AGENTS.md"))?;
    let snapshot = publish()?;
    assert!(
        fs::metadata(snapshot.manifest_path)?
            .permissions()
            .readonly()
    );
    Ok(())
}

#[tokio::test]
async fn disappeared_container_profile_returns_profile_unavailable() -> TestResult {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let container = archive(&[("payload.xml", b"<Doc/>")], CompressionMethod::Stored)?;
    let (mut spec, _) = setup(path, &[("doc.acme", &container)], IngestLimits::default())?;
    spec.files[0].container_profile_id = Some("acme_container".into());
    let spec_path = path.join("uploads/ingest_spec.json");
    fs::write(&spec_path, serde_json::to_vec(&spec)?)?;
    let err = run_worker(
        &spec_path,
        &path.join("staging"),
        &NormalizerRegistry::default(),
    )
    .await
    .err()
    .ok_or("missing profile must fail")?;
    assert!(matches!(err, IngestError::ProfileUnavailable(_)));

    spec.zip_profiles.push(ZipContainerProfile {
        id: "acme_container".into(),
        format: ZipProfileFormat::OpaqueContainer,
        required_entries: vec!["payload.xml".into()],
        skip_prefixes: vec![],
        max_compression_ratio: 100,
        allow_nested_archives_in_skipped: false,
        handling: ZipHandling::PassThrough,
    });
    fs::write(&spec_path, serde_json::to_vec(&spec)?)?;
    let manifest = run_worker(
        &spec_path,
        &path.join("staging"),
        &NormalizerRegistry::default(),
    )
    .await?;
    assert_eq!(
        manifest.files[0].detected_format,
        DetectedFormat::OpaqueContainer
    );
    assert_eq!(
        manifest.files[0].container_profile_id.as_deref(),
        Some("acme_container")
    );
    assert!(manifest.files[0].pass_through);
    assert!(manifest.files[0].raw_path.ends_with(".bin"));
    verify_worker_manifest(
        &manifest,
        &spec,
        &UploadRegistry::from([(
            spec.files[0].file_id,
            UploadRecord {
                size_bytes: container.len() as u64,
                sha256: hex::encode(Sha256::digest(&container)),
            },
        )]),
        &NormalizerRegistry::default(),
    )?;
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
            &[("safe.txt", b"safe"), (filename, b"<Object/>")],
            IngestLimits::default(),
        )?;
        let staging = root.join("staging");
        assert!(matches!(
            run_worker(
                &root.join("uploads/ingest_spec.json"),
                &staging,
                &NormalizerRegistry::default(),
            )
            .await,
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

#[tokio::test]
async fn only_fallback_mode_runs_worker_without_a_delegated_cgroup() -> TestResult {
    let temp = tempfile::tempdir()?;
    let path = temp.path();
    let (spec, registry) = setup(path, &[("safe.txt", b"safe")], IngestLimits::default())?;
    let normalizers = NormalizerRegistry::default();
    for mode in [CgroupMode::StrictV2, CgroupMode::FallbackProcessGroup] {
        let config = sandbox(path.into(), mode, "/bin/false".into());
        let supervisor = IngestSupervisor {
            sandbox: &config,
            server_bin: &std::env::current_exe()?,
            worker_timeout: Duration::from_secs(10),
            normalizers: &normalizers,
            hooks: &[],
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
        let normalizers = NormalizerRegistry::default();
        IngestSupervisor {
            sandbox: &config,
            server_bin: &std::env::current_exe()?,
            worker_timeout: Duration::from_secs(20),
            normalizers: &normalizers,
            hooks: &[],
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
    let normalizers = NormalizerRegistry::default();
    assert!(
        run_worker(&spec_path, &staging, &normalizers)
            .await
            .is_err()
    );
    assert!(!staging.join("manifest.json").exists());
    let raw = path.join(format!("uploads/{}.bin", spec.files[0].file_id));
    fs::rename(&raw, path.join("elsewhere"))?;
    symlink(path.join("elsewhere"), raw)?;
    let second = path.join("second");
    fs::create_dir(&second)?;
    assert!(run_worker(&spec_path, &second, &normalizers).await.is_err());
    assert!(!second.join("manifest.json").exists());
    let symlink_spec = path.join("uploads/spec-link.json");
    symlink(&spec_path, &symlink_spec)?;
    assert!(
        run_worker(&symlink_spec, &second, &normalizers)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn pass_through_preserves_normalized_txt_md_json_pdf_with_bounds() -> TestResult {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let txt = b"<p>Hello, normalized text; untouched</p>";
    let md = "# Title\n\n<details>Normalized markdown, with commas</details>\n".as_bytes();
    let json_doc = br#"{"summary": {"total": "1200.00"}, "items": [1, 2]}"#;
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
    let manifest = run_worker(
        &root.join("uploads/ingest_spec.json"),
        &staging,
        &NormalizerRegistry::default(),
    )
    .await?;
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

    let snapshot = SnapshotPublisher::publish(
        &staging,
        &root.join("snapshots"),
        spec.job_id,
        &registry,
        &BTreeMap::new(),
    )?;
    assert!(snapshot.manifest_path.exists());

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
            run_worker(
                &bad_spec_path,
                &bad_root.join("staging"),
                &NormalizerRegistry::default(),
            )
            .await
            .is_err(),
            "{filename} should be rejected"
        );
    }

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
            run_worker(
                &bad_spec_path,
                &bad_root.join("staging"),
                &NormalizerRegistry::default(),
            )
            .await
            .is_err(),
            "{filename} with binary magic should be rejected"
        );
    }
    Ok(())
}
