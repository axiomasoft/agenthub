use std::{
    collections::{BTreeMap, HashSet},
    fs, io,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

use agenthub_core::{config::AgentHubConfig, ids::is_id};

use crate::{invalid, workspace::read_artifact};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkillOrigin {
    Core,
    Pack(String),
}

pub const DEPRECATED_SKILL_ALIASES: &[(&str, &str)] =
    &[("document-audit-rules", "workspace-document-tools")];

pub struct SkillResolver {
    roots: Vec<(SkillOrigin, PathBuf)>,
    index: BTreeMap<String, (SkillOrigin, PathBuf)>,
}

static WARNED_ALIASES: OnceLock<Mutex<HashSet<&'static str>>> = OnceLock::new();

fn warn_alias_once(alias: &'static str, target: &'static str) {
    let set = WARNED_ALIASES.get_or_init(|| Mutex::new(HashSet::new()));
    if let Ok(mut guard) = set.lock()
        && guard.insert(alias)
    {
        tracing::warn!(alias, target, "deprecated skill alias used");
    }
}

impl SkillResolver {
    pub fn from_config(cfg: &AgentHubConfig) -> io::Result<Self> {
        let mut roots = vec![(SkillOrigin::Core, cfg.storage.skills_root_dir.clone())];
        for (pack_id, pack) in &cfg.capability_packs {
            if pack.enabled
                && let Some(skills_dir) = &pack.skills_dir
            {
                roots.push((SkillOrigin::Pack(pack_id.clone()), skills_dir.clone()));
            }
        }
        Self::from_roots(roots)
    }

    pub fn from_roots(roots: Vec<(SkillOrigin, PathBuf)>) -> io::Result<Self> {
        let mut index = BTreeMap::new();
        for (origin, root) in &roots {
            if !root.exists() {
                continue;
            }
            for entry in fs::read_dir(root)? {
                let entry = entry?;
                let file_type = entry.file_type()?;
                if !file_type.is_dir() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if !is_id(&name) {
                    continue;
                }
                if !entry.path().join("SKILL.md").is_file() {
                    continue;
                }
                if index.contains_key(&name) {
                    return Err(invalid("skill_name_conflict"));
                }
                index.insert(name, (origin.clone(), root.clone()));
            }
        }
        Ok(Self { roots, index })
    }

    pub fn roots(&self) -> &[(SkillOrigin, PathBuf)] {
        &self.roots
    }

    pub fn canonical_name<'a>(&self, name: &'a str) -> &'a str {
        if self.index.contains_key(name) {
            return name;
        }
        for &(old, new) in DEPRECATED_SKILL_ALIASES {
            if name == old {
                warn_alias_once(old, new);
                return new;
            }
        }
        name
    }

    pub fn resolve(&self, name: &str) -> io::Result<(SkillOrigin, PathBuf)> {
        if !is_id(name) {
            return Err(invalid("invalid skill name"));
        }
        let effective = self.canonical_name(name);
        self.index.get(effective).cloned().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("unknown skill '{name}'"))
        })
    }

    pub fn read(&self, name: &str, max: u64) -> io::Result<Vec<u8>> {
        let effective = self.canonical_name(name);
        let (_, root) = self.resolve(name)?;
        read_artifact(&root, &Path::new(effective).join("SKILL.md"), max)
    }

    pub fn contains(&self, name: &str) -> bool {
        self.index.contains_key(name)
            || DEPRECATED_SKILL_ALIASES.iter().any(|&(old, _)| old == name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;
    use tempfile::tempdir;

    #[test]
    fn resolves_core_and_pack_skills_and_rejects_conflicts_and_symlinks() {
        let tmp = tempdir().expect("tempdir");
        let core = tmp.path().join("core");
        let pack = tmp.path().join("pack");
        fs::create_dir_all(core.join("core-skill")).expect("mkdir");
        fs::write(core.join("core-skill/SKILL.md"), b"# Core").expect("write");
        fs::create_dir_all(pack.join("workspace-document-tools")).expect("mkdir");
        fs::write(pack.join("workspace-document-tools/SKILL.md"), b"# Pack").expect("write");

        let resolver = SkillResolver::from_roots(vec![
            (SkillOrigin::Core, core.clone()),
            (SkillOrigin::Pack("document-analysis".into()), pack.clone()),
        ])
        .expect("resolver");

        assert!(resolver.contains("core-skill"));
        assert!(resolver.contains("workspace-document-tools"));
        assert!(resolver.contains("document-audit-rules"));
        assert_eq!(resolver.read("core-skill", 1024).expect("read"), b"# Core");
        assert_eq!(
            resolver.read("document-audit-rules", 1024).expect("alias"),
            b"# Pack"
        );

        // Symlink escape inside SKILL.md is rejected by workspace::read_artifact.
        let secret = tmp.path().join("secret.txt");
        fs::write(&secret, b"secret").expect("secret");
        fs::create_dir_all(core.join("sym-skill")).expect("mkdir");
        symlink(&secret, core.join("sym-skill/SKILL.md")).expect("symlink");
        let sym_resolver = SkillResolver::from_roots(vec![(SkillOrigin::Core, core.clone())])
            .expect("from_roots skips non-regular or resolves");
        // Manually check read fails if symlink replaces SKILL.md after indexing.
        fs::create_dir_all(core.join("late-sym")).expect("mkdir");
        fs::write(core.join("late-sym/SKILL.md"), b"ok").expect("write");
        let r2 = SkillResolver::from_roots(vec![(SkillOrigin::Core, core.clone())]).expect("r2");
        fs::remove_file(core.join("late-sym/SKILL.md")).expect("rm");
        symlink(&secret, core.join("late-sym/SKILL.md")).expect("symlink");
        assert!(r2.read("late-sym", 1024).is_err());
        let _ = sym_resolver;

        // Duplicate skill name across core and pack is rejected.
        fs::create_dir_all(pack.join("core-skill")).expect("mkdir");
        fs::write(pack.join("core-skill/SKILL.md"), b"# Dup").expect("write");
        let err = SkillResolver::from_roots(vec![
            (SkillOrigin::Core, core),
            (SkillOrigin::Pack("document-analysis".into()), pack),
        ])
        .err()
        .expect("conflict");
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("skill_name_conflict"));
    }
}
