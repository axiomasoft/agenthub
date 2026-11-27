# Спецификация 03 — Песочница `bubblewrap` (`bwrap`), cgroup v2 и startup preflight (`agenthub-sandbox`)

Эталонный код профилей `bwrap`: [examples/rust/bwrap_profiles.rs](../examples/rust/bwrap_profiles.rs).

---

## 1. Структура модулей и публичные типы (`crates/agenthub-sandbox/src/`)

### 1.1. `bwrap_cmd.rs` (строго синхронизировано с [examples/rust/bwrap_profiles.rs](../examples/rust/bwrap_profiles.rs)!)
```rust
#[derive(Debug, Clone)]
pub struct CliBundleMount {
    /// Корневой каталог комплекта CLI (например `/opt/cli-bundles/codex`).
    pub host_bundle_dir: PathBuf,
    /// Относительный путь исполняемого файла внутри `host_bundle_dir` (например `bin/codex`).
    pub entrypoint_rel: PathBuf,
}

#[derive(Debug, Clone)]
pub struct CredentialsMount {
    pub host_dir: PathBuf,          // e.g. /var/lib/agenthub/profiles/codex/<uuid>/codex-auth
    pub container_target: PathBuf,  // e.g. /home/runner/.codex
    pub extra_env: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub enum BwrapProfile {
    Ingest {
        raw_upload_dir: PathBuf,
        staging_dir: PathBuf,
        server_bin: PathBuf,
        args: Vec<String>,
    },
    Login {
        ephemeral_home: PathBuf,
        credentials: CredentialsMount,
        cli_bundle: CliBundleMount,
        args: Vec<String>,
        uid: u32,
    },
    DocRead {
        ephemeral_home: PathBuf,
        credentials: CredentialsMount,
        snapshot_dir: PathBuf,
        out_dir: PathBuf,
        cli_bundle: CliBundleMount,
        args: Vec<String>,
        uid: u32,
    },
    WorkspaceCompute {
        ephemeral_home: PathBuf,
        credentials: CredentialsMount,
        snapshot_dir: PathBuf,
        out_dir: PathBuf,
        /// Ограничение квоты tmpfs для `/scratch` (`--size <bytes> --perms 0700 --tmpfs /scratch`).
        scratch_size_bytes: u64,
        cli_bundle: CliBundleMount,
        args: Vec<String>,
        uid: u32,
    },
}

pub fn build_bwrap_args(profile: &BwrapProfile) -> std::io::Result<Vec<OsString>>;
```

### Важная деталь разрешения бинарников и их runtime-зависимостей!
- Если бинарник CLI является symlink (как `codex -> ~/.codex/packages/standalone/current/bin/codex`) или зависит от соседних файлов (например, Node.js-утилита `claude` / `gemini` или helper-бинарники в каталоге установки), `resolve_cli_mounts(cli_bin: &Path)` обязан:
  1. Вызвать `std::fs::canonicalize(cli_bin)`.
  2. Если canonical target находится вне `/usr`, `/bin`, `/lib`, `/lib64`, смонтировать `--ro-bind` его установочный каталог (например, `/opt/cli-bin` или родительскую папку пакета) в `/opt/cli-bin/<provider>` и передать путь исполняемого файла внутри этого каталога.
  3. **Никогда** не монтировать весь `$HOME` хоста или `~/.codex` целиком (где лежат чужие секреты!). Для production рекомендуется устанавливать статические/распакованные бинарники в `/opt/cli-bin/`.

---

### 1.2. `cgroup.rs` (Linux cgroup v2 узловой supervisor)
```rust
#[derive(Debug, Clone)]
pub struct CgroupLimits {
    pub memory_max_bytes: u64,   // Ingest: 512 MiB, Attempt: 2 GiB
    pub pids_max: u32,           // Ingest: 32, Attempt: 128
    pub cpu_quota_us: u64,       // e.g. 200_000 (2 cores per 100ms period)
    pub cpu_period_us: u64,      // 100_000
}

pub struct CgroupHandle {
    pub path: PathBuf,           // <cgroup_root>/attempt-<attempt_id>
}

pub struct CgroupManager {
    root: PathBuf,
}

impl CgroupManager {
    pub fn new(root: PathBuf) -> Result<Self, SandboxError>;
    /// Создаёт leaf-каталог, записывает memory.max, pids.max, cpu.max
    pub fn create_leaf(&self, name: &str, limits: &CgroupLimits) -> Result<CgroupHandle, SandboxError>;
    /// Перемещает PID в leaf-группу записью в cgroup.procs (вызывается до exec или сразу после fork)
    pub fn attach_pid(&self, handle: &CgroupHandle, pid: u32) -> Result<(), SandboxError>;
    /// Гарантированное уничтожение всего дерева: cgroup.kill=1 -> ожидание пустого cgroup.procs -> rmdir
    pub async fn kill_and_remove(&self, path: &Path, grace: Duration) -> Result<(), SandboxError>;
    /// Проверяет, пуст ли cgroup.procs
    pub fn is_empty(&self, path: &Path) -> Result<bool, SandboxError>;
    /// Startup reconciliation: возвращает список существующих leaf-директорий (attempt-*, ingest-*)
    pub fn list_existing_leaves(&self) -> Result<Vec<PathBuf>, SandboxError>;
}
```
*Примечание о `CgroupMode::FallbackProcessGroup` (Docker Compose / dev без delegated cgroup v2):*
- При старте каждого процесса в БД сохраняются `process_pgid` и `process_start_ticks` (поле 22 из `/proc/<pid>/stat`, защищает от PID reuse!).
- При рестарте контейнера/процесса в `fallback_pgroup` перевод `RECLAIMING` → `RECLAIMED` разрешается только при одном из двух доказательств: (1) сменился `owner_instance` внутри изолированного PID-неймспейса контейнера после перезапуска контейнера (PID 1 перезапущен → все прежние дочерние процессы гарантированно мертвы), ИЛИ (2) в `/proc` нет живого процесса с совпадением `(pgid == process_pgid && start_ticks == process_start_ticks)` после `kill(-pgid, SIGKILL)`. При `strict_v2` единственное доказательство — пустой `cgroup.procs` после `cgroup.kill`.

---

### 1.3. `process_group.rs`
```rust
pub struct SpawnOptions {
    pub bwrap_bin: PathBuf,
    pub profile: BwrapProfile,
    pub cgroup: Option<CgroupHandle>,
    pub stdin_mode: StdinMode,      // Null (холодный режим) | Piped (stream-json / app-server)
    pub umask_077: bool,            // true для Login
}

pub struct ManagedChild {
    pub child: tokio::process::Child,
    pub pid: u32,
    pub cgroup_path: Option<PathBuf>,
}

impl ManagedChild {
    /// Запускает bwrap с pre_exec: close_range(3, u32::MAX, 0) / закрытие FD > 2,
    /// setsid(), prctl(PR_SET_PDEATHSIG, SIGKILL), опционально umask(0o077).
    pub fn spawn(opts: SpawnOptions) -> Result<Self, SandboxError>;
    /// Graceful остановка: SIGTERM -> grace -> cgroup.kill (или killpg SIGKILL)
    pub async fn terminate(&mut self, cgroup_mgr: &CgroupManager, grace: Duration) -> Result<(), SandboxError>;
}
```

---

### 1.4. `workspace.rs` (неизменяемый Snapshot и RAII `AttemptDirs`)

```mermaid
flowchart LR
    Up["uploads/<job_id>/<uuid>.bin"] --> IW["bwrap Ingest (--unshare-net)\ningest-worker"]
    IW --> Stg["staging/<job_id>/\nraw/ + normalized/ + manifest.json"]
    Stg --> Ver["SnapshotPublisher::publish()\n1. Проверка отсутствия symlink\n2. Сверка SHA-256 по manifest\n3. Запись compiled preset files\n4. chmod a-w -R"]
    Ver --> Snap["snapshots/<job_id>/ (RO)\n--ro-bind -> /workspace"]
    Snap --> Att["AttemptDirs (RAII Drop)\nruntime/<attempt_id>/\n├── home/ (0700, одноразовый $HOME)\n├── out/ (результат CLI)\n└── scratch/ (только WorkspaceCompute)"]
```

```rust
pub struct PublishedSnapshot {
    pub dir: PathBuf,
    pub snapshot_sha256: String,
    pub manifest_path: PathBuf,
}

pub struct AttemptDirs {
    pub root: PathBuf,
    pub ephemeral_home: PathBuf,
    pub out_dir: PathBuf,
    pub scratch_dir: Option<PathBuf>,
}
// impl Drop for AttemptDirs { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.root); } }
```

---

## 2. Матрица проверок Startup & Readiness Preflight (`preflight.rs`)

```rust
#[derive(Debug, Clone, Serialize)]
pub struct RoutePreflightStatus {
    pub provider: ProviderKind,
    pub policy: SandboxPolicy,
    pub healthy: bool,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PreflightReport {
    pub checked_at: DateTime<Utc>,
    pub bwrap_ok: bool,
    pub ingest_sandbox_ok: bool,
    pub cgroup_v2_ok: bool,
    pub routes: Vec<RoutePreflightStatus>,
}
```

| Проверка | Как выполняется на старте от UID службы | Ожидаемый исход | При сбое |
|---|---|---|---|
| `bwrap_ingest_net` | `bwrap [Ingest --unshare-net] -- /bin/true` + тест сокета | Выход 0; сокет возвращает `ENETUNREACH` | `ingest_sandbox_ok = false` → `/readyz` = `503` |
| `bwrap_ro_workspace` | Попытка записи в `/workspace/probe.tmp` внутри `DocRead` | Отказ `EROFS` / `EACCES`, чтение `/workspace/canary` = OK | Все CLI-маршруты отключены |
| `bwrap_host_canary` | Попытка чтения секретного canary-файла хоста вне `/workspace` | Отказ `ENOENT` / `EACCES` | Все CLI-маршруты отключены |
| `doc_read_no_shell` | **Отрицательная проба** для каждого CLI в `DocRead`: проверка отключения shell/exec инструментов через реальный внутренний исполнитель CLI + проверка отказа чтения фиктивного секрета **внутри текущего смонтированного credentials-каталога** | Исполнение shell и чтение текущего секрета отклонены; посторонние файлы сессий не остаются в RW credentials между job | Конкретный `(provider, DocRead)` → `healthy = false` |
| `codex_nested_sandbox` | Запуск контрольной пробы вложенного `bwrap` / `codex app-server` handshake (`initialize` → `initialized`) под профилем службы | Успех без `NETLINK_ROUTE: EPERM` | `(Codex, WorkspaceCompute)` → `healthy = false` (остальные маршруты работают!) |
| `cli_binary_resolve` | `canonicalize()` + проверка исполняемости внутри `bwrap` (`--version`) | Выход 0 | Конкретный `provider` → `healthy = false` |

**Непреложное правило:** сбой любой проверки **никогда** не отключает `bwrap`, не добавляет `--dangerously-skip-permissions` и не ослабляет AppArmor.
