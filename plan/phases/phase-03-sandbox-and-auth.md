# Фаза 3 — Песочница `bwrap` + cgroup v2 (`agenthub-sandbox`) и удалённая OAuth/PTY-авторизация (`agenthub-auth`)

**Цель фазы:** реализовать детерминированную изоляцию процессов через `bubblewrap` (`bwrap`) и Linux cgroup v2 с честным preflight вложенной изоляции, а также защищённый модуль удалённой headless OAuth-активации (`device-auth`, loopback `1455`/`1457` relay, `portable-pty` + WS-мост).

**Опорные спецификации и примеры:**
- [specs/03-sandbox-and-preflight.md](../specs/03-sandbox-and-preflight.md)
- [specs/04-auth-oauth-and-pty.md](../specs/04-auth-oauth-and-pty.md)
- [examples/rust/bwrap_profiles.rs](../examples/rust/bwrap_profiles.rs)

---

## Задачи фазы

### Часть A: `crates/agenthub-sandbox`
1. **`bwrap_cmd.rs` (4 явных профиля, argv строго без shell):**
   - `BwrapProfile::Ingest`: `--unshare-net`, `--unshare-pid`, `--unshare-ipc`, `--die-with-parent`, `--cap-drop ALL`, `--clearenv`, RO-mount входного upload-каталога, RW-mount staging-каталога, **никаких профилей и секретов**, запрет сети.
   - `BwrapProfile::Login`: минимальные системные RO-бинды, `--tmpfs /tmp`, приватный `--tmpfs /run/user/$UID` (`0700`, скрывает хостовый D-Bus), RW-mount только credentials-директории профиля, **без `--unshare-net`** (нужен HTTPS к OAuth-серверу), без `/workspace`.
   - `BwrapProfile::DocRead`: минимальные системные RO-бинды + полный RO-комплект установки CLI (`cli_bundle_dir` → `/opt/cli-bundle`, с проверкой что `canonicalize(entrypoint)` остаётся внутри `cli_bundle_dir`!), `--ro-bind <snapshot_dir> /workspace`, `--bind <out_dir> /out`, одноразовый `--bind <ephemeral_home> /home/runner` с проекцией только минимального credentials-контура, `--tmpfs /tmp`, `--perms 0700 --tmpfs /run/user/$UID`, **никакого `/scratch`**.
   - `BwrapProfile::WorkspaceCompute`: как `DocRead`, плюс квотированный `--size <scratch_tmpfs_bytes> --perms 0700 --tmpfs /scratch`.
   - Во всех профилях: закрытие всех лишних файловых дескрипторов (`FD_CLOEXEC` / `close_range` > 2 перед `exec`), явный `umask(0o077)` для `Login`, `AGY_CLI_DISABLE_AUTO_UPDATE=true`.
2. **`cgroup.rs` и `process_group.rs` (узловой supervisor):**
   - Создание выделенных leaf-групп cgroup v2 `<cgroup_root>/attempt-<attempt_id>` и `<cgroup_root>/ingest-<job_id>` (сам supervisor размещается в отдельном leaf `supervisor/`, чтобы соблюдать правило no-internal-processes cgroup v2 при включении `+memory +pids +cpu`), с лимитами `memory.max`, `pids.max`, `cpu.max` и привязкой PID до `exec`.
   - Поддержка `CgroupMode::StrictV2` (production systemd с `Delegate=yes`) и `CgroupMode::FallbackProcessGroup` (Compose / dev).
   - Запуск с `setsid()` + `prctl(PR_SET_PDEATHSIG, SIGKILL)` (через `nix` в `pre_exec`), а при отмене/таймауте/reclaim: сначала протокольная отмена / `SIGTERM`, после grace period — запись `1` в `cgroup.kill` + ожидание пустого `cgroup.procs`.
   - Метод `reconcile_orphan_cgroups(active_cgroup_paths)` сканирует `attempt-*` и `ingest-*` при startup/periodic reconciliation.
3. **`workspace.rs`:**
   - Атомарная публикация неизменяемого snapshot (`staging` → проверка отсутствия symlink, `O_NOFOLLOW`, сверка raw SHA-256 с `UploadRegistry`, запрет перезаписи reserved preset files → `chmod a-w -R` → публикация; живёт до терминального статуса job!). Создание одноразовых `AttemptDirs` (`ephemeral_home`, `out`) с гарантированной уборкой по `Drop`.
4. **`preflight.rs`:**
   - Режим `--host-only` (для `ExecStartPre` в `agenthub.service` — проверяет базовый `bwrap` + `cgroup v2`) и полный per-route preflight внутри `serve` (сбой одного CLI отключает только его маршрут в `/readyz`, позволяя стартовать остальным маршрутам!).
   - Для каждого включённого маршрута и профиля (`Ingest`, `DocRead`, `WorkspaceCompute`) выполняет контрольные пробы **через реальный внутренний исполнитель**:
     1. Базовый `bwrap`, `cli_bundle_dir` и `--unshare-net` для `Ingest`.
     2. Чтение `/workspace` (успех) и запись в `/workspace` (отказ `EROFS`).
     3. В `DocRead`: **отрицательная проба** на запрет shell/произвольных команд **И** на отказ чтения фиктивного секрета внутри **текущего смонтированного credentials-каталога** + проверка, что посторонние файлы сессий не остаются в RW credentials между job.
     4. В `WorkspaceCompute`: запись в квотированный `/scratch`, отказ доступа к canary-файлу вне `/workspace`, запрет сети/loopback у инструментов модели.
     5. Для `codex`: проверка вложенного `bwrap` и handshake `codex app-server`.
   - Сбой никогда не снимает песочницу, не добавляет `--dangerously-skip-permissions` и не ослабляет AppArmor.

### Часть B: `crates/agenthub-auth`
1. **`manager.rs`:**
   - Координатор активных `AuthSession` (`DashMap<Uuid, ActiveAuthSession>`) с привязкой к PostgreSQL (`auth_sessions`).
   - **Сериализация доступа к профилю:** старт активации или refresh возможен только при отсутствии активных `account_leases` на этом профиле (захватывается специальный auth-слот/блокировка в БД).
2. **`codex_device.rs`:**
   - `umask 077`, запись `cli_auth_credentials_store = "file"` в `<profile_dir>/config.toml`, запуск `codex login --device-auth` внутри `BwrapProfile::Login`.
   - Извлечение `verification_url` и `user_code` (без записи кодов в логи!), привязка к текущей попытке (snapshot `mtime`/inode до запуска, ожидание свежего обновления `auth.json` + успешный exit code + верификация `codex login status` + сверка ожидаемой идентичности, если CLI её возвращает), `chmod 0600`.
3. **`codex_loopback.rs` (RFC 8252 relay):**
   - Узловой мьютекс/файловый lock на порты `1455`/`1457` (`flock` + `tokio::sync::Mutex`).
   - Запуск `codex login` в `BwrapProfile::Login`, фиксация реального `callback_port` (`1455` или `1457`) и `expected_state` из вывода PKCE URL.
   - Метод `submit_callback_url(session_id, pasted_url)`: парсит URL, проверяет `scheme == http`, `host` строго `localhost` или `127.0.0.1`, `port == session.callback_port`, `path == "/auth/callback"`, `state == session.expected_state`, `code` непустой, сессия не истекла и ещё не использована. Выполняет внутренний `GET` **строго на `http://127.0.0.1:<session.callback_port>/auth/callback?code=...&state=...`** с `reqwest::redirect::Policy::none()` (запрет редиректов и SSRF!).
4. **`pty_flow.rs`:**
   - `portable-pty 0.9` поверх фиксированной команды входа (`agy` / `gemini`) в `BwrapProfile::Login` (без `DISPLAY`/`WAYLAND_DISPLAY`, для `gemini` также `NO_BROWSER=true`).
   - Парсинг OAuth URL, метод `submit_code(session_id, code)` (запись кода + `\n` в PTY stdin), верификация завершения входа по exit code и auth status.
   - Фильтр выходного байтового потока PTY для WebSocket (`xterm.js`): вырезание опасных OSC-последовательностей (OSC 52 clipboard, OSC 0/2 title, DCS), ограничение одного активного WS-подключения на сессию, жёсткий TTL (по умолчанию 5 минут), запрет логирования/записи транскриптов.

---

## Гейт приёмки фазы 3

- `cargo test -p agenthub-sandbox`:
  - Unit-тесты сборки `argv` всех 4 профилей (нет `sh`, нет `--dangerously-skip-permissions`, есть `--ro-bind` на `/workspace`, есть `--unshare-net` на `Ingest`, нет `--unshare-net` на `Login`/`DocRead`/`WorkspaceCompute`).
  - Реальные Linux-тесты `bwrap` (на хосте с `bwrap 0.9.0`): успешное чтение `/workspace`, отказ записи в `/workspace`, запрет доступа к canary-файлу на хосте, запрет сети в `Ingest`, работающий kill дерева процессов (`cgroup`/process group).
- `cargo test -p agenthub-auth`:
  - Тесты `codex_loopback` на отклонение чужого хоста, чужого порта, чужого path, несовпадающего `state`, редиректа, повторного использования и просроченной сессии.
  - Тест OSC-фильтра PTY (OSC 52 вырезается, обычный ANSI-вывод проходит).
  - Тест мок-сценариев `device-auth` и `pty_code_paste` с проверкой `0600` и отсутствия утечек токенов в tracing-логах.
- `cargo clippy -p agenthub-sandbox -p agenthub-auth --all-targets -- -D warnings` — 0 предупреждений.
