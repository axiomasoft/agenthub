# Спецификация 04 — Удалённая headless OAuth-активация, PTY/WebSocket и секреты (`agenthub-auth`)

---

## 1. Последовательность 3 сценариев OAuth-активации (Mermaid)

```mermaid
sequenceDiagram
    autonumber
    actor Admin as Владелец (mTLS + VPN Admin UI)
    participant Srv as agenthub-server + agenthub-auth
    participant PG as PostgreSQL (auth_sessions + account_leases)
    participant Box as bwrap (BwrapProfile::Login, umask 077)
    participant OAuth as OAuth (OpenAI / Google)

    Admin->>Srv: POST /admin/api/accounts/{id}/activate {flow_type}
    Srv->>PG: Проверка отсутствия ACTIVE/RECLAIMING account_leases + INSERT auth_sessions (unique active!)
    alt Сценарий A: Codex Device Code (основной)
        Srv->>Box: Запись config.toml (store="file") + codex login --device-auth
        Box-->>Srv: stdout: verification_url + user_code (НЕ логировать!)
        Srv-->>Admin: {session_id, flow_type, auth_url, user_code, expires_at}
        Admin->>OAuth: Ввод user_code в локальном браузере
        Box->>OAuth: Получение токена -> запись auth.json (0600) + exit 0
        Srv->>Box: Верификация: codex login status + проверка нового inode/mtime auth.json
        Srv->>PG: auth_generation++, status='ACTIVE', затирание user_code, state='SUCCEEDED'
    else Сценарий B: Codex RFC 8252 Loopback Relay (1455/1457)
        Srv->>Srv: Захват узлового flock(/var/lib/agenthub/locks/codex-loopback.lock)
        Srv->>Box: codex login -> фиксация callback_port (1455|1457) и expected_state
        Srv-->>Admin: {session_id, auth_url, callback_port}
        Admin->>OAuth: SSO -> редирект на http://localhost:1455/auth/callback?code=...&state=...
        Admin->>Srv: POST /admin/api/auth/{sid}/callback {pasted_url}
        Srv->>Srv: Жёсткая проверка scheme/host/port/path/state/TTL/single-use (анти-SSRF)
        Srv->>Box: Внутренний GET http://127.0.0.1:{port}/auth/callback (Policy::none() без редиректов)
        Box-->>Srv: exit 0 -> chmod 0600 -> codex login status -> ACTIVE + unlock flock
    else Сценарий C: agy / gemini PTY + резервный xterm.js WS
        Srv->>Box: portable-pty 0.9 поверх фиксированной команды входа (без DISPLAY)
        Box-->>Srv: OAuth URL
        Srv-->>Admin: {session_id, auth_url}
        opt Первичный онбординг в xterm.js
            Admin->>Srv: POST /admin/api/auth/{sid}/ws-ticket (mTLS + admin auth)
            Srv->>PG: INSERT ws_tickets (SHA-256(opaque_32B), TTL 60s)
            Admin->>Srv: WS /admin/ws/pty/{sid}?ticket=... (проверка Origin + mTLS + admin auth + atomic redeem)
            Box-->>Admin: PTY stdout через OscSanitizer (вырезаны OSC 52/0/1/2/DCS)
        end
        Admin->>Srv: POST /admin/api/auth/{sid}/code {code}
        Srv->>Box: Запись "{code}\n" в PTY stdin -> FileAuthStore -> верификация статуса -> ACTIVE
    end
```

---

## 2. Точные Rust-интерфейсы (`crates/agenthub-auth/src/`)

### 2.1. `secrets.rs`
```rust
/// Обёртка над секретом, редактирующая значение в Debug/Display ("***REDACTED***").
pub struct RedactedString(String);
impl RedactedString {
    pub fn new(v: String) -> Self;
    pub fn expose(&self) -> &str;
}
impl Drop for RedactedString { /* zeroize bytes */ }

/// Резолвер ссылок `secret_ref`: поддерживает строго `env:<VAR_NAME>` и `file:<ABS_PATH>`.
/// Любой другой префикс (в т.ч. сырой ключ в БД!) отклоняется с ошибкой конфигурации!
pub fn resolve_secret_ref(secret_ref: &str) -> Result<RedactedString, AuthError>;

/// Constant-time HMAC-SHA256 проверка клиентского Bearer `sk-agenthub-<key_id>.<secret>`.
pub fn parse_bearer_token(header: &str) -> Result<(&str, &str), AuthError>;
pub fn verify_client_secret(pepper: &RedactedString, secret: &str, expected_hex_hmac: &str) -> bool;
```

### 2.2. `manager.rs`
```rust
pub struct AuthManager {
    db: Arc<DbPool>,
    sandbox: Arc<SandboxConfig>,
    active_sessions: DashMap<AuthSessionId, Arc<ActiveAuthHandle>>,
    loopback_mutex: Arc<tokio::sync::Mutex<()>>,
    locks_dir: PathBuf,
}

impl AuthManager {
    pub async fn start_activation(
        &self,
        account_id: AccountId,
        flow_type: AuthFlowType,
        admin_user: &str,
    ) -> Result<AuthSessionView, DomainError>;

    pub async fn submit_pty_code(
        &self,
        session_id: AuthSessionId,
        code: &str,
    ) -> Result<AuthSessionView, DomainError>;

    pub async fn submit_loopback_callback(
        &self,
        session_id: AuthSessionId,
        pasted_url: &str,
    ) -> Result<AuthSessionView, DomainError>;

    /// Прикрепляет единственного владельца WebSocket к активной PTY-сессии.
    /// Возвращает Conflict, если к этой сессии уже подключён другой WS.
    pub async fn attach_ws_pty(
        &self,
        session_id: AuthSessionId,
    ) -> Result<PtyWsBridgeHandle, DomainError>;

    pub async fn cancel_session(&self, session_id: AuthSessionId) -> Result<(), DomainError>;
}
```

### 2.3. `codex_loopback.rs` — точные правила валидации `validate_loopback_callback`
```rust
pub struct ValidatedLoopbackParams {
    pub port: u16,     // строго 1455 или 1457, совпадающий с session.callback_port
    pub code: String,
    pub state: String,
}

pub fn validate_loopback_callback(
    pasted_url: &str,
    expected_port: u16,
    expected_state: &str,
) -> Result<ValidatedLoopbackParams, DomainError>
```
Отклонять с `DomainError::InvalidRequest`:
1. `url.scheme() != "http"`
2. `!url.username().is_empty() || url.password().is_some()`
3. `url.host_str()` не в `Some("localhost") | Some("127.0.0.1")`
4. `url.port() != Some(expected_port)` или `expected_port` не в `[1455, 1457]`
5. `url.path() != "/auth/callback"`
6. `state` отсутствует или не совпадает с `expected_state` (constant-time `ct_eq`)
7. `code` отсутствует или пустой или длиннее `2048` байт

Внутренний запрос собирается **заново** из `ValidatedLoopbackParams`:
```rust
let mut target = Url::parse(&format!("http://127.0.0.1:{}/auth/callback", valid.port))?;
target.query_pairs_mut()
    .append_pair("code", &valid.code)
    .append_pair("state", &valid.state);
// HTTP-клиент ОБЯЗАТЕЛЬНО создан с reqwest::redirect::Policy::none() и timeout(10s)!
```

### 2.4. `osc_filter.rs` — потоковый санитайзер терминала
Конечный автомат по байтам (`Normal` → `Esc` → `Osc` / `Dcs` / `Apc` / `Pm` → возврат в `Normal` на `BEL 0x07` или `ST ESC \`), который:
- **Вырезает полностью** все OSC (`ESC ] ...`), DCS (`ESC P ...`), APC (`ESC _ ...`), PM (`ESC ^ ...`) последовательности — блокирует OSC 52 (запись/чтение буфера обмена браузера), OSC 0/1/2 (подмену заголовков), OSC 8 (поддельные гиперссылки).
- **Пропускает** обычный UTF-8 текст и безопасные CSI-последовательности (`ESC [ ...`, например цвета SGR и перемещение курсора для корректного отображения `xterm.js`).

---

## 3. Защита логов, сверка `expected_state_hash` / `secret_hmac` и `auth status` (тест S14)
- **Логи (`tracing`):** в `agenthub-server/src/main.rs` при сборке `EnvFilter` программно добавляются жёсткие директивы (даже если задано `RUST_LOG=trace`!):
  ```rust
  filter = filter
      .add_directive("embacle::http_api=warn".parse()?)
      .add_directive("embacle::http_api::openai_compatible=warn".parse()?)
      .add_directive("embacle::http_api::client=warn".parse()?)
      .add_directive("embacle::vendor_log=error".parse()?);
  ```
  Это блокирует как `body_preview` на DEBUG в `openai_compatible.rs`, так и сокращённые тела ошибок провайдера на WARN в `vendor_log.rs` (которые могут отражать фрагмент документа!).
- **Атомарный relay & `expected_state_hash`:** в `auth_sessions` хранится `SHA-256(expected_state)` в столбце `expected_state_hash` (сырой `expected_state` не пишется в БД!). Перед выполнением внутреннего `GET` loopback relay выполняет ДВЕ последовательные проверки:
  1. Проверяет наличие живого `ActiveAuthHandle` в `AuthManager.active_sessions` на текущем узле И живого `account_leases` (`lease_purpose IN ('login', 'refresh')`, `state = 'ACTIVE'`, `clock_timestamp() < expires_at`);
  2. Атомарно погашает ожидание в БД: `UPDATE auth_sessions SET state = 'COMPLETING' WHERE id = $1 AND node_id = $2 AND state = 'WAITING_USER' AND expected_state_hash = $3 AND clock_timestamp() < expires_at RETURNING id`. Только при успехе обоих шагов выполняется внутренний `GET` на `127.0.0.1:<callback_port>`.
- **Владение профилем через `account_leases`:** `start_activation` захватывает `account_leases` (`lease_purpose = 'login' | 'refresh'`, `slot = 0`) и продлевает его heartbeat до подтверждённой остановки login-процесса/cgroup. Несколько выданных `ws_tickets` на одну `auth_session` разделяют общую in-memory блокировку единственного владельца PTY (`AtomicBool` / `Mutex` в `ActiveAuthHandle`).
- **Поведение `auth status` без идентичности:** если CLI подтверждает валидный вход (`exit 0` + статус authenticated), но не сообщает email/account_id, сервер помечает `identity_verified = false` в `cli_accounts.metadata` и требует явного подтверждения владельцем в Admin UI для аккаунтов с политикой `require_verified_identity = true`.
- **Единое именование хеша клиента:** во всех таблицах, коде и спецификациях используется столбец `api_clients.secret_hmac`.
