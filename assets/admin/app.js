"use strict";

const node = (id) => document.getElementById(id);
const notice = node("notice");
const oauth = node("oauth");
const oauthStatus = node("oauth-status");
const eligibilityFields = [
  ["allow_shared_tenants", "Общий доступ тенантов"],
  ["allow_auto_failover_on_429", "Автопереключение при 429"],
  ["allow_background_probe", "Фоновые проверки"],
  ["allow_external_data_egress", "Передача данных провайдеру"],
];

let accountId;
let session;
let sessionPoll;
let socket;
const terminalDecoder = new TextDecoder();

async function api(path, method = "GET", body) {
  const response = await fetch(`/admin/api${path}`, {
    method,
    cache: "no-store",
    headers: {
      "X-Admin-Token": node("token").value,
      ...(body === undefined ? {} : {"Content-Type": "application/json"}),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (response.status === 204) return;
  const value = await response.json();
  if (!response.ok) throw new Error(value.error?.message || `HTTP ${response.status}`);
  return value;
}

async function onAction(action, status = notice) {
  try {
    status.textContent = "";
    await action();
  } catch (error) {
    status.textContent = error.message;
  }
}

function element(tag, text) {
  const entry = document.createElement(tag);
  if (text !== undefined) entry.textContent = text;
  return entry;
}
function action(text, handler) {
  const button = element("button", text);
  button.type = "button";
  button.addEventListener("click", handler);
  return button;
}

function flags(container, values = {}) {
  for (const [key, text] of eligibilityFields) {
    const input = element("input");
    input.type = "checkbox";
    input.name = key;
    input.checked = values[key] === true;
    const label = element("label");
    label.append(input, document.createTextNode(text));
    container.append(label);
  }
}

function flagValues(container) {
  return Object.fromEntries([...container.querySelectorAll("input")].map((input) => [input.name, input.checked]));
}

function renderAccounts(data) {
  const entries = data.map((account) => {
    const card = element("article");
    card.append(element("strong", account.email_label), element("div", `${account.provider} · ${account.status} · ${account.node_id}`));
    card.append(element("small", account.default_quota_scope_id));
    const options = element("div");
    options.className = "flags";
    flags(options, account);
    card.append(options);
    const controls = element("div");
    controls.className = "operations";
    controls.append(
      action("Активировать", () => {
        accountId = account.id;
        oauthStatus.textContent = "";
        oauth.showModal();
      }),
      action("Проверить квоту", () => onAction(async () => {
        const {windows} = await api(`/accounts/${account.id}/probe`, "POST");
        quota.hidden = false;
        quota.textContent = windows.map((window) =>
          `${window.group}  ${(window.used_fraction * 100).toFixed(1)}%  ${window.resets_at ? new Date(window.resets_at * 1000).toLocaleString() : ""}`).join("\n") || "Окна квоты отсутствуют";
      })),
      action("Сохранить допуск", () => onAction(async () => {
        await api(`/accounts/${account.id}/eligibility`, "PATCH", flagValues(options));
        await reload();
      })),
    );
    const quota = element("pre");
    quota.hidden = true;
    card.append(controls, quota);
    return card;
  });
  node("account-list").replaceChildren(...(entries.length ? entries : [element("p", "Аккаунты отсутствуют")]));
}

function renderTable(container, columns, rows) {
  const table = element("table");
  const head = table.createTHead().insertRow();
  for (const [label] of columns) head.append(element("th", label));
  const body = table.createTBody();
  for (const row of rows) {
    const tr = body.insertRow();
    for (const [, key] of columns) tr.insertCell().textContent = row[key] ?? "—";
  }
  container.replaceChildren(table);
}

async function reload() {
  const [accounts, presets, jobs] = await Promise.all([api("/accounts"), api("/presets"), api("/jobs")]);
  if (!node("account-form").elements.node_id.value) node("account-form").elements.node_id.value = accounts.node_id;
  renderAccounts(accounts.data);
  renderTable(node("preset-list"), [["Slug", "slug"], ["Версия", "version"], ["Название", "title"]], presets.data);
  renderTable(node("job-list"), [["ID", "job_id"], ["Статус", "status"], ["Пресет", "preset_slug"], ["Маршрут", "resolved_route"]], jobs.data);
}

function handleForm(id, handler, status) {
  node(id).addEventListener("submit", (event) => {
    event.preventDefault();
    void onAction(() => handler(new FormData(event.currentTarget)), status);
  });
}

document.querySelectorAll("nav button").forEach((button) => button.addEventListener("click", () => {
  document.querySelectorAll("nav button").forEach((tab) => {
    tab.setAttribute("aria-selected", String(tab === button));
    node(tab.dataset.panel).hidden = tab !== button;
  });
}));
flags(node("new-flags"));
handleForm("connect", reload);
handleForm("account-form", async (data) => {
  const body = Object.fromEntries(data);
  body.owner_tenant_id ||= null;
  for (const key of ["allowed_tenants", "allowed_models", "denied_models"]) {
    body[key] = body[key].split(",").map((value) => value.trim()).filter(Boolean);
  }
  Object.assign(body, flagValues(node("new-flags")));
  await api("/accounts", "POST", body);
  await reload();
});
handleForm("preset-form", async (data) => {
  await api(`/presets/${encodeURIComponent(data.get("slug"))}/versions`, "POST", JSON.parse(data.get("body")));
  await reload();
});

function showSession(view) {
  session = view;
  oauthStatus.textContent = view.state;
  const link = node("authorize");
  link.hidden = true;
  link.removeAttribute("href");
  if (view.auth_url) {
    const url = new URL(view.auth_url);
    if (url.protocol === "https:") {
      link.href = url.href;
      link.hidden = false;
    }
  }
  const code = node("user-code");
  code.hidden = !view.user_code;
  code.textContent = view.user_code || "";
  const pty = view.flow_type === "pty_code_paste";
  const active = ["STARTING", "WAITING_USER"].includes(view.state);
  node("open-pty").hidden = !(pty && active);
  node("oauth-input").hidden = !(view.state === "WAITING_USER" && view.flow_type !== "device_code");
  node("oauth-label").textContent = pty ? "Код" : "URL callback";
  if (["SUCCEEDED", "FAILED", "CANCELLED", "EXPIRED"].includes(view.state)) {
    clearInterval(sessionPoll);
    void onAction(reload);
  }
}

handleForm("activation", async (data) => {
  clearInterval(sessionPoll);
  showSession(await api(`/accounts/${accountId}/activate`, "POST", Object.fromEntries(data)));
  sessionPoll = setInterval(() => {
    const current = session?.session_id;
    if (!current) return;
    void api(`/auth/${current}`).then((view) => {
      if (session?.session_id === current) showSession(view);
    }).catch((error) => {
      clearInterval(sessionPoll);
      oauthStatus.textContent = error.message;
    });
  }, 1000);
}, oauthStatus);
handleForm("oauth-input", async () => {
  const field = node("oauth-value");
  const value = field.value;
  field.value = "";
  if (session.flow_type === "loopback_relay") {
    showSession(await api(`/auth/${session.session_id}/callback`, "POST", {pasted_url:value}));
  } else {
    showSession(await api(`/auth/${session.session_id}/code`, "POST", {code:value}));
  }
}, oauthStatus);
node("open-pty").addEventListener("click", () => onAction(async () => {
  if (socket && socket.readyState < WebSocket.CLOSING) return;
  const {ws_url} = await api(`/auth/${session.session_id}/ws-ticket`, "POST");
  if (!oauth.open) return;
  socket = new WebSocket(`wss://${location.host}${ws_url}`);
  socket.binaryType = "arraybuffer";
  const terminal = node("terminal");
  terminal.textContent = "";
  terminal.hidden = false;
  socket.onopen = () => { node("pty-input").hidden = false; };
  socket.onclose = () => { node("pty-input").hidden = true; };
  socket.onerror = () => { oauthStatus.textContent = "Подключение к PTY отклонено"; };
  socket.onmessage = ({data}) => {
    const text = typeof data === "string" ? data : terminalDecoder.decode(data, {stream:true});
    terminal.textContent = (terminal.textContent + text.replace(/\x1b\[[0-?]*[ -/]*[@-~]/g, "")).slice(-32768);
    terminal.scrollTop = terminal.scrollHeight;
  };
}, oauthStatus));
handleForm("pty-input", async () => {
  if (socket?.readyState !== WebSocket.OPEN) return;
  const field = node("pty-value");
  socket.send(`${field.value}\n`);
  field.value = "";
}, oauthStatus);
oauth.addEventListener("close", () => {
  clearInterval(sessionPoll);
  socket?.close();
  socket = undefined;
  session = undefined;
  node("oauth-value").value = "";
  node("pty-value").value = "";
  for (const id of ["authorize", "user-code", "oauth-input", "open-pty", "terminal", "pty-input"]) node(id).hidden = true;
  node("terminal").textContent = "";
  node("user-code").textContent = "";
});

async function readiness() {
  try {
    const response = await fetch("/readyz", {cache:"no-store"});
    const report = await response.json();
    const down = report.routes?.filter((route) => !route.healthy).length || 0;
    node("readiness").textContent = response.ok
      ? (down ? `Готов · недоступных маршрутов: ${down}` : "Готов")
      : (report.shutting_down ? "Завершение работы" : "Сервис не готов");
  } catch {
    node("readiness").textContent = "Сервис недоступен";
  }
}
void readiness();
setInterval(readiness, 10000);
