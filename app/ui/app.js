const { invoke } = window.__TAURI__.core;
const { listen } = window.__TAURI__.event;

const $ = (id) => document.getElementById(id);

let serverRunning = false;
let clientRunning = false;
let currentProxyPort = null;

// ---------- 工具 ----------

function ts() {
  const d = new Date();
  return d.toTimeString().slice(0, 8);
}

function log(message, level = "info") {
  const div = $("log");
  const line = document.createElement("div");
  line.innerHTML = `<span class="t">${ts()}</span><span class="${level}"></span>`;
  line.querySelector("span:last-child").textContent = message;
  div.appendChild(line);
  div.scrollTop = div.scrollHeight;
}

function setStatus(el, text, ok) {
  el.textContent = text;
  el.className = "status" + (ok === true ? " ok" : ok === false ? " err" : "");
}

function linesToList(id) {
  return $(id).value.split("\n").map((s) => s.trim()).filter(Boolean);
}

function listToTextarea(id, arr) {
  $(id).value = (arr || []).join("\n");
}

function showError(e) {
  const msg = typeof e === "string" ? e : e.message || String(e);
  log(msg, "err");
}

// ---------- 配置 ----------

function readConfigFromUI() {
  return {
    bridge_url: $("bridgeUrl").value.trim(),
    token: $("token").value.trim(),
    server_name: $("serverName").value.trim() || "我的服务",
    client_name: $("clientName").value.trim(),
    proxy_port: parseInt($("proxyPortCfg").value, 10) || 11080,
    filter: {
      allow_networks: linesToList("allowNetworks"),
      deny_networks: linesToList("denyNetworks"),
      allow_domains: linesToList("allowDomains"),
      deny_domains: linesToList("denyDomains"),
    },
  };
}

function fillUI(cfg) {
  $("bridgeUrl").value = cfg.bridge_url || "";
  $("token").value = cfg.token || "";
  $("serverName").value = cfg.server_name || "";
  $("clientName").value = cfg.client_name || "";
  $("proxyPortCfg").value = cfg.proxy_port ?? 11080;
  listToTextarea("allowNetworks", cfg.filter?.allow_networks);
  listToTextarea("denyNetworks", cfg.filter?.deny_networks);
  listToTextarea("allowDomains", cfg.filter?.allow_domains);
  listToTextarea("denyDomains", cfg.filter?.deny_domains);
}

async function saveAll(silent) {
  try {
    await invoke("save_config", { config: readConfigFromUI() });
    if (!silent) log("配置已保存");
    return true;
  } catch (e) {
    showError(e);
    return false;
  }
}

// ---------- 页签 ----------

function bindTabs() {
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.onclick = () => {
      document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      ["server", "client", "rules"].forEach((name) => {
        $("view-" + name).classList.toggle("hidden", name !== btn.dataset.tab);
      });
    };
  });
}

// ---------- 服务端 ----------

async function startServer() {
  if (!(await saveAll(true))) return;
  try {
    await invoke("server_start", { name: $("serverName").value.trim() || null });
    log("正在启动服务端…");
  } catch (e) {
    showError(e);
  }
}

function updateServerUI() {
  $("btnServerStart").disabled = serverRunning;
  $("btnServerStop").disabled = !serverRunning;
  if (!serverRunning) setStatus($("serverStatus"), "未启动");
}

// ---------- 客户端 ----------

async function refreshServers() {
  if (!(await saveAll(true))) return;
  try {
    const servers = await invoke("list_servers");
    const ul = $("serverList");
    ul.innerHTML = "";
    if (!servers.length) {
      ul.innerHTML = '<li><span class="meta">暂无已注册的服务端</span></li>';
      return;
    }
    for (const s of servers) {
      const li = document.createElement("li");
      const left = document.createElement("div");
      const badge = s.online ? '<span class="badge on">在线</span>' : '<span class="badge off">离线</span>';
      left.innerHTML = `${badge}<b></b> <span class="meta"></span>`;
      left.querySelector("b").textContent = s.name;
      left.querySelector(".meta").textContent = ` · ${s.clients} 个客户端 · ${s.id.slice(0, 8)}…`;
      const btn = document.createElement("button");
      btn.textContent = "连接";
      btn.disabled = !s.online || clientRunning;
      btn.onclick = () => connectServer(s.id, s.name);
      li.appendChild(left);
      li.appendChild(btn);
      ul.appendChild(li);
    }
  } catch (e) {
    showError(e);
  }
}

async function connectServer(serverId, serverName) {
  if (!(await saveAll(true))) return;
  try {
    await invoke("client_start", { serverId, serverName });
    log(`正在连接服务端「${serverName}」…`);
  } catch (e) {
    showError(e);
  }
}

async function refreshStatus() {
  try {
    const st = await invoke("status");
    serverRunning = !!st.server;
    clientRunning = !!st.client;
    if (st.server?.info?.name) setStatus($("serverStatus"), `运行中（${st.server.info.name}）`, true);
    updateServerUI();
    updateClientUI(st.client?.info);
  } catch (e) {
    showError(e);
  }
}

function updateClientUI(info) {
  if (clientRunning && info) {
    $("clientPanel").classList.remove("hidden");
    $("connectedServer").textContent = info.server_name || "";
    $("proxyPortShown").textContent = currentProxyPort
      ? `127.0.0.1:${currentProxyPort}`
      : "（等待代理启动…）";
    setStatus($("clientStatus"), `已连接 ${info.server_name || ""}`, true);
  } else {
    $("clientPanel").classList.add("hidden");
    if (!clientRunning) setStatus($("clientStatus"), "");
    currentProxyPort = clientRunning ? currentProxyPort : null;
  }
  document.querySelectorAll("#serverList button").forEach((b) => {
    if (b.textContent === "连接") b.disabled = clientRunning;
  });
}

// ---------- 事件 ----------

function onEvent(p) {
  switch (p.kind) {
    case "server":
      if (p.event === "registered") {
        setStatus($("serverStatus"), `已注册：${p.server_id?.slice(0, 8)}…`, true);
        log(p.message || "已注册", "ok");
      } else if (p.event === "online") {
        serverRunning = true;
        setStatus($("serverStatus"), "运行中，等待客户端", true);
        updateServerUI();
        log(p.message || "上线", "ok");
      } else if (p.event === "stopped") {
        serverRunning = false;
        updateServerUI();
        log(p.message || "服务端已停止", "warn");
      } else {
        log(p.message || "服务端错误", p.event === "error" ? "err" : "info");
      }
      break;
    case "client":
      if (p.event === "connected") {
        clientRunning = true;
        log(p.message || "已连接", "ok");
        updateClientUI({ server_name: p.server_name });
        refreshServers();
      } else if (p.event === "stopped") {
        clientRunning = false;
        currentProxyPort = null;
        log(p.message || "已断开", "warn");
        updateClientUI();
        refreshServers();
      } else {
        log(p.message || "客户端错误", "err");
      }
      break;
    case "proxy":
      if (p.event === "listening") {
        currentProxyPort = p.port;
        updateClientUI({ server_name: $("connectedServer").textContent });
        log(p.message, "ok");
      } else {
        log(p.message || "代理已停止", "warn");
      }
      break;
    case "stream":
      log(`${p.via === "server" ? "[服务端]" : "[客户端]"} ${p.target} — ${p.message}`,
        p.event === "rejected" ? "err" : "info");
      break;
    default:
      log(JSON.stringify(p));
  }
}

// ---------- 启动 ----------

async function init() {
  bindTabs();
  $("btnSaveBridge").onclick = () => saveAll();
  $("btnSaveRules").onclick = () => saveAll();
  $("btnServerStart").onclick = startServer;
  $("btnServerStop").onclick = async () => {
    try { await invoke("server_stop"); } catch (e) { showError(e); }
  };
  $("btnRefresh").onclick = refreshServers;
  $("btnDisconnect").onclick = async () => {
    try { await invoke("client_stop"); } catch (e) { showError(e); }
  };

  try {
    const cfg = await invoke("load_config");
    fillUI(cfg);
  } catch (e) {
    showError(e);
  }
  await refreshStatus();
  await refreshServers();
  try {
    await listen("relay-event", (e) => onEvent(e.payload));
  } catch (e) {
    showError(e);
  }
  log("RelayNet 已就绪");
}

window.addEventListener("DOMContentLoaded", init);
