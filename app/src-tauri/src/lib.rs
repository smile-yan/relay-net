//! RelayNet Tauri 入口：状态管理与命令注册。

mod bridge_api;
mod client_mode;
mod config;
mod filter;
mod protocol;
mod proxy;
mod pump;
mod server_mode;

use std::{path::PathBuf, sync::Mutex, time::Duration};

use serde_json::{json, Value};
use tauri::{AppHandle, Emitter, Manager, State};
use tokio::sync::watch;

use config::AppConfig;

struct ModeHandle {
    shutdown: watch::Sender<bool>,
    task: tauri::async_runtime::JoinHandle<()>,
    info: Value,
}

struct Managed {
    config_path: Mutex<Option<PathBuf>>,
    server: Mutex<Option<ModeHandle>>,
    client: Mutex<Option<ModeHandle>>,
}

fn ev(app: &AppHandle, payload: Value) {
    let _ = app.emit("relay-event", payload);
}

fn get_config_path(st: &Managed) -> Result<PathBuf, String> {
    st.config_path
        .lock()
        .unwrap()
        .clone()
        .ok_or_else(|| "应用尚未初始化完成".to_string())
}

fn load(st: &Managed) -> Result<AppConfig, String> {
    config::load(&get_config_path(st)?)
}

#[tauri::command]
async fn load_config(st: State<'_, Managed>) -> Result<Value, String> {
    let cfg = load(&st)?;
    serde_json::to_value(cfg).map_err(|e| e.to_string())
}

#[tauri::command]
async fn save_config(st: State<'_, Managed>, config: Value) -> Result<(), String> {
    let cfg: AppConfig = serde_json::from_value(config).map_err(|e| format!("配置格式错误: {e}"))?;
    config::save(&get_config_path(&st)?, &cfg)
}

#[tauri::command]
async fn list_servers(st: State<'_, Managed>) -> Result<Value, String> {
    let cfg = load(&st)?;
    let bridge = bridge_api::BridgeClient::new(&cfg.bridge_url, &cfg.token);
    let servers = bridge.list_servers().await?;
    serde_json::to_value(servers).map_err(|e| e.to_string())
}

#[tauri::command]
async fn server_start(
    app: AppHandle,
    st: State<'_, Managed>,
    name: Option<String>,
) -> Result<(), String> {
    {
        let g = st.server.lock().unwrap();
        if g.is_some() {
            return Err("服务端已在运行".to_string());
        }
    }
    let cfg = load(&st)?;
    let name = name
        .filter(|n| !n.trim().is_empty())
        .map(|n| n.trim().to_string())
        .unwrap_or_else(|| cfg.server_name.clone());
    let (tx, rx) = watch::channel(false);
    let task = tauri::async_runtime::spawn({
        let app = app.clone();
        let cfg = cfg.clone();
        let name = name.clone();
        async move {
            if let Err(e) = server_mode::run_server(app.clone(), cfg, name.clone(), rx).await {
                ev(&app, json!({"kind": "server", "event": "error", "message": e}));
                ev(&app, json!({"kind": "server", "event": "stopped", "message": "服务端已停止"}));
            }
        }
    });
    st.server.lock().unwrap().replace(ModeHandle {
        shutdown: tx,
        task,
        info: json!({ "name": name }),
    });
    Ok(())
}

#[tauri::command]
async fn server_stop(st: State<'_, Managed>) -> Result<(), String> {
    let handle = st.server.lock().unwrap().take();
    if let Some(h) = handle {
        let _ = h.shutdown.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), h.task).await;
    }
    Ok(())
}

#[tauri::command]
async fn client_start(
    app: AppHandle,
    st: State<'_, Managed>,
    server_id: String,
    server_name: Option<String>,
) -> Result<(), String> {
    {
        let g = st.client.lock().unwrap();
        if g.is_some() {
            return Err("客户端已在运行，请先断开".to_string());
        }
    }
    let cfg = load(&st)?;
    let server_name = server_name.unwrap_or_else(|| "服务端".to_string());
    let (tx, rx) = watch::channel(false);
    let info = json!({
        "server_id": server_id,
        "server_name": server_name,
    });
    let task = tauri::async_runtime::spawn({
        let app = app.clone();
        let cfg = cfg.clone();
        let server_id = info["server_id"].as_str().unwrap_or_default().to_string();
        let name = info["server_name"].as_str().unwrap_or_default().to_string();
        async move {
            if let Err(e) = client_mode::run_client(app.clone(), cfg, server_id, name, rx).await {
                ev(&app, json!({"kind": "client", "event": "error", "message": e}));
                ev(&app, json!({"kind": "client", "event": "stopped", "message": "已断开与服务端的连接"}));
            }
        }
    });
    st.client.lock().unwrap().replace(ModeHandle {
        shutdown: tx,
        task,
        info,
    });
    Ok(())
}

#[tauri::command]
async fn client_stop(st: State<'_, Managed>) -> Result<(), String> {
    let handle = st.client.lock().unwrap().take();
    if let Some(h) = handle {
        let _ = h.shutdown.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(3), h.task).await;
    }
    Ok(())
}

#[tauri::command]
async fn status(st: State<'_, Managed>) -> Result<Value, String> {
    let server = st
        .server
        .lock()
        .unwrap()
        .as_ref()
        .map(|h| json!({ "running": true, "info": h.info.clone() }));
    let client = st
        .client
        .lock()
        .unwrap()
        .as_ref()
        .map(|h| json!({ "running": true, "info": h.info.clone() }));
    Ok(json!({ "server": server, "client": client }))
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .manage(Managed {
            config_path: Mutex::new(None),
            server: Mutex::new(None),
            client: Mutex::new(None),
        })
        .invoke_handler(tauri::generate_handler![
            load_config,
            save_config,
            list_servers,
            server_start,
            server_stop,
            client_start,
            client_stop,
            status,
        ])
        .setup(|app| {
            let dir = app
                .path()
                .app_data_dir()
                .map_err(|e| format!("无法确定配置目录: {e}"))?;
            std::fs::create_dir_all(&dir).map_err(|e| format!("无法创建配置目录: {e}"))?;
            let managed = app.state::<Managed>();
            *managed.config_path.lock().unwrap() = Some(dir.join("config.json"));
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("运行 RelayNet 失败");
}
