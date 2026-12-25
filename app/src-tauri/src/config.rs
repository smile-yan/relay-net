//! 应用配置（持久化到 app_data_dir/config.json）。

use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::filter::FilterConfig;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    /// bridge 地址，例如 http://1.2.3.4:9700 或 https://relay.example.com
    pub bridge_url: String,
    /// 与 bridge 一致的访问令牌
    pub token: String,
    /// 作为服务端注册时展示的名称
    pub server_name: String,
    /// 作为客户端连接时展示的名称
    pub client_name: String,
    /// 本地代理监听端口（0 表示随机）
    pub proxy_port: u16,
    /// 代理规则
    pub filter: FilterConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            bridge_url: "http://127.0.0.1:9700".to_string(),
            token: String::new(),
            server_name: "我的服务".to_string(),
            client_name: format!(
                "设备-{}",
                std::env::var("USER")
                    .or_else(|_| std::env::var("USERNAME"))
                    .unwrap_or_else(|_| "user".to_string())
            ),
            proxy_port: 11080,
            filter: FilterConfig::default(),
        }
    }
}

pub fn load(path: &Path) -> Result<AppConfig, String> {
    match std::fs::read_to_string(path) {
        Ok(text) => serde_json::from_str(&text).map_err(|e| format!("配置文件解析失败: {e}")),
        Err(_) => Ok(AppConfig::default()),
    }
}

pub fn save(path: &Path, cfg: &AppConfig) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("创建配置目录失败: {e}"))?;
    }
    let text = serde_json::to_string_pretty(cfg).map_err(|e| e.to_string())?;
    std::fs::write(path, text).map_err(|e| format!("写入配置失败: {e}"))
}
