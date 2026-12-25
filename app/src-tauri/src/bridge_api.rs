//! bridge REST/WebSocket API 客户端封装。

use reqwest::Client;
use serde_json::Value;
use tokio_tungstenite::tungstenite::handshake::client::Request;

use crate::protocol::ServerInfoDto;

#[derive(Clone)]
pub struct BridgeClient {
    base: String,
    token: String,
    http: Client,
}

impl BridgeClient {
    pub fn new(base: &str, token: &str) -> Self {
        Self {
            base: base.trim_end_matches('/').to_string(),
            token: token.trim().to_string(),
            http: Client::new(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }

    async fn post(&self, path: &str, body: &Value) -> Result<Value, String> {
        let resp = self
            .http
            .post(self.url(path))
            .header("x-bridge-token", &self.token)
            .json(body)
            .send()
            .await
            .map_err(|e| format!("无法连接搭桥服务器: {e}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!("搭桥服务器返回 {status}: {text}"));
        }
        serde_json::from_str(&text).map_err(|e| format!("响应解析失败: {e}"))
    }

    async fn get(&self, path: &str) -> Result<Value, String> {
        let resp = self
            .http
            .get(self.url(path))
            .header("x-bridge-token", &self.token)
            .send()
            .await
            .map_err(|e| format!("无法连接搭桥服务器: {e}"))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(format!("搭桥服务器返回 {status}: {text}"));
        }
        serde_json::from_str(&text).map_err(|e| format!("响应解析失败: {e}"))
    }

    /// 注册为服务端，返回 server_id。
    pub async fn register(&self, name: &str) -> Result<String, String> {
        let v = self.post("/api/register", &serde_json::json!({ "name": name })).await?;
        v.get("server_id")
            .and_then(|s| s.as_str())
            .map(str::to_string)
            .ok_or_else(|| "注册响应缺少 server_id".to_string())
    }

    /// 注销服务端。
    pub async fn unregister(&self, server_id: &str) -> Result<(), String> {
        let _ = self
            .post(
                &format!("/api/servers/{server_id}/unregister"),
                &serde_json::json!({}),
            )
            .await?;
        Ok(())
    }

    /// 拉取可连接的服务端列表。
    pub async fn list_servers(&self) -> Result<Vec<ServerInfoDto>, String> {
        let v = self.get("/api/servers").await?;
        let list = v
            .get("servers")
            .cloned()
            .unwrap_or(serde_json::Value::Array(vec![]));
        serde_json::from_value(list).map_err(|e| format!("响应解析失败: {e}"))
    }

    /// 申请到某服务端的隧道，返回 tunnel_id。
    pub async fn connect(&self, server_id: &str, client_name: &str) -> Result<String, String> {
        let v = self
            .post(
                "/api/connect",
                &serde_json::json!({
                    "server_id": server_id,
                    "client_name": client_name,
                }),
            )
            .await?;
        v.get("tunnel_id")
            .and_then(|s| s.as_str())
            .map(str::to_string)
            .ok_or_else(|| "响应缺少 tunnel_id".to_string())
    }

    /// 将 REST 地址换算成 WebSocket 地址。
    pub fn ws_url(&self, path_and_query: &str) -> String {
        let rest = self
            .base
            .split_once("://")
            .map(|x| x.1)
            .unwrap_or(&self.base);
        if self.base.starts_with("https://") {
            format!("wss://{rest}{path_and_query}")
        } else {
            format!("ws://{rest}{path_and_query}")
        }
    }

    /// 构造带令牌头的 WebSocket 握手请求。
    pub fn ws_request(&self, url: &str) -> Result<Request, String> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest;
        let mut req = url
            .into_client_request()
            .map_err(|e| format!("无效的 WebSocket 地址: {e}"))?;
        if !self.token.is_empty() {
            let hv = tokio_tungstenite::tungstenite::http::HeaderValue::from_str(&self.token)
                .map_err(|_| "令牌包含非法字符".to_string())?;
            req.headers_mut().insert("x-bridge-token", hv);
        }
        Ok(req)
    }
}
