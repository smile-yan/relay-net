//! 与 bridge 通信的协议定义。

use serde::{Deserialize, Serialize};

/// 服务端列表 DTO（bridge /api/servers 返回项）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerInfoDto {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub online: bool,
    #[serde(default)]
    pub clients: usize,
}

/// 客户端 → bridge：请求打开一条到 host:port 的流。
#[derive(Debug, Serialize)]
pub struct OpenMsg {
    #[serde(rename = "type")]
    pub ty: &'static str,
    pub stream_id: String,
    pub host: String,
    pub port: u16,
}

impl OpenMsg {
    pub fn new(stream_id: String, host: String, port: u16) -> Self {
        Self {
            ty: "open",
            stream_id,
            host,
            port,
        }
    }
}

/// bridge → 服务端 的控制面消息。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerEvent {
    Open {
        stream_id: String,
        ticket: String,
        host: String,
        #[serde(default)]
        port: u16,
    },
    OpenFail {
        stream_id: String,
        error: String,
    },
    Shutdown {
        #[serde(default)]
        reason: String,
    },
    ClientConnected {
        name: String,
    },
    ClientDisconnected {
        name: String,
    },
    Error {
        message: String,
    },
}

/// bridge → 客户端 的控制面消息。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientEvent {
    Shutdown {
        #[serde(default)]
        reason: String,
    },
    Error {
        message: String,
    },
}

/// 数据通道建立后，bridge 注入的第一个文本帧。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenAck {
    #[serde(default)]
    pub ok: bool,
    #[serde(default)]
    pub error: Option<String>,
}
