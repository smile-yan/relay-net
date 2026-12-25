//! 本地代理：单端口同时支持 SOCKS5 与 HTTP CONNECT（按首字节自动识别）。
//!
//! 每条入站连接由 `TunnelFactory` 打开一条经 bridge 到对端的隧道，
//! 成功后回复客户端并进入数据转发。

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use serde_json::json;
use tauri::{AppHandle, Emitter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use crate::pump::{pump_tcp_ws, WsParts};

pub type TunnelFactory = Arc<
    dyn Fn(String, u16, watch::Receiver<bool>) -> Pin<Box<dyn Future<Output = Result<WsParts, String>> + Send>>
        + Send
        + Sync,
>;

#[derive(Debug, Clone)]
pub struct Target {
    pub host: String,
    pub port: u16,
}

fn ev(app: &AppHandle, payload: serde_json::Value) {
    let _ = app.emit("relay-event", payload);
}

/// 监听本地端口，直到收到 shutdown。
pub async fn run_proxy(
    port: u16,
    factory: TunnelFactory,
    mut shutdown: watch::Receiver<bool>,
    app: AppHandle,
) -> Result<(), String> {
    let listener = TcpListener::bind(("127.0.0.1", port))
        .await
        .map_err(|e| format!("本地代理监听 127.0.0.1:{port} 失败: {e}"))?;
    let local_port = listener.local_addr().map_err(|e| e.to_string())?.port();
    ev(
        &app,
        json!({"kind": "proxy", "event": "listening", "port": local_port,
               "message": format!("本地代理已启动（SOCKS5 / HTTP CONNECT）: 127.0.0.1:{local_port}")}),
    );
    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            res = listener.accept() => {
                let Ok((stream, _)) = res else { continue };
                let factory = factory.clone();
                let app = app.clone();
                let mut rx = shutdown.clone();
                tokio::spawn(async move {
                    let _ = handle_conn(stream, factory, &mut rx, &app).await;
                });
            }
        }
    }
    ev(
        &app,
        json!({"kind": "proxy", "event": "stopped", "message": "本地代理已停止"}),
    );
    Ok(())
}

async fn handle_conn(
    mut stream: TcpStream,
    factory: TunnelFactory,
    shutdown: &mut watch::Receiver<bool>,
    app: &AppHandle,
) -> Result<(), String> {
    let first = tokio::time::timeout(Duration::from_secs(10), read_one_byte(&mut stream))
        .await
        .map_err(|_| "读取握手数据超时".to_string())??;
    let is_socks = first == 0x05;
    let target = if is_socks {
        socks5_handshake(&mut stream).await?
    } else {
        http_connect(&mut stream, first).await?
    };
    let target_s = format!("{}:{}", target.host, target.port);

    let parts = match factory(target.host.clone(), target.port, shutdown.clone()).await {
        Ok(p) => p,
        Err(e) => {
            if is_socks {
                let _ = socks5_reply(&mut stream, 0x05).await;
            } else {
                let _ = stream
                    .write_all(b"HTTP/1.1 502 Bad Gateway\r\nConnection: close\r\n\r\n")
                    .await;
            }
            ev(
                app,
                json!({"kind": "stream", "event": "rejected", "target": target_s, "via": "client",
                       "message": format!("目标被本地规则或服务端拒绝: {e}")}),
            );
            return Err(e);
        }
    };

    if is_socks {
        socks5_reply(&mut stream, 0x00).await?;
    } else {
        stream
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await
            .map_err(|e| e.to_string())?;
    }
    ev(
        app,
        json!({"kind": "stream", "event": "opened", "target": target_s, "via": "client",
               "message": "已通过服务端网络建立连接"}),
    );
    pump_tcp_ws(stream, parts).await;
    ev(
        app,
        json!({"kind": "stream", "event": "closed", "target": target_s, "via": "client",
               "message": "连接已关闭"}),
    );
    Ok(())
}

async fn read_one_byte(s: &mut TcpStream) -> Result<u8, String> {
    let mut b = [0u8; 1];
    s.read_exact(&mut b)
        .await
        .map_err(|e| format!("读取失败: {e}"))?;
    Ok(b[0])
}

async fn read_exact(s: &mut TcpStream, n: usize) -> Result<Vec<u8>, String> {
    let mut buf = vec![0u8; n];
    s.read_exact(&mut buf)
        .await
        .map_err(|e| format!("读取失败: {e}"))?;
    Ok(buf)
}

async fn socks5_handshake(s: &mut TcpStream) -> Result<Target, String> {
    let nmethods = read_one_byte(s).await?;
    let methods = read_exact(s, nmethods as usize).await?;
    if !methods.contains(&0x00) {
        let _ = s.write_all(&[0x05, 0xff]).await;
        return Err("SOCKS5 客户端不支持免认证方式".to_string());
    }
    s.write_all(&[0x05, 0x00])
        .await
        .map_err(|e| e.to_string())?;

    let ver = read_one_byte(s).await?;
    if ver != 0x05 {
        return Err("SOCKS5 版本错误".to_string());
    }
    let cmd = read_one_byte(s).await?;
    if cmd != 0x01 {
        let _ = socks5_reply(s, 0x07).await;
        return Err("仅支持 CONNECT 命令".to_string());
    }
    let _rsv = read_one_byte(s).await?;
    let atyp = read_one_byte(s).await?;
    let host = match atyp {
        0x01 => {
            let b = read_exact(s, 4).await?;
            std::net::Ipv4Addr::new(b[0], b[1], b[2], b[3]).to_string()
        }
        0x03 => {
            let len = read_one_byte(s).await? as usize;
            let b = read_exact(s, len).await?;
            String::from_utf8(b).map_err(|_| "无效域名".to_string())?
        }
        0x04 => {
            let b = read_exact(s, 16).await?;
            let mut o = [0u8; 16];
            o.copy_from_slice(&b);
            std::net::Ipv6Addr::from(o).to_string()
        }
        _ => {
            let _ = socks5_reply(s, 0x08).await;
            return Err("不支持的地址类型".to_string());
        }
    };
    let pb = read_exact(s, 2).await?;
    let port = u16::from_be_bytes([pb[0], pb[1]]);
    Ok(Target { host, port })
}

async fn socks5_reply(s: &mut TcpStream, rep: u8) -> Result<(), String> {
    s.write_all(&[0x05, rep, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
        .await
        .map_err(|e| e.to_string())
}

async fn http_connect(s: &mut TcpStream, first: u8) -> Result<Target, String> {
    let mut head = vec![first];
    let mut buf = [0u8; 512];
    while !head.ends_with(b"\r\n\r\n") {
        if head.len() > 16384 {
            return Err("HTTP 头过大".to_string());
        }
        let n = s.read(&mut buf).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Err("连接在发送完整请求前已关闭".to_string());
        }
        head.extend_from_slice(&buf[..n]);
    }
    let text = String::from_utf8_lossy(&head);
    let line = text.lines().next().ok_or_else(|| "空请求".to_string())?;
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    if method != "CONNECT" {
        let _ = s
            .write_all(b"HTTP/1.1 405 Method Not Allowed\r\nConnection: close\r\n\r\n")
            .await;
        return Err("仅支持 HTTP CONNECT（明文 HTTP 请使用 SOCKS5）".to_string());
    }
    let authority = parts.next().ok_or_else(|| "缺少目标地址".to_string())?;
    parse_authority(authority)
}

fn parse_authority(a: &str) -> Result<Target, String> {
    let a = a.trim();
    if let Some(rest) = a.strip_prefix('[') {
        let (host, port) = rest
            .split_once("]:")
            .ok_or_else(|| "无效的 [IPv6]:端口 格式".to_string())?;
        let port: u16 = port.parse().map_err(|_| "端口无效".to_string())?;
        Ok(Target {
            host: host.to_string(),
            port,
        })
    } else {
        let (host, port) = a
            .rsplit_once(':')
            .ok_or_else(|| "目标需为 host:port 格式".to_string())?;
        let port: u16 = port.parse().map_err(|_| "端口无效".to_string())?;
        Ok(Target {
            host: host.to_string(),
            port,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::parse_authority;

    #[test]
    fn authority_parsing() {
        let t = parse_authority("example.com:443").unwrap();
        assert_eq!(t.host, "example.com");
        assert_eq!(t.port, 443);

        let t = parse_authority("[2001:db8::1]:8080").unwrap();
        assert_eq!(t.host, "2001:db8::1");
        assert_eq!(t.port, 8080);

        assert!(parse_authority("no-port").is_err());
        assert!(parse_authority("host:abc").is_err());
    }
}
