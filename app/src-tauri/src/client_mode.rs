//! 客户端模式：连接某个已注册的服务端，在本机开启本地代理。
//!
//! 本地应用 → 本地代理（SOCKS5/HTTP CONNECT）→ bridge → 服务端网络中的目标。

use std::sync::Arc;
use std::time::Duration;

use futures_util::{sink::SinkExt, stream::StreamExt};
use serde_json::json;
use tauri::{AppHandle, Emitter};
use tokio::sync::{watch, Mutex};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::bridge_api::BridgeClient;
use crate::config::AppConfig;
use crate::filter::Filter;
use crate::protocol::{ClientEvent, OpenAck, OpenMsg};
use crate::proxy::{run_proxy, TunnelFactory};
use crate::pump::{split_boxed, ControlSink, WsParts};

fn ev(app: &AppHandle, payload: serde_json::Value) {
    let _ = app.emit("relay-event", payload);
}

pub async fn run_client(
    app: AppHandle,
    cfg: AppConfig,
    server_id: String,
    server_name: String,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), String> {
    let bridge = BridgeClient::new(&cfg.bridge_url, &cfg.token);
    let filter = Filter::from_config(&cfg.filter)?;
    let client_name = if cfg.client_name.trim().is_empty() {
        "未命名客户端".to_string()
    } else {
        cfg.client_name.trim().to_string()
    };

    let tunnel_id = bridge
        .connect(&server_id, &client_name)
        .await
        .map_err(|e| format!("连接服务端失败: {e}"))?;
    ev(
        &app,
        json!({"kind": "client", "event": "connected", "server_id": server_id,
               "server_name": server_name, "tunnel_id": tunnel_id,
               "message": format!("已接入服务端「{server_name}」")}),
    );

    let url = bridge.ws_url(&format!("/ws/client?tunnel_id={tunnel_id}"));
    let req = bridge.ws_request(&url)?;
    let (ws, _) = connect_async(req)
        .await
        .map_err(|e| format!("控制通道连接失败: {e}"))?;
    let (sink, mut stream) = split_boxed(ws);
    let control: ControlSink = Arc::new(Mutex::new(sink));

    // 本地代理
    let (ptx, prx) = watch::channel(false);
    let factory = make_tunnel_factory(bridge.clone(), tunnel_id.clone(), filter, control.clone());
    let proxy_app = app.clone();
    let proxy_port = cfg.proxy_port;
    let proxy_task = tokio::spawn(async move {
        let _ = run_proxy(proxy_port, factory, prx, proxy_app).await;
    });

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            item = stream.next() => match item {
                Some(Ok(WsMessage::Text(t))) => match serde_json::from_str::<ClientEvent>(&t) {
                    Ok(ClientEvent::Shutdown { reason }) => {
                        ev(&app, json!({"kind": "client", "event": "error",
                                       "message": format!("搭桥服务器关闭了本隧道: {reason}")}));
                        break;
                    }
                    Ok(ClientEvent::Error { message }) => {
                        ev(&app, json!({"kind": "client", "event": "error", "message": message}))
                    }
                    _ => {}
                },
                Some(Ok(WsMessage::Close(_))) | None => {
                    ev(&app, json!({"kind": "client", "event": "error",
                                   "message": "控制通道已断开"}));
                    break;
                }
                Some(Err(_)) => break,
                _ => {}
            },
        }
    }

    // 停止本地代理，随后关闭控制通道，由 bridge 清理隧道与所有数据流。
    let _ = ptx.send(true);
    drop(control);
    drop(stream);
    let _ = tokio::time::timeout(Duration::from_secs(2), proxy_task).await;
    ev(
        &app,
        json!({"kind": "client", "event": "stopped", "message": "已断开与服务端的连接"}),
    );
    Ok(())
}

/// 生成“本地连接 → 远端隧道”的工厂：先发 open，再接入数据通道并等待确认。
fn make_tunnel_factory(
    bridge: BridgeClient,
    tunnel_id: String,
    filter: Filter,
    control: ControlSink,
) -> TunnelFactory {
    Arc::new(move |host: String, port: u16, _shutdown: watch::Receiver<bool>| {
        let bridge = bridge.clone();
        let tunnel_id = tunnel_id.clone();
        let filter = filter.clone();
        let control = control.clone();
        Box::pin(async move {
            filter.check_host(&host)?;
            let stream_id = uuid::Uuid::new_v4().to_string();
            let open = serde_json::to_string(&OpenMsg::new(stream_id.clone(), host, port))
                .map_err(|e| e.to_string())?;
            {
                let mut g = control.lock().await;
                g.send(WsMessage::Text(open.into()))
                    .await
                    .map_err(|_| "控制通道已断开".to_string())?;
            }

            let url = bridge.ws_url(&format!(
                "/ws/data?role=client&tunnel_id={tunnel_id}&stream_id={stream_id}"
            ));
            let req = bridge.ws_request(&url)?;
            let conn = tokio::time::timeout(Duration::from_secs(20), connect_async(req))
                .await
                .map_err(|_| "数据通道建立超时".to_string())?;
            let (ws, _) = conn.map_err(|e| format!("数据通道建立失败: {e}"))?;
            let (sink, mut stream) = split_boxed(ws);

            let ack = match tokio::time::timeout(Duration::from_secs(20), stream.next()).await {
                Ok(Some(Ok(WsMessage::Text(t)))) => serde_json::from_str::<OpenAck>(&t)
                    .unwrap_or(OpenAck {
                        ok: false,
                        error: Some("无效应答".to_string()),
                    }),
                _ => OpenAck {
                    ok: false,
                    error: Some("等待数据通道确认超时".to_string()),
                },
            };
            if !ack.ok {
                return Err(ack
                    .error
                    .unwrap_or_else(|| "服务端拒绝了该目标".to_string()));
            }
            Ok(WsParts { sink, stream })
        })
    })
}
