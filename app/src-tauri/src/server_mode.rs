//! 服务端模式：向 bridge 注册，等待客户端经 bridge 发起的“开流”请求，
//! 校验规则后在本地网络中连接目标并转发数据。

use std::sync::Arc;
use std::time::Duration;

use futures_util::{sink::SinkExt, stream::StreamExt};
use serde_json::json;
use tauri::{AppHandle, Emitter};
use tokio::net::TcpStream;
use tokio::sync::{watch, Mutex};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::bridge_api::BridgeClient;
use crate::config::AppConfig;
use crate::filter::Filter;
use crate::protocol::{OpenAck, ServerEvent};
use crate::pump::{split_boxed, pump_tcp_ws, ControlSink};

fn ev(app: &AppHandle, payload: serde_json::Value) {
    let _ = app.emit("relay-event", payload);
}

async fn send_control(sink: &ControlSink, msg: &ServerEvent) {
    if let Ok(text) = serde_json::to_string(msg) {
        let mut g = sink.lock().await;
        let _ = g.send(WsMessage::Text(text.into())).await;
    }
}

pub async fn run_server(
    app: AppHandle,
    cfg: AppConfig,
    server_name: String,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), String> {
    let bridge = BridgeClient::new(&cfg.bridge_url, &cfg.token);
    let filter = Filter::from_config(&cfg.filter)?;

    let server_id = bridge
        .register(&server_name)
        .await
        .map_err(|e| format!("注册失败: {e}"))?;
    ev(
        &app,
        json!({"kind": "server", "event": "registered", "server_id": server_id,
               "message": format!("已在搭桥服务器注册服务「{server_name}」")}),
    );

    let url = bridge.ws_url(&format!("/ws/server?server_id={server_id}"));
    let req = bridge.ws_request(&url)?;
    let (ws, _) = connect_async(req)
        .await
        .map_err(|e| format!("控制通道连接失败: {e}"))?;
    ev(
        &app,
        json!({"kind": "server", "event": "online",
               "message": "服务端已上线，等待客户端接入"}),
    );

    let (sink, mut stream) = split_boxed(ws);
    let control: ControlSink = Arc::new(Mutex::new(sink));

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            item = stream.next() => match item {
                Some(Ok(WsMessage::Text(t))) => {
                    match serde_json::from_str::<ServerEvent>(&t) {
                        Ok(ServerEvent::Open { stream_id, ticket, host, port }) => {
                            let control = control.clone();
                            let app = app.clone();
                            let filter = filter.clone();
                            let bridge = bridge.clone();
                            tokio::spawn(async move {
                                handle_inbound_stream(
                                    app, filter, bridge, control, stream_id, ticket, host, port,
                                )
                                .await;
                            });
                        }
                        Ok(ServerEvent::Shutdown { reason }) => {
                            ev(&app, json!({"kind": "server", "event": "error",
                                           "message": format!("搭桥服务器关闭了本服务: {reason}")}));
                            break;
                        }
                        Ok(ServerEvent::ClientConnected { name }) => ev(
                            &app,
                            json!({"kind": "server", "event": "client_connected",
                                   "message": format!("客户端「{name}」已连接")}),
                        ),
                        Ok(ServerEvent::ClientDisconnected { name }) => ev(
                            &app,
                            json!({"kind": "server", "event": "client_disconnected",
                                   "message": format!("客户端「{name}」已断开")}),
                        ),
                        Ok(ServerEvent::Error { message }) => {
                            ev(&app, json!({"kind": "server", "event": "error", "message": message}))
                        }
                        _ => {}
                    }
                }
                Some(Ok(WsMessage::Close(_))) | None => {
                    ev(&app, json!({"kind": "server", "event": "error",
                                   "message": "与搭桥服务器的控制通道已断开"}));
                    break;
                }
                Some(Err(_)) => {
                    ev(&app, json!({"kind": "server", "event": "error", "message": "控制通道出错"}));
                    break;
                }
                _ => {}
            },
        }
    }

    let _ = bridge.unregister(&server_id).await;
    ev(
        &app,
        json!({"kind": "server", "event": "stopped", "message": "服务端已停止"}),
    );
    Ok(())
}

async fn reject(
    control: &ControlSink,
    app: &AppHandle,
    stream_id: &str,
    target: &str,
    error: String,
) {
    send_control(
        control,
        &ServerEvent::OpenFail {
            stream_id: stream_id.to_string(),
            error: error.clone(),
        },
    )
    .await;
    ev(
        app,
        json!({"kind": "stream", "event": "rejected", "target": target, "via": "server", "message": error}),
    );
}

async fn handle_inbound_stream(
    app: AppHandle,
    filter: Filter,
    bridge: BridgeClient,
    control: ControlSink,
    stream_id: String,
    ticket: String,
    host: String,
    port: u16,
) {
    let target = format!("{host}:{port}");

    if let Err(e) = filter.check_host(&host) {
        reject(&control, &app, &stream_id, &target, e).await;
        return;
    }
    let addr = match filter.resolve(&host, port).await {
        Ok(a) => a,
        Err(e) => {
            reject(&control, &app, &stream_id, &target, e).await;
            return;
        }
    };
    let tcp = match tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(addr)).await {
        Ok(Ok(t)) => t,
        Ok(Err(e)) => {
            reject(&control, &app, &stream_id, &target, format!("连接目标失败: {e}")).await;
            return;
        }
        Err(_) => {
            reject(&control, &app, &stream_id, &target, "连接目标超时".to_string()).await;
            return;
        }
    };

    let url = bridge.ws_url(&format!(
        "/ws/data?role=server&ticket={ticket}&stream_id={stream_id}"
    ));
    let req = match bridge.ws_request(&url) {
        Ok(r) => r,
        Err(e) => {
            reject(&control, &app, &stream_id, &target, e).await;
            return;
        }
    };
    let (ws, _) = match connect_async(req).await {
        Ok(x) => x,
        Err(e) => {
            reject(
                &control,
                &app,
                &stream_id,
                &target,
                format!("数据通道建立失败: {e}"),
            )
            .await;
            return;
        }
    };
    let (sink, mut stream) = split_boxed(ws);

    // bridge 会在配对成功后注入 {"ok":true}
    let ack = match tokio::time::timeout(Duration::from_secs(15), stream.next()).await {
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
        reject(
            &control,
            &app,
            &stream_id,
            &target,
            ack.error.unwrap_or_else(|| "数据通道被拒绝".to_string()),
        )
        .await;
        return;
    }

    ev(
        &app,
        json!({"kind": "stream", "event": "opened", "target": target, "via": "server",
               "message": "已为客户端建立到目标的连接"}),
    );
    pump_tcp_ws(tcp, crate::pump::WsParts { sink, stream }).await;
    ev(
        &app,
        json!({"kind": "stream", "event": "closed", "target": target, "via": "server",
               "message": "连接已关闭"}),
    );
}
