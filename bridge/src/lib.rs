//! relay-bridge：运行在云服务器上的“搭桥者”。
//!
//! 职责：
//! 1. REST API：服务端注册、客户端查询服务列表并申请隧道；
//! 2. 控制面 WebSocket：服务端/客户端各维持一条长连接，桥转发“open/open_fail/shutdown”等消息；
//! 3. 数据面 WebSocket：每条被代理的连接对应一对数据通道（server 端与 client 端），
//!    两端都在 bridge 上会合后由 bridge 双向转发二进制帧。
//!
//! 客户端与服务端互不直连，均通过 bridge 中继，因此双方只要出网可达 bridge 即可。

use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use dashmap::DashMap;
use futures_util::{future::select, pin_mut, sink::SinkExt, stream::StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::sleep,
};
use tracing::{info, warn};
use uuid::Uuid;

/// 启动参数。
pub struct Options {
    pub listen: SocketAddr,
    pub token: Option<String>,
}

/// 启动并阻塞运行 bridge。
pub async fn run(opts: Options) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let state = new_state(opts.token);
    if state.token.is_none() {
        warn!("未设置访问令牌（--token 或 RELAY_BRIDGE_TOKEN），该搭桥服务对任何人开放");
    }
    let listener = TcpListener::bind(opts.listen).await?;
    info!(addr = %opts.listen, "relay-bridge listening (REST + WebSocket)");
    axum::serve(listener, app_router(state))
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    info!("received shutdown signal");
}

pub type ServerId = String;
pub type TunnelId = String;
pub type StreamId = String;
type Key = (ServerId, StreamId);

#[derive(Clone)]
struct ControlTx(mpsc::UnboundedSender<String>);

struct ServerEntry {
    name: String,
    created: Instant,
    control: Option<ControlTx>,
}

struct TunnelEntry {
    server_id: ServerId,
    client_name: String,
    #[allow(dead_code)]
    opened: Instant,
    control: Option<ControlTx>,
}

struct TicketRec {
    key: Key,
    created: Instant,
}

type DataSink = futures_util::stream::SplitSink<WebSocket, Message>;
type DataStream = futures_util::stream::SplitStream<WebSocket>;

enum DataEnd {
    Client { sink: DataSink, stream: DataStream },
    Server { sink: DataSink, stream: DataStream },
}

/// 共享状态。
pub struct AppState {
    servers: DashMap<ServerId, ServerEntry>,
    tunnels: DashMap<TunnelId, TunnelEntry>,
    /// 数据通道一端已就位、等待另一端。
    pending: DashMap<Key, DataEnd>,
    /// 流失败原因，客户端数据通道接入时下发。
    failed: DashMap<Key, (String, Instant)>,
    /// 流归属的隧道（用于断开时清理）。
    streams: DashMap<Key, TunnelId>,
    /// 已配对数据通道的终止开关。
    pairs: DashMap<Key, watch::Sender<bool>>,
    /// 服务端数据通道接入票据（一次性）。
    tickets: DashMap<String, TicketRec>,
    token: Option<String>,
    started: Instant,
}

/// 构造共享状态，并启动后台清理任务。
pub fn new_state(token: Option<String>) -> Arc<AppState> {
    let state = Arc::new(AppState {
        servers: DashMap::new(),
        tunnels: DashMap::new(),
        pending: DashMap::new(),
        failed: DashMap::new(),
        streams: DashMap::new(),
        pairs: DashMap::new(),
        tickets: DashMap::new(),
        token,
        started: Instant::now(),
    });
    let st = state.clone();
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(60)).await;
            let now = Instant::now();
            st.tickets
                .retain(|_, rec| now.duration_since(rec.created) < Duration::from_secs(120));
            st.failed
                .retain(|_, (_, t)| now.duration_since(*t) < Duration::from_secs(600));
        }
    });
    state
}

impl AppState {
    /// 令牌校验：支持 x-bridge-token 请求头或 ?token= 查询参数。
    fn authorized(&self, headers: &HeaderMap, query_token: Option<&str>) -> bool {
        match &self.token {
            None => true,
            Some(t) => {
                let from_header = headers
                    .get("x-bridge-token")
                    .and_then(|v| v.to_str().ok())
                    .map(|v| v == t)
                    .unwrap_or(false);
                from_header || query_token.map(|q| q == t).unwrap_or(false)
            }
        }
    }
}

/// 构造 HTTP/WebSocket 路由。
pub fn app_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/register", post(register))
        .route("/api/servers", get(list_servers))
        .route("/api/servers/{id}/unregister", post(unregister))
        .route("/api/connect", post(connect))
        .route("/ws/server", get(ws_server))
        .route("/ws/client", get(ws_client))
        .route("/ws/data", get(ws_data))
        .with_state(state)
}

// ---------------- REST ----------------

async fn health(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(json!({
        "ok": true,
        "name": "relay-bridge",
        "uptime_secs": st.started.elapsed().as_secs(),
        "servers": st.servers.len(),
        "tunnels": st.tunnels.len(),
    }))
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "error": "invalid token" })),
    )
        .into_response()
}

fn bad_request(msg: &str) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response()
}

#[derive(Deserialize)]
struct RegisterReq {
    name: Option<String>,
}

async fn register(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<RegisterReq>,
) -> Response {
    if !st.authorized(&headers, None) {
        return unauthorized();
    }
    let id = Uuid::new_v4().to_string();
    st.servers.insert(
        id.clone(),
        ServerEntry {
            name: body.name.unwrap_or_else(|| "未命名服务".to_string()),
            created: Instant::now(),
            control: None,
        },
    );
    info!(%id, "server registered");
    Json(json!({ "server_id": id })).into_response()
}

async fn unregister(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<ServerId>,
) -> Response {
    if !st.authorized(&headers, None) {
        return unauthorized();
    }
    cleanup_server(&st, &id).await;
    Json(json!({ "ok": true })).into_response()
}

#[derive(serde::Serialize)]
struct ServerDto {
    id: String,
    name: String,
    online: bool,
    clients: usize,
    since_secs: u64,
}

async fn list_servers(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if !st.authorized(&headers, None) {
        return unauthorized();
    }
    let servers: Vec<ServerDto> = st
        .servers
        .iter()
        .map(|r| {
            let clients = st
                .tunnels
                .iter()
                .filter(|t| t.server_id == *r.key() && t.control.is_some())
                .count();
            ServerDto {
                id: r.key().clone(),
                name: r.name.clone(),
                online: r.control.is_some(),
                clients,
                since_secs: r.created.elapsed().as_secs(),
            }
        })
        .collect();
    Json(json!({ "servers": servers })).into_response()
}

#[derive(Deserialize)]
struct ConnectReq {
    server_id: ServerId,
    client_name: Option<String>,
}

async fn connect(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<ConnectReq>,
) -> Response {
    if !st.authorized(&headers, None) {
        return unauthorized();
    }
    if !st.servers.contains_key(&body.server_id) {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "server not found" })),
        )
            .into_response();
    }
    let tid = Uuid::new_v4().to_string();
    let client_name = body.client_name.unwrap_or_else(|| "客户端".to_string());
    st.tunnels.insert(
        tid.clone(),
        TunnelEntry {
            server_id: body.server_id.clone(),
            client_name: client_name.clone(),
            opened: Instant::now(),
            control: None,
        },
    );
    if let Some(entry) = st.servers.get(&body.server_id) {
        if let Some(ctl) = &entry.control {
            let _ = ctl
                .0
                .send(json!({ "type": "client_connected", "name": client_name }).to_string());
        }
    }
    info!(%tid, server_id = %body.server_id, "tunnel created");
    Json(json!({ "tunnel_id": tid })).into_response()
}

// ---------------- 控制面 WebSocket ----------------

#[derive(Deserialize)]
struct ServerWsQuery {
    server_id: ServerId,
    token: Option<String>,
}

async fn ws_server(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ServerWsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    if !st.authorized(&headers, q.token.as_deref()) || !st.servers.contains_key(&q.server_id) {
        return (
            StatusCode::UNAUTHORIZED,
            "unknown server or invalid token",
        )
            .into_response();
    }
    let server_id = q.server_id.clone();
    ws.on_upgrade(move |socket| server_control_loop(st, server_id, socket))
}

async fn server_control_loop(st: Arc<AppState>, server_id: ServerId, socket: WebSocket) {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    if let Some(mut entry) = st.servers.get_mut(&server_id) {
        entry.control = Some(ControlTx(tx));
    }
    let (mut sink, mut stream) = socket.split();
    info!(%server_id, "server control connected");
    loop {
        tokio::select! {
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(t))) => handle_server_text(&st, &server_id, &t).await,
                    Some(Ok(Message::Ping(p))) => {
                        if sink.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
            Some(out) = rx.recv() => {
                if sink.send(Message::Text(out.into())).await.is_err() {
                    break;
                }
            }
            else => break,
        }
    }
    info!(%server_id, "server control disconnected");
    cleanup_server(&st, &server_id).await;
}

/// 处理服务端控制通道上行的消息（目前只有 open_fail）。
async fn handle_server_text(st: &Arc<AppState>, server_id: &str, text: &str) {
    let Ok(v) = serde_json::from_str::<Value>(text) else {
        return;
    };
    if v.get("type").and_then(Value::as_str) != Some("open_fail") {
        return;
    }
    let stream_id = match v.get("stream_id").and_then(Value::as_str) {
        Some(s) if !s.is_empty() => s.to_string(),
        _ => return,
    };
    let error = v
        .get("error")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    mark_failed(st, &(server_id.to_string(), stream_id), error).await;
}

#[derive(Deserialize)]
struct ClientWsQuery {
    tunnel_id: TunnelId,
    token: Option<String>,
}

async fn ws_client(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<ClientWsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    if !st.authorized(&headers, q.token.as_deref()) || !st.tunnels.contains_key(&q.tunnel_id) {
        return (
            StatusCode::UNAUTHORIZED,
            "unknown tunnel or invalid token",
        )
            .into_response();
    }
    let tunnel_id = q.tunnel_id.clone();
    ws.on_upgrade(move |socket| client_control_loop(st, tunnel_id, socket))
}

async fn client_control_loop(st: Arc<AppState>, tunnel_id: TunnelId, socket: WebSocket) {
    let server_id = st
        .tunnels
        .get(&tunnel_id)
        .map(|t| t.server_id.clone())
        .unwrap_or_default();
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    if let Some(mut t) = st.tunnels.get_mut(&tunnel_id) {
        t.control = Some(ControlTx(tx));
    }
    let (mut sink, mut stream) = socket.split();
    info!(%tunnel_id, %server_id, "client control connected");
    loop {
        tokio::select! {
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(t))) => {
                        handle_client_text(&st, &tunnel_id, &server_id, &t).await
                    }
                    Some(Ok(Message::Ping(p))) => {
                        if sink.send(Message::Pong(p)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(_)) => break,
                    _ => {}
                }
            }
            Some(out) = rx.recv() => {
                if sink.send(Message::Text(out.into())).await.is_err() {
                    break;
                }
            }
            else => break,
        }
    }
    info!(%tunnel_id, "client control disconnected");
    cleanup_client(&st, &tunnel_id).await;
}

/// 处理客户端控制通道上行的 open 请求：签发票据并转发给服务端控制通道。
async fn handle_client_text(st: &Arc<AppState>, tunnel_id: &str, server_id: &str, text: &str) {
    let Ok(v) = serde_json::from_str::<Value>(text) else {
        return;
    };
    if v.get("type").and_then(Value::as_str) != Some("open") {
        return;
    }
    let (Some(stream_id), Some(host), Some(port)) = (
        v.get("stream_id").and_then(Value::as_str),
        v.get("host").and_then(Value::as_str),
        v.get("port").and_then(Value::as_u64),
    ) else {
        return;
    };
    let key: Key = (server_id.to_string(), stream_id.to_string());
    if st.streams.contains_key(&key) || st.pairs.contains_key(&key) {
        return; // 重复请求
    }
    let server_ctl = st.servers.get(server_id).and_then(|e| e.control.clone());
    match server_ctl {
        Some(ctl) => {
            let ticket = Uuid::new_v4().to_string();
            st.tickets.insert(
                ticket.clone(),
                TicketRec {
                    key: key.clone(),
                    created: Instant::now(),
                },
            );
            st.streams.insert(key.clone(), tunnel_id.to_string());
            let msg = json!({
                "type": "open",
                "stream_id": stream_id,
                "ticket": &ticket,
                "host": host,
                "port": port,
            })
            .to_string();
            if ctl.0.send(msg).is_err() {
                st.tickets.remove(&ticket);
                mark_failed(st, &key, "server offline".to_string()).await;
            }
        }
        None => {
            mark_failed(st, &key, "server offline".to_string()).await;
        }
    }
}

// ---------------- 数据面 WebSocket ----------------

#[derive(Deserialize)]
struct DataWsQuery {
    role: String,
    stream_id: StreamId,
    ticket: Option<String>,
    tunnel_id: Option<TunnelId>,
    token: Option<String>,
}

async fn ws_data(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(q): Query<DataWsQuery>,
    ws: WebSocketUpgrade,
) -> Response {
    if !st.authorized(&headers, q.token.as_deref()) {
        return unauthorized();
    }
    match q.role.as_str() {
        "server" => {
            let Some(ticket) = q.ticket.clone() else {
                return bad_request("ticket required");
            };
            let Some((_, rec)) = st.tickets.remove(&ticket) else {
                return (StatusCode::GONE, "invalid ticket").into_response();
            };
            if rec.created.elapsed() > Duration::from_secs(120) {
                return (StatusCode::GONE, "ticket expired").into_response();
            }
            if st.pairs.contains_key(&rec.key) {
                return (StatusCode::CONFLICT, "stream already paired").into_response();
            }
            let key = rec.key;
            ws.on_upgrade(move |socket| async move {
                let (sink, stream) = socket.split();
                complete_attach(st, key, DataEnd::Server { sink, stream }).await;
            })
        }
        "client" => {
            let Some(tunnel_id) = q.tunnel_id.clone() else {
                return bad_request("tunnel_id required");
            };
            let Some(tunnel) = st.tunnels.get(&tunnel_id) else {
                return (StatusCode::UNAUTHORIZED, "unknown tunnel").into_response();
            };
            let key: Key = (tunnel.server_id.clone(), q.stream_id.clone());
            drop(tunnel);
            if st.pairs.contains_key(&key) {
                return (StatusCode::CONFLICT, "stream already paired").into_response();
            }
            // 已知失败：直接通过该通道下发失败原因。
            if let Some((_, (err, _))) = st.failed.remove(&key) {
                let msg = json!({ "ok": false, "error": err }).to_string();
                return ws.on_upgrade(move |socket| async move {
                    let (mut sink, _) = socket.split();
                    let _ = sink.send(Message::Text(msg.into())).await;
                    let _ = sink.close().await;
                });
            }
            ws.on_upgrade(move |socket| async move {
                let (sink, stream) = socket.split();
                complete_attach(st, key, DataEnd::Client { sink, stream }).await;
            })
        }
        _ => bad_request("unknown role"),
    }
}

fn is_client_end(end: &DataEnd) -> bool {
    matches!(end, DataEnd::Client { .. })
}

fn into_parts(end: DataEnd) -> (DataSink, DataStream) {
    match end {
        DataEnd::Client { sink, stream } => (sink, stream),
        DataEnd::Server { sink, stream } => (sink, stream),
    }
}

/// 数据通道一端接入：另一端已等待则配对，否则暂存并启动超时清理。
async fn complete_attach(st: Arc<AppState>, key: Key, end: DataEnd) {
    if let Some((_, other)) = st.pending.remove(&key) {
        let (client_end, server_end) = if is_client_end(&end) {
            (end, other)
        } else {
            (other, end)
        };
        let (mut cs, cr) = into_parts(client_end);
        let _ = cs
            .send(Message::Text(json!({ "ok": true }).to_string().into()))
            .await;
        let (ss, sr) = into_parts(server_end);
        pair_ends(st, key, cs, cr, ss, sr);
    } else {
        st.pending.insert(key.clone(), end);
        tokio::spawn(async move {
            sleep(Duration::from_secs(20)).await;
            if let Some((_, end)) = st.pending.remove(&key) {
                match end {
                    DataEnd::Client { mut sink, .. } => {
                        let _ = sink
                            .send(Message::Text(
                                json!({ "ok": false, "error": "open timeout" }).to_string().into(),
                            ))
                            .await;
                        let _ = sink.close().await;
                    }
                    DataEnd::Server { mut sink, .. } => {
                        let _ = sink.close().await;
                    }
                }
            }
        });
    }
}

/// 配对成功：告知客户端 ok，并启动双向转发。
fn pair_ends(
    st: Arc<AppState>,
    key: Key,
    cs: DataSink,
    cr: DataStream,
    ss: DataSink,
    sr: DataStream,
) {
    let (kill_tx, mut kill_rx) = watch::channel(false);
    st.pairs.insert(key.clone(), kill_tx);
    tokio::spawn(async move {
        let c2s = pump_binary(cr, ss);
        let s2c = pump_binary(sr, cs);
        pin_mut!(c2s, s2c);
        tokio::select! {
            _ = kill_rx.changed() => {}
            _ = select(c2s, s2c) => {}
        }
        st.pairs.remove(&key);
        info!(server = %key.0, stream = %key.1, "stream closed");
    });
}

/// 单向转发数据帧（二进制直通；文本帧仅用于配对前的控制信息，照样透传）。
async fn pump_binary<S, K>(mut from: S, mut to: K)
where
    S: futures_util::Stream<Item = Result<Message, axum::Error>> + Unpin,
    K: futures_util::Sink<Message, Error = axum::Error> + Unpin,
{
    while let Some(item) = from.next().await {
        match item {
            Ok(Message::Binary(b)) => {
                if to.send(Message::Binary(b)).await.is_err() {
                    break;
                }
            }
            Ok(Message::Text(t)) => {
                if to.send(Message::Text(t)).await.is_err() {
                    break;
                }
            }
            Ok(Message::Close(_)) => break,
            _ => {}
        }
    }
}

// ---------------- 清理 ----------------

/// 记录流失败原因；若客户端数据通道已在等待，立即下发失败并关闭。
async fn mark_failed(st: &Arc<AppState>, key: &Key, error: String) {
    st.failed.insert(key.clone(), (error.clone(), Instant::now()));
    if let Some((_, end)) = st.pending.remove(key) {
        if let DataEnd::Client { mut sink, .. } = end {
            let _ = sink
                .send(Message::Text(
                    json!({ "ok": false, "error": error }).to_string().into(),
                ))
                .await;
            let _ = sink.close().await;
        }
    }
}

async fn cleanup_server(st: &Arc<AppState>, server_id: &str) {
    if let Some((_, mut entry)) = st.servers.remove(server_id) {
        entry.control = None;
    }
    let tids: Vec<TunnelId> = st
        .tunnels
        .iter()
        .filter(|t| t.server_id == server_id)
        .map(|t| t.key().clone())
        .collect();
    for tid in tids {
        if let Some((_, t)) = st.tunnels.remove(&tid) {
            if let Some(ctl) = t.control {
                let _ = ctl
                    .0
                    .send(json!({ "type": "shutdown", "reason": "server offline" }).to_string());
                sleep(Duration::from_millis(150)).await;
            }
        }
    }
    let keys: Vec<Key> = st
        .streams
        .iter()
        .filter(|e| e.key().0 == server_id)
        .map(|e| e.key().clone())
        .collect();
    for k in keys {
        st.streams.remove(&k);
        st.failed.remove(&k);
        if let Some((_, end)) = st.pending.remove(&k) {
            let (mut sink, _) = into_parts(end);
            let _ = sink.close().await;
        }
        if let Some((_, kill)) = st.pairs.remove(&k) {
            let _ = kill.send(true);
        }
    }
    st.tickets.retain(|_, rec| rec.key.0 != server_id);
}

async fn cleanup_client(st: &Arc<AppState>, tunnel_id: &str) {
    let removed = st.tunnels.remove(tunnel_id);
    if let Some((_, t)) = removed {
        if let Some(ctl) = t.control {
            let _ = ctl
                .0
                .send(json!({ "type": "shutdown", "reason": "tunnel closed" }).to_string());
            sleep(Duration::from_millis(150)).await;
        }
        if let Some(entry) = st.servers.get(&t.server_id) {
            if let Some(ctl) = &entry.control {
                let _ = ctl.0.send(
                    json!({ "type": "client_disconnected", "name": t.client_name }).to_string(),
                );
            }
        }
        let keys: Vec<Key> = st
            .streams
            .iter()
            .filter(|e| *e.value() == tunnel_id)
            .map(|e| e.key().clone())
            .collect();
        for k in keys {
            st.streams.remove(&k);
            st.failed.remove(&k);
            if let Some((_, end)) = st.pending.remove(&k) {
                let (mut sink, _) = into_parts(end);
                let _ = sink.close().await;
            }
            if let Some((_, kill)) = st.pairs.remove(&k) {
                let _ = kill.send(true);
            }
        }
    }
}
