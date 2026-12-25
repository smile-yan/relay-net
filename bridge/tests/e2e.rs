//! 端到端测试：模拟“服务端 app”和“客户端 app”经 bridge 完成注册、建隧道、开流、双向转发。

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;


/// 从服务端控制通道读到一条 type=="open" 的消息（跳过 client_connected 等事件）。
async fn recv_open(s_ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) -> serde_json::Value {
    loop {
        let msg = s_ws.next().await.unwrap().unwrap();
        let v: Value = serde_json::from_str(&msg.into_text().unwrap()).unwrap();
        if v["type"] == "open" {
            return v;
        }
    }
}

async fn spawn_bridge(token: &str) -> std::net::SocketAddr {
    let state = relay_bridge::new_state(Some(token.to_string()));
    let router = relay_bridge::app_router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

#[tokio::test]
async fn e2e_register_connect_open_and_echo() {
    let addr = spawn_bridge("test-token").await;
    let base = format!("http://{addr}");
    let http = reqwest::Client::new();

    // 1. 服务端注册
    let resp = http
        .post(format!("{base}/api/register"))
        .header("x-bridge-token", "test-token")
        .json(&json!({"name": "s1"}))
        .send()
        .await
        .unwrap();
    assert!(resp.status().is_success());
    let server_id = resp
        .json::<Value>()
        .await
        .unwrap()["server_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. 服务端控制通道上线
    let (mut s_ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/server?server_id={server_id}&token=test-token"
    ))
    .await
    .unwrap();

    // 3. 客户端申请隧道并上线
    let resp = http
        .post(format!("{base}/api/connect"))
        .header("x-bridge-token", "test-token")
        .json(&json!({"server_id": server_id, "client_name": "c1"}))
        .send()
        .await
        .unwrap();
    let tunnel_id = resp
        .json::<Value>()
        .await
        .unwrap()["tunnel_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (mut c_ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/client?tunnel_id={tunnel_id}&token=test-token"
    ))
    .await
    .unwrap();

    // 4. 客户端请求打开到 example.com:443 的流
    c_ws.send(Message::Text(
        json!({"type":"open","stream_id":"st1","host":"example.com","port":443})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();

    // 5. 服务端收到 open（带一次性票据）
    let v = recv_open(&mut s_ws).await;
    assert_eq!(v["stream_id"], "st1");
    assert_eq!(v["host"], "example.com");
    let ticket = v["ticket"].as_str().unwrap().to_string();

    // 6. 服务端、客户端分别接入数据通道
    let (mut sd, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/data?role=server&ticket={ticket}&stream_id=st1&token=test-token"
    ))
    .await
    .unwrap();
    let (mut cd, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/data?role=client&tunnel_id={tunnel_id}&stream_id=st1&token=test-token"
    ))
    .await
    .unwrap();

    // 7. 客户端收到配对成功确认
    let ack = cd.next().await.unwrap().unwrap().into_text().unwrap();
    let ack: Value = serde_json::from_str(&ack).unwrap();
    assert_eq!(ack["ok"], true);

    // 8. 双向转发二进制数据
    cd.send(Message::Binary(b"ping".to_vec().into()))
        .await
        .unwrap();
    let m = sd.next().await.unwrap().unwrap();
    assert_eq!(m.into_data().as_ref(), b"ping");

    sd.send(Message::Binary(b"pong".to_vec().into()))
        .await
        .unwrap();
    let m = cd.next().await.unwrap().unwrap();
    assert_eq!(m.into_data().as_ref(), b"pong");
}

#[tokio::test]
async fn e2e_open_fail_is_delivered_to_client() {
    let addr = spawn_bridge("t2").await;
    let base = format!("http://{addr}");
    let http = reqwest::Client::new();

    let server_id = http
        .post(format!("{base}/api/register"))
        .header("x-bridge-token", "t2")
        .json(&json!({"name": "s"}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["server_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (mut s_ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/server?server_id={server_id}&token=t2"
    ))
    .await
    .unwrap();

    let tunnel_id = http
        .post(format!("{base}/api/connect"))
        .header("x-bridge-token", "t2")
        .json(&json!({"server_id": server_id}))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap()["tunnel_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (mut c_ws, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/client?tunnel_id={tunnel_id}&token=t2"
    ))
    .await
    .unwrap();

    c_ws.send(Message::Text(
        json!({"type":"open","stream_id":"x1","host":"1.2.3.4","port":80})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();

    // 服务端拒绝（例如目标被规则禁止）
    let _v = recv_open(&mut s_ws).await;
    s_ws.send(Message::Text(
        json!({"type":"open_fail","stream_id":"x1","error":"blocked by filter"}).to_string().into(),
    ))
    .await
    .unwrap();

    // 客户端数据通道接入后立即收到失败原因
    let (mut cd, _) = tokio_tungstenite::connect_async(format!(
        "ws://{addr}/ws/data?role=client&tunnel_id={tunnel_id}&stream_id=x1&token=t2"
    ))
    .await
    .unwrap();
    let m = cd.next().await.unwrap().unwrap().into_text().unwrap();
    let v: Value = serde_json::from_str(&m).unwrap();
    assert_eq!(v["ok"], false);
    assert_eq!(v["error"], "blocked by filter");
}
