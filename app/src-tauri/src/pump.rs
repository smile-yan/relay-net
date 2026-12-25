//! TCP 与 WebSocket 之间的双向数据转发。

use std::pin::Pin;
use std::sync::Arc;

use futures_util::{future::select, pin_mut, sink::SinkExt, stream::StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::{Error as WsError, Message as WsMessage};

pub type BoxWsSink = Pin<Box<dyn futures_util::Sink<WsMessage, Error = WsError> + Send>>;
pub type BoxWsStream = Pin<Box<dyn futures_util::Stream<Item = Result<WsMessage, WsError>> + Send>>;

/// 共享的控制通道发送端（服务端/客户端模式各自持有一个）。
pub type ControlSink = Arc<Mutex<BoxWsSink>>;

pub struct WsParts {
    pub sink: BoxWsSink,
    pub stream: BoxWsStream,
}

/// 将 WebSocketStream 拆箱为类型擦除的 sink/stream 对。
pub fn split_boxed<S>(ws: S) -> (BoxWsSink, BoxWsStream)
where
    S: futures_util::Stream<Item = Result<WsMessage, WsError>>
        + futures_util::Sink<WsMessage, Error = WsError>
        + Unpin
        + Send
        + 'static,
{
    let (sink, stream) = ws.split();
    (Box::pin(sink), Box::pin(stream))
}

/// 在一条 TCP 连接与一条 WebSocket 数据通道之间双向转发，直到任一侧关闭。
pub async fn pump_tcp_ws(tcp: TcpStream, parts: WsParts) {
    let (mut tr, mut tw) = tcp.into_split();
    let WsParts { mut sink, mut stream } = parts;

    let t2w = async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match tr.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    if sink
                        .send(WsMessage::Binary(buf[..n].to_vec().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        let _ = sink.close().await;
    };

    let w2t = async move {
        while let Some(item) = stream.next().await {
            match item {
                Ok(WsMessage::Binary(b)) => {
                    if tw.write_all(&b).await.is_err() {
                        break;
                    }
                }
                Ok(WsMessage::Close(_)) => break,
                Err(_) => break,
                _ => {}
            }
        }
        let _ = tw.shutdown().await;
    };

    pin_mut!(t2w, w2t);
    let _ = select(t2w, w2t).await;
}
