use std::net::SocketAddr;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(
    name = "relay-bridge",
    version,
    about = "relay-bridge：网络中转搭桥服务端（注册/发现 + WebSocket 中继）"
)]
struct Cli {
    /// 监听地址（HTTP REST + WebSocket 同端口）
    #[arg(long, default_value = "0.0.0.0:9700")]
    listen: SocketAddr,

    /// 访问令牌（也可用环境变量 RELAY_BRIDGE_TOKEN）；不设置则对任何人开放
    #[arg(long, env = "RELAY_BRIDGE_TOKEN")]
    token: Option<String>,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(e) = relay_bridge::run(relay_bridge::Options {
        listen: cli.listen,
        token: cli.token,
    })
    .await
    {
        eprintln!("relay-bridge 启动失败: {e}");
        std::process::exit(1);
    }
}
