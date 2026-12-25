# RelayNet — 网络中转工具

基于 **Tauri 2**（桌面端 + 移动端）与 **Rust CLI** 的网络中转（内网穿透 / 代理中继）工具：

- **`relay-bridge`**：运行在云服务器上的“搭桥者”二进制。提供注册/发现 API，并在客户端与服务端之间中继数据。
- **RelayNet App**：Tauri 2 应用，可切换两种角色：
  - **服务端**：向 bridge 注册，把自己所在网络开放给已连接的客户端（受规则约束）；
  - **客户端**：从 bridge 拉取服务列表，连接某个服务端，在本机开启本地代理
    （**SOCKS5 / HTTP CONNECT 同端口自动识别**），流量经 bridge 转发到服务端网络。

```
┌────────────┐   控制面/数据面 WS    ┌───────────────┐   控制面/数据面 WS    ┌────────────┐
│ 客户端 App │ ◄──────────────────► │ relay-bridge  │ ◄──────────────────► │ 服务端 App │
│ (本地代理) │   （互不直连，均出网    │  (云服务器)    │     中继所有流量）      │ (连接目标)  │
└────────────┘    可达 bridge 即可）  └───────────────┘                      └────────────┘
```

## 目录结构

```
relay-net/
├── bridge/                 # Rust CLI：搭桥服务端
│   ├── src/lib.rs          #  REST + WebSocket 中继核心
│   ├── src/main.rs         #  CLI 入口（clap）
│   ├── tests/e2e.rs        #  端到端测试
│   └── Dockerfile
└── app/
    ├── ui/                 # 纯 HTML/JS 前端（无需 node 构建）
    └── src-tauri/          # Tauri 2 应用
        └── src/
            ├── filter.rs   # 允许/禁止 网段(CIDR)与域名 规则
            ├── proxy.rs    # 本地 SOCKS5 + HTTP CONNECT 代理
            ├── server_mode.rs  # 服务端模式
            ├── client_mode.rs  # 客户端模式
            └── bridge_api.rs   # bridge REST/WS 客户端
```

## 快速开始

### 1. 运行 bridge（云服务器）

```bash
cd relay-net
cargo build --release -p relay-bridge
./target/release/relay-bridge --listen 0.0.0.0:9700 --token '换成强随机令牌'
```

或使用 Docker：

```bash
docker build -f bridge/Dockerfile -t relay-bridge .
docker run -d --name relay-bridge -p 9700:9700 -e RELAY_BRIDGE_TOKEN='换成强随机令牌' relay-bridge
```

### 2. 运行 App（桌面开发）

```bash
cargo install tauri-cli --version '^2'   # 或使用 npm i -g @tauri-apps/cli@^2
cd relay-net/app
cargo tauri dev
```

在界面里：

1. 顶部填入 bridge 地址（`http://服务器IP:9700`）与令牌，保存；
2. **作为服务端**：填服务名称 → 启动服务；
3. **另一台设备作为客户端**：打开“作为客户端”页 → 刷新服务列表 → 连接；
4. 把浏览器 / 应用的代理指向 `127.0.0.1:11080`（SOCKS5 或 HTTP CONNECT 均可），
   流量即经客户端 → bridge → 服务端 → 目标。

### 3. 代理规则

“代理规则”页签中，服务端与客户端都配置四张列表（每行一条，留空不限制）：

| 列表 | 示例 | 说明 |
|---|---|---|
| 允许的网段 | `10.0.0.0/8` | CIDR；非空时目标解析结果必须落在其中 |
| 禁止的网段 | `169.254.0.0/16` | 命中即拒绝 |
| 允许的域名 | `example.com`、`*.corp.local` | `example.com` 含子域名 |
| 禁止的域名 | `bad.example.com` | 命中即拒绝 |

判定顺序：**先禁止、后允许**。客户端在发起请求时校验一次；服务端在 DNS 解析出目标 IP 后，
还会按网段规则再校验一次，因此也能控制“域名解析出来的 IP”。

规则在**下次**启动服务/连接时生效。

## 云服务器部署建议

### systemd

```ini
# /etc/systemd/system/relay-bridge.service
[Unit]
Description=RelayNet bridge
After=network.target

[Service]
ExecStart=/usr/local/bin/relay-bridge --listen 0.0.0.0:9700
Environment=RELAY_BRIDGE_TOKEN=换成强随机令牌
Restart=always
RestartSec=2
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
```

### TLS（强烈建议）

bridge 本身只监听明文 HTTP/WS。公网部署时请在其前面套一层反向代理终结 TLS，
App 端把地址填成 `https://...` 即可（内部会自动改用 `wss://`）：

```caddyfile
relay.example.com {
    reverse_proxy 127.0.0.1:9700
}
```

### 安全说明

- **务必设置 `--token`**（或 `RELAY_BRIDGE_TOKEN`），否则任何人都能注册/连接；
- 令牌只用于接入控制，不加密流量本体——生产使用请搭配 TLS；
- 服务端模式等于把本机网络对外开放，请配合代理规则收紧允许范围；
- bridge 会记录注册、隧道、流打开/关闭日志，便于审计。

## 移动端构建（Android / iOS）

App 端代码全部在 Rust + WebView 中，天然支持移动端。首次构建前需要初始化移动工程：

```bash
cd relay-net/app
cargo tauri android init    # 需要 Android SDK + NDK
cargo tauri ios init        # 需要 macOS + Xcode
cargo tauri android dev     # 或 cargo tauri ios dev
```

> 本地代理监听 `127.0.0.1`，手机上的其他 App 只要把代理设置为 `127.0.0.1:<端口>` 即可使用。

## 发布（CI 流水线）

推送 `v*` tag 即触发 GitHub Actions 自动构建并上传安装包到该 tag 的 Release：

```bash
git tag v0.1.0
git push origin v0.1.0
```

产物一览：

| 平台 | 产物 | 说明 |
|---|---|---|
| macOS | DMG（通用二进制，Apple Silicon + Intel） | `macos-latest` 构建 |
| Windows | MSI + NSIS 安装包（x64） | `windows-latest` 构建 |
| Linux | DEB + AppImage（x64） | `ubuntu-22.04` 构建 |
| Android | Universal APK（四 ABI 合一） | **debug 签名**，可直接安装 |
| iOS | 未签名 IPA | 需自行签名后才可安装 |

> iOS 签名：本地有 Apple 开发者账号时可执行 `cargo tauri ios build`（去掉 `--no-sign`）生成可安装包。

## 开发与测试

```bash
cargo test -p relay-bridge   # bridge 端到端测试（注册/建隧道/开流/双向转发/失败下发）
cargo test -p relay-app      # 代理规则单元测试
cargo check --workspace
```

## 已知限制

- 本地代理仅支持 SOCKS5 CONNECT 与 HTTP CONNECT（不支持明文 HTTP 绝对路径转发，浏览器访问 http:// 站点请走 SOCKS5）；
- 单条流在一端关闭即整流关闭（未实现半关闭语义），对常规代理场景足够；
- 规则修改需重启对应模式生效。
