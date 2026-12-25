# 仅构建 bridge 二进制（多阶段）
FROM rust:1-bookworm AS builder
WORKDIR /src
COPY Cargo.toml ./
COPY bridge ./bridge
# 独立构建 bridge，避免拉取 Tauri 桌面端依赖
RUN cd bridge && cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/bridge/target/release/relay-bridge /usr/local/bin/relay-bridge
EXPOSE 9700
ENTRYPOINT ["relay-bridge"]
CMD ["--listen", "0.0.0.0:9700"]
