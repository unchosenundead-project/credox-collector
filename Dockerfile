# Используем самую свежую версию компилятора, чтобы прожевать новые стандарты экосистемы
FROM rust:1.88-slim-bookworm AS builder
RUN apt-get update && apt-get install -y pkg-config libssl-dev gcc make && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cargo build --release

FROM gcr.io/distroless/cc-debian12
WORKDIR /app
COPY --from=builder /app/target/release/credox-collector .
CMD ["./credox-collector"]
