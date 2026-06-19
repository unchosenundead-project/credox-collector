# Этап 1: Сборка на стабильном Debian (glibc)
FROM rust:1.78-slim-bookworm AS builder
RUN apt-get update && apt-get install -y pkg-config libssl-dev gcc make && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cargo build --release

# Этап 2: Запуск в безопасной и быстрой среде Google Distroless
FROM gcr.io/distroless/cc-debian12
WORKDIR /app
COPY --from=builder /app/target/release/credox-collector .
CMD ["./credox-collector"]

