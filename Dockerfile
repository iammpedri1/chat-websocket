# Etapa 1: compila o servidor Rust
FROM rust:1-slim AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

# Etapa 2: imagem final pequena, só com o binário
# (página, estilo e script já vão embutidos nele)
FROM debian:bookworm-slim
RUN useradd --create-home --uid 10001 chat
COPY --from=build /app/target/release/chat-websocket /usr/local/bin/chat-websocket
USER chat
# A hospedagem informa a porta em PORT; o servidor lê essa variável.
EXPOSE 8080
CMD ["chat-websocket"]
