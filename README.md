# Rust WebSocket Chat

Servidor de chat em tempo real escrito em Rust, com Tokio e WebSocket. Várias conexões podem participar de uma sala global; as mensagens são distribuídas por um canal broadcast no modelo Pub/Sub.

## Funcionalidades

- Entrada com apelido único e notificações de entrada e saída.
- Mensagens de até 500 caracteres.
- `/usuarios` lista as pessoas conectadas e `/sair` encerra a conexão.
- Interface web em `src/frontend/index.html`.

## Executar

Instale o toolchain Rust e, na raiz do repositório, rode:

```sh
cargo run
```

O servidor usa `127.0.0.1:8080` por padrão. Abra `src/frontend/index.html` no navegador para conectar a interface. O chat atual usa uma sala única; apelidos não criam salas separadas.
