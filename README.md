# Chat

[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-blue.svg)](LICENSE)

Sala de conversa em tempo real para trocar mensagens com apelidos, sem cadastro.

## Demonstração

![Demonstração do projeto](docs/demo.svg)

## Funcionalidades

- Apelido único para cada pessoa; apelido em uso é recusado
- Aviso na conversa quando alguém entra ou sai
- Lista de quem está na sala com `/usuarios`
- Mensagens com horário e nome de quem enviou

## Como executar

Precisa do Rust instalado (edição 2024, sem versão fixada no projeto).

```sh
git clone https://github.com/iammpedri1/chat-websocket.git
cd chat-websocket
cargo run
```

Depois, abra `src/frontend/index.html` no navegador e escolha um apelido.

## Uso

Ana e Bruno estão na sala; Ana envia "Oi, Bruno! Tudo bem?" e a mensagem aparece na janela do Bruno com o horário e o nome dela.

## Licença

Este projeto está sob a licença MIT. Veja o arquivo [LICENSE](LICENSE).
