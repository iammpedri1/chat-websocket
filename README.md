# Chat

[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-blue.svg)](LICENSE)

Sala de conversa em tempo real para trocar mensagens com seu nome, sem cadastro.

## Demonstração

![Demonstração do projeto](docs/demo.svg)

## Funcionalidades

- Nome único para cada pessoa; nome em uso é recusado
- Lista de quem está na sala, atualizada quando alguém entra ou sai
- Aviso na conversa quando alguém entra ou sai
- Mensagens com horário e nome de quem enviou

## Como executar

Precisa do Rust instalado (edição 2024, sem versão fixada no projeto).

```sh
git clone https://github.com/iammpedri1/chat-websocket.git
cd chat-websocket
cargo run
```

Depois, abra `src/frontend/index.html` no navegador e entre com seu nome.

## Uso

Na sala, a conversa aparece assim, com o horário de cada mensagem:

> [20:15:03] Pedro: Oi, Maria! Tudo bem?
>
> [20:15:10] Maria: Oi, Pedro! Tudo bem, e você?

## Licença

Este projeto está sob a licença MIT. Veja o arquivo [LICENSE](LICENSE).
