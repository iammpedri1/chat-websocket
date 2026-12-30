# Chat

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Sala de conversa em tempo real para trocar mensagens com apelidos, sem cadastro.

Status: projeto de estudo, para rodar localmente.

## Demonstração

![Demonstração do projeto](docs/demo.svg)

## Funcionalidades

- Conversa em tempo real numa sala única
- Apelido único para cada pessoa; apelido em uso é recusado
- Aviso na conversa quando alguém entra
- Lista de quem está na sala com `/usuarios`
- Mensagens com horário e nome de quem enviou

## Pré-requisitos

- Rust instalado (o projeto usa a edição 2024 e não fixa uma versão exata)
- Um navegador para abrir a página da conversa

## Como executar

```sh
git clone https://github.com/iammpedri1/chat-websocket.git
cd chat-websocket
cargo run
```

Depois, abra o arquivo abaixo em duas janelas do navegador e escolha um apelido em cada uma:

```
src/frontend/index.html
```

## Uso

Numa janela, entre com o apelido "Ana"; na outra, com "Bruno". Se a Ana escrever "Oi, Bruno! Tudo bem?", a mensagem aparece na janela do Bruno com o horário e o nome dela. Para ver quem está na sala, envie `/usuarios`.

## Contribuição

Sugestões e relatos de problema são bem-vindos pelas issues do repositório.

## Licença

Este projeto está sob a licença MIT — veja o arquivo [LICENSE](LICENSE).
