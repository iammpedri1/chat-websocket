# Chat

Sala de conversa em tempo real: abra em duas janelas, escolha um apelido em cada uma e troque mensagens na hora.

## Demonstração

![Demonstração do projeto](docs/demo.svg)

## Funcionalidades

- Conversa em tempo real numa sala única
- Apelido único para cada pessoa; apelido em uso é recusado
- Aviso na conversa quando alguém entra
- Lista de quem está na sala com `/usuarios`
- Mensagens com horário e nome de quem enviou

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
