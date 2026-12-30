# Chat

Uma sala de conversa em tempo real. Abra em duas janelas, escolha um apelido em cada uma e troque mensagens na hora.

## Demonstração

![Demonstração do projeto](docs/demo.svg)

## O que ele faz

- Conversa em tempo real entre duas ou mais janelas, numa sala única.
- Cada pessoa entra com um apelido, e um apelido que já está em uso é recusado.
- Avisa na conversa quando alguém entra na sala.
- Mostra quem está na sala com o botão `/usuarios`.
- Cada mensagem aparece com o horário e o nome de quem enviou.

## Como rodar

```sh
cargo run
```

Depois, abra em duas janelas do navegador o arquivo abaixo e escolha um apelido em cada uma:

```
src/frontend/index.html
```
