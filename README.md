# Chat

[![Licença: MIT](https://img.shields.io/badge/licen%C3%A7a-MIT-blue.svg)](LICENSE)

Conversa em tempo real com salas, contatos online e envio de fotos e documentos — só com um nome de usuário, sem cadastro.

## Demonstração

![Demonstração do projeto](docs/demo.svg)

## Funcionalidades

- Entrada só com nome de usuário, lembrado no navegador; nome em uso é recusado
- Salas Geral, Estudos e Jogos, com opção de criar novas salas
- Lista de contatos com quem está online e selo de mensagens não lidas
- Aviso de "digitando", horário nas mensagens e ✓ de entregue
- Notificações na página, no título da aba e com som opcional; a notificação do navegador é ativada por botão e exige HTTPS
- Envio de fotos e documentos na conversa
- Modo escuro com botão de troca, lembrado no navegador e seguindo o tema do sistema na primeira abertura

## Como executar

Precisa do Rust instalado e atualizado (edição 2024).

```sh
git clone https://github.com/iammpedri1/chat-websocket.git
cd chat-websocket
cargo run
```

Depois, abra http://127.0.0.1:8080 e entre com um nome de usuário.

## Uso

Pedro e Maria estão na sala Geral; Maria manda a foto do passeio de domingo e Pedro envia o `trabalho-de-historia.pdf`, e a foto e o documento aparecem na conversa com o horário e o ✓ de entregue, como na demonstração acima.

## Arquivos e segurança

- Limite de 2 MB por arquivo; foto é reduzida antes do envio para caber e não pesar
- Tipos aceitos: PNG, JPG, GIF, WEBP, PDF, DOCX, XLSX, PPTX, TXT e MD, conferidos pelo conteúdo do arquivo — executável, HTML e SVG são recusados, e DOCX/XLSX/PPTX precisam ter a estrutura interna do formato (não basta renomear um ZIP)
- As salas são públicas: quem está online recebe as mensagens e os arquivos de qualquer sala, mesmo sem estar com ela aberta — não há sala privada nem conversa individual
- O servidor só repassa o arquivo para quem está online: nada fica salvo em disco ou banco, e quem entra depois não vê arquivos antigos
- Sem conta ou senha, qualquer pessoa pode usar um nome que estiver livre: não há identidade garantida nem histórico salvo, e não há notificação com a aba fechada

## Hospedagem

O chat está no ar em https://chat-websocket-production-d88f4457.up.railway.app (Railway Free). Na hospedagem gratuita o serviço pode dormir sem uso, então a primeira abertura pode demorar. O `Dockerfile` e o `render.yaml` também permitem publicar em outro lugar, como o Render Free.

## Licença

Este projeto está sob a licença MIT. Veja o arquivo [LICENSE](LICENSE).
