//! Chat em tempo real com salas, presença e aviso de "digitando".
//!
//! Um único servidor faz tudo na mesma porta:
//! - `GET /` entrega a página do chat (HTML, CSS e JS embutidos no binário);
//! - `GET /health` responde `ok` (útil para hospedagem);
//! - a conexão WebSocket troca mensagens em JSON com o navegador.
//!
//! Protocolo (JSON):
//! - cliente → servidor: `entrar`, `mensagem`, `digitando`, `criar_sala`,
//!   `arquivo_inicio`, `arquivo_parte`, `arquivo_fim`, `arquivo_cancelar`
//! - servidor → cliente: `bem_vindo`, `erro`, `presenca`, `mensagem`,
//!   `sistema`, `digitando`, `sala_criada`, `arquivo`, `erro_arquivo`
//!
//! Arquivos (fotos e documentos) são só repassados: o servidor guarda os
//! pedaços na memória, confere tamanho e tipo real do arquivo e distribui
//! para a sala. Nada vai para disco ou banco; fechou a aba, sumiu.
//! Limites pensados para hospedagem gratuita fraca (0,5 GB de RAM):
//! arquivo de no máximo 2 MB, 1 envio por pessoa de cada vez, poucos envios
//! simultâneos no servidor inteiro e limite de ritmo por pessoa.

use base64::{Engine, engine::general_purpose::STANDARD as BASE64};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::{Message, protocol::WebSocketConfig};

const HTML: &str = include_str!("frontend/index.html");
const CSS: &str = include_str!("frontend/style.css");
const JS: &str = include_str!("frontend/app.js");

/// Salas que já nascem com o servidor. Quem entra pode criar outras.
const SALAS_FIXAS: [&str; 3] = ["Geral", "Estudos", "Jogos"];

/// Tamanho máximo de um arquivo: 2 MB. Foto de celular é comprimida no
/// navegador antes de enviar, então cabe folgado; documento comum também.
const ARQUIVO_MAX_BYTES: usize = 2 * 1024 * 1024;
/// Envios de arquivo simultâneos no servidor inteiro (protege a memória:
/// 4 × 2 MB = 8 MB no pior caso).
const ENVIOS_SIMULTANEOS_MAX: usize = 4;
/// Um envio precisa terminar em 60 segundos, senão é descartado.
const ENVIO_TIMEOUT: Duration = Duration::from_secs(60);
/// Ritmo máximo por pessoa: mensagens e arquivos por janela de tempo.
const MENSAGENS_POR_JANELA: usize = 30;
const ARQUIVOS_POR_JANELA: usize = 5;
/// "Digitando" legítimo chega a cada ~1,5 s enquanto a pessoa escreve.
const DIGITANDO_POR_JANELA: usize = 60;
const SALAS_CRIADAS_POR_JANELA: usize = 5;
const JANELA_RITMO: Duration = Duration::from_secs(60);
/// Teto de salas no servidor inteiro (fixas + criadas).
const SALAS_MAX: usize = 50;
/// Teto de conexões WebSocket simultâneas (protege a hospedagem fraca).
const CONEXOES_MAX: usize = 100;
/// Fila de eventos para distribuir. Curta de propósito: um evento de
/// arquivo tem ~2,7 MB em base64, então fila longa deixaria um cliente
/// lento prender centenas de MB. Quem atrasar além da fila é desconectado.
const FILA_EVENTOS: usize = 32;
/// Maior mensagem que o cliente pode mandar. O maior pedido legítimo é
/// um pedaço de arquivo: 48 KiB viram 64 KiB em base64, mais o JSON.
const MENSAGEM_WS_MAX_BYTES: usize = 128 * 1024;
/// Maior pedaço de arquivo em base64 (48 KiB de arquivo = 64 KiB aqui).
const PARTE_BASE64_MAX: usize = 64 * 1024;
/// Prazos que impedem socket silencioso de segurar vaga para sempre:
/// sem eles, 100 conexões mudas esgotariam o teto CONEXOES_MAX.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Depois do handshake, o nome de usuário precisa chegar neste prazo
/// (o navegador manda o nome sozinho ao abrir a conexão).
const ENTRADA_TIMEOUT: Duration = Duration::from_secs(10);
/// O servidor manda um ping WebSocket neste intervalo; o navegador
/// responde pong sozinho, sem a pessoa precisar fazer nada.
const PING_INTERVALO: Duration = Duration::from_secs(30);
/// Sem nenhum sinal do cliente (mensagem, ping ou pong) neste prazo, a
/// conexão é encerrada e a vaga liberada. Folgado em relação ao ping:
/// são dois pings sem resposta antes de cair.
const OCIOSO_TIMEOUT: Duration = Duration::from_secs(75);
/// Escrever para um cliente que parou de ler também tem prazo.
const ESCRITA_TIMEOUT: Duration = Duration::from_secs(10);
/// Teto dos cabeçalhos de um pedido HTTP (página/CSS/JS). Pedido de
/// navegador, mesmo atrás de proxy de hospedagem, fica bem abaixo disso.
const PEDIDO_HTTP_MAX_BYTES: usize = 32 * 1024;

/// Prazos de uma conexão (separados para os testes usarem prazos curtos).
#[derive(Clone, Copy)]
struct Prazos {
    handshake: Duration,
    entrada: Duration,
    ping: Duration,
    ocioso: Duration,
}

const PRAZOS_PADRAO: Prazos = Prazos {
    handshake: HANDSHAKE_TIMEOUT,
    entrada: ENTRADA_TIMEOUT,
    ping: PING_INTERVALO,
    ocioso: OCIOSO_TIMEOUT,
};

/// Já passou do prazo de silêncio?
fn ocioso_expirou(ultima_atividade: Instant, agora: Instant, prazo: Duration) -> bool {
    agora.duration_since(ultima_atividade) >= prazo
}

/// Limites da conexão WebSocket: entrada pequena (ver acima) e buffer de
/// saída com teto — o maior evento que sai é um arquivo de 2 MB em
/// base64 (~2,7 MB), então 4 MiB acomoda um evento inteiro sem deixar
/// cliente lento acumular fila sem fim na memória do servidor.
fn config_websocket() -> WebSocketConfig {
    WebSocketConfig {
        max_message_size: Some(MENSAGEM_WS_MAX_BYTES),
        max_frame_size: Some(MENSAGEM_WS_MAX_BYTES),
        max_write_buffer_size: 4 * 1024 * 1024,
        ..Default::default()
    }
}

/// Estado compartilhado entre todas as conexões.
pub struct EstadoChat {
    /// Canal que distribui cada evento (JSON em texto) para todo mundo.
    transmissor: broadcast::Sender<String>,
    /// Quem está online: endereço da conexão → apelido.
    usuarios: Mutex<HashMap<String, String>>,
    /// Salas existentes (fixas + criadas pelos usuários).
    salas: Mutex<Vec<String>>,
    /// Quantos arquivos estão sendo recebidos agora (teto de memória).
    envios_em_andamento: Mutex<usize>,
    /// Conexões WebSocket abertas agora (teto CONEXOES_MAX).
    conexoes: Mutex<usize>,
}

impl EstadoChat {
    fn novo() -> Arc<Self> {
        let (transmissor, _) = broadcast::channel(FILA_EVENTOS);
        Arc::new(EstadoChat {
            transmissor,
            usuarios: Mutex::new(HashMap::new()),
            salas: Mutex::new(SALAS_FIXAS.iter().map(|s| s.to_string()).collect()),
            envios_em_andamento: Mutex::new(0),
            conexoes: Mutex::new(0),
        })
    }

    /// Registra o apelido. Retorna `false` se já estiver em uso.
    fn adicionar_usuario(&self, endereco: &str, apelido: &str) -> bool {
        let mut usuarios = self.usuarios.lock().unwrap();
        if usuarios.values().any(|nome| mesmo_nome(nome, apelido)) {
            return false;
        }
        usuarios.insert(endereco.to_string(), apelido.to_string());
        true
    }

    fn remover_usuario(&self, endereco: &str) -> Option<String> {
        self.usuarios.lock().unwrap().remove(endereco)
    }

    /// Apelidos online, em ordem alfabética.
    fn listar_usuarios(&self) -> Vec<String> {
        let mut usuarios: Vec<String> = self.usuarios.lock().unwrap().values().cloned().collect();
        usuarios.sort();
        usuarios
    }

    fn listar_salas(&self) -> Vec<String> {
        self.salas.lock().unwrap().clone()
    }

    fn sala_existe(&self, sala: &str) -> bool {
        self.salas
            .lock()
            .unwrap()
            .iter()
            .any(|s| mesmo_nome(s, sala))
    }

    /// Reserva uma vaga de conexão. `false` se o servidor já está cheio.
    fn registrar_conexao(&self) -> bool {
        let mut conexoes = self.conexoes.lock().unwrap();
        if *conexoes >= CONEXOES_MAX {
            return false;
        }
        *conexoes += 1;
        true
    }

    fn liberar_conexao(&self) {
        let mut conexoes = self.conexoes.lock().unwrap();
        *conexoes = conexoes.saturating_sub(1);
    }

    /// Cria uma sala nova. Retorna o nome guardado, ou `None` se já
    /// existir ou se o teto de salas foi atingido.
    fn criar_sala(&self, nome: &str) -> Option<String> {
        let mut salas = self.salas.lock().unwrap();
        if salas.len() >= SALAS_MAX || salas.iter().any(|s| mesmo_nome(s, nome)) {
            return None;
        }
        salas.push(nome.to_string());
        Some(nome.to_string())
    }

    /// Manda um evento JSON para todas as conexões.
    fn transmitir(&self, evento: Value) {
        let _ = self.transmissor.send(evento.to_string());
    }

    fn transmitir_presenca(&self) {
        self.transmitir(json!({
            "tipo": "presenca",
            "usuarios": self.listar_usuarios(),
        }));
    }
}

/// Compara nomes sem diferenciar maiúsculas (inclusive com acento).
fn mesmo_nome(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

/// Limpa um nome digitado: tira espaços sobrando e limita o tamanho.
fn limpar_nome(bruto: &str, maximo: usize) -> String {
    let limpo = bruto.split_whitespace().collect::<Vec<_>>().join(" ");
    limpo.chars().take(maximo).collect()
}

/// Apelido válido: não vazio e diferente de "Sistema" (nome dos avisos).
fn apelido_valido(apelido: &str) -> bool {
    !apelido.is_empty() && !mesmo_nome(apelido, "sistema")
}

fn hora_atual() -> String {
    chrono::Local::now().format("%H:%M").to_string()
}

/// Monta o evento de uma mensagem de conversa.
fn evento_mensagem(sala: &str, remetente: &str, texto: &str) -> Value {
    json!({
        "tipo": "mensagem",
        "sala": sala,
        "remetente": remetente,
        "texto": texto,
        "hora": hora_atual(),
    })
}

/// Monta um aviso do sistema dentro de uma sala (entrou/saiu).
fn evento_sistema(sala: &str, texto: &str) -> Value {
    json!({
        "tipo": "sistema",
        "sala": sala,
        "texto": texto,
        "hora": hora_atual(),
    })
}

/// Tipos de arquivo aceitos, reconhecidos pelos primeiros bytes
/// ("magic bytes") — não confiamos na extensão nem no tipo declarado.
#[derive(Debug, PartialEq)]
enum TipoArquivo {
    Imagem(&'static str),    // mime: image/png, image/jpeg...
    Documento(&'static str), // mime do documento
}

fn detectar_tipo(bytes: &[u8]) -> Option<TipoArquivo> {
    use TipoArquivo::*;
    if bytes.starts_with(&[0x89, b'P', b'N', b'G']) {
        Some(Imagem("image/png"))
    } else if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some(Imagem("image/jpeg"))
    } else if bytes.starts_with(b"GIF8") {
        Some(Imagem("image/gif"))
    } else if bytes.len() > 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some(Imagem("image/webp"))
    } else if bytes.starts_with(b"%PDF") {
        Some(Documento("application/pdf"))
    } else if bytes.starts_with(&[b'P', b'K', 3, 4]) {
        // .docx/.xlsx/.pptx são ZIP por dentro, mas ZIP qualquer não
        // basta: a estrutura interna é conferida em
        // `estrutura_ooxml_valida` antes de distribuir.
        Some(Documento("application/zip"))
    } else if eh_texto(bytes) {
        Some(Documento("text/plain"))
    } else {
        None
    }
}

/// Texto puro válido: UTF-8, sem byte nulo e sem começar com `<`.
/// Qualquer `<` no começo (depois de espaços/BOM) é recusado: cobre
/// `<!--`, `<?xml`, `<body`, `<svg` e afins sem precisar de lista.
/// Um `<` no meio do texto ("a < b") continua válido.
fn eh_texto(bytes: &[u8]) -> bool {
    if bytes.contains(&0) {
        return false;
    }
    match std::str::from_utf8(bytes) {
        Ok(texto) => !texto
            .trim_start_matches('\u{feff}')
            .trim_start()
            .starts_with('<'),
        Err(_) => false,
    }
}

/// A extensão precisa combinar com o tipo real detectado.
fn extensao_combina(nome: &str, tipo: &TipoArquivo) -> bool {
    let extensao = nome.rsplit('.').next().unwrap_or("").to_lowercase();
    match tipo {
        TipoArquivo::Imagem("image/png") => extensao == "png",
        TipoArquivo::Imagem("image/jpeg") => extensao == "jpg" || extensao == "jpeg",
        TipoArquivo::Imagem("image/gif") => extensao == "gif",
        TipoArquivo::Imagem("image/webp") => extensao == "webp",
        TipoArquivo::Documento("application/pdf") => extensao == "pdf",
        TipoArquivo::Documento("application/zip") => {
            matches!(extensao.as_str(), "docx" | "xlsx" | "pptx")
        }
        TipoArquivo::Documento("text/plain") => matches!(extensao.as_str(), "txt" | "md"),
        _ => false,
    }
}

/// Nomes das entradas de um ZIP, lidos do diretório central (no fim do
/// arquivo). `None` se o ZIP estiver malformado. Só lê nomes e tamanhos
/// declarados — não descompacta nada.
fn entradas_zip(bytes: &[u8]) -> Option<Vec<String>> {
    // O registro final (EOCD) tem 22 bytes + comentário opcional de até
    // 64 KiB; procura a assinatura de trás para frente.
    if bytes.len() < 22 {
        return None;
    }
    let inicio_busca = bytes.len().saturating_sub(22 + 64 * 1024);
    let eocd = (inicio_busca..=bytes.len() - 22)
        .rev()
        .find(|&i| &bytes[i..i + 4] == b"PK\x05\x06")?;
    let ler_u16 = |i: usize| u16::from_le_bytes([bytes[i], bytes[i + 1]]) as usize;
    let ler_u32 = |i: usize| {
        u32::from_le_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]) as usize
    };
    let total = ler_u16(eocd + 10);
    let mut pos = ler_u32(eocd + 16);
    // ZIP64 (total/posição saturados) não cabe num arquivo de 2 MB aqui.
    if total == 0xFFFF || pos == 0xFFFF_FFFF {
        return None;
    }
    let mut nomes = Vec::new();
    for _ in 0..total {
        // Entrada do diretório central: 46 bytes fixos + nome + extras.
        if pos + 46 > bytes.len() || &bytes[pos..pos + 4] != b"PK\x01\x02" {
            return None;
        }
        let nome_len = ler_u16(pos + 28);
        let extra_len = ler_u16(pos + 30);
        let comentario_len = ler_u16(pos + 32);
        let nome_inicio = pos + 46;
        let nome_fim = nome_inicio.checked_add(nome_len)?;
        if nome_fim > bytes.len() {
            return None;
        }
        nomes.push(String::from_utf8_lossy(&bytes[nome_inicio..nome_fim]).into_owned());
        pos = nome_fim.checked_add(extra_len + comentario_len)?;
    }
    Some(nomes)
}

/// DOCX/XLSX/PPTX de verdade têm `[Content_Types].xml` e a parte
/// principal do formato dentro do ZIP. Um ZIP qualquer renomeado para
/// .docx não tem essas entradas e é recusado. (Conferimos a estrutura,
/// não descompactamos: o arquivo só é baixado por quem clicar, com o
/// mime do formato, nunca executado nem exibido como página.)
fn estrutura_ooxml_valida(nome: &str, bytes: &[u8]) -> bool {
    let parte_principal = match nome
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_lowercase()
        .as_str()
    {
        "docx" => "word/document.xml",
        "xlsx" => "xl/workbook.xml",
        "pptx" => "ppt/presentation.xml",
        _ => return false,
    };
    match entradas_zip(bytes) {
        Some(entradas) => {
            entradas.iter().any(|e| e == "[Content_Types].xml")
                && entradas.iter().any(|e| e == parte_principal)
        }
        None => false,
    }
}

/// Mime final para o navegador baixar/exibir com segurança.
fn mime_final(nome: &str, tipo: &TipoArquivo) -> &'static str {
    match tipo {
        TipoArquivo::Imagem(mime) => mime,
        TipoArquivo::Documento("application/zip") => {
            match nome
                .rsplit('.')
                .next()
                .unwrap_or("")
                .to_lowercase()
                .as_str()
            {
                "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                _ => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
            }
        }
        TipoArquivo::Documento(mime) => mime,
    }
}

/// Nome de arquivo seguro para mostrar: sem caminho, sem caracteres de
/// controle, curto. (Na página ele entra como texto, nunca como HTML.)
fn limpar_nome_arquivo(bruto: &str) -> String {
    let base = bruto.rsplit(['/', '\\']).next().unwrap_or("arquivo");
    let limpo: String = base.chars().filter(|c| !c.is_control()).take(80).collect();
    let limpo = limpo.trim().trim_matches('.').to_string();
    if limpo.is_empty() {
        "arquivo".to_string()
    } else {
        limpo
    }
}

/// Limitador de ritmo simples: conta ações na última janela de tempo.
struct Limitador {
    marcas: Vec<Instant>,
    maximo: usize,
}

impl Limitador {
    fn novo(maximo: usize) -> Self {
        Limitador {
            marcas: Vec::new(),
            maximo,
        }
    }

    /// Registra uma ação; retorna `false` se passou do limite.
    fn permitir(&mut self) -> bool {
        let agora = Instant::now();
        self.marcas
            .retain(|marca| agora.duration_since(*marca) < JANELA_RITMO);
        if self.marcas.len() >= self.maximo {
            return false;
        }
        self.marcas.push(agora);
        true
    }
}

/// Limitadores de ritmo de uma conexão, um para cada tipo de pedido.
struct Ritmos {
    mensagens: Limitador,
    arquivos: Limitador,
    digitando: Limitador,
    salas: Limitador,
}

impl Ritmos {
    fn novos() -> Self {
        Ritmos {
            mensagens: Limitador::novo(MENSAGENS_POR_JANELA),
            arquivos: Limitador::novo(ARQUIVOS_POR_JANELA),
            digitando: Limitador::novo(DIGITANDO_POR_JANELA),
            salas: Limitador::novo(SALAS_CRIADAS_POR_JANELA),
        }
    }
}

/// Um arquivo sendo recebido em pedaços nesta conexão.
struct EnvioEmAndamento {
    sala: String,
    nome: String,
    tamanho_declarado: usize,
    bytes: Vec<u8>,
    comecou_em: Instant,
}

async fn enviar(escritor: &mut (impl SinkExt<Message> + Unpin), evento: Value) -> bool {
    // Cliente que parou de ler não pode travar a conexão para sempre.
    tokio::time::timeout(
        ESCRITA_TIMEOUT,
        escritor.send(Message::Text(evento.to_string().into())),
    )
    .await
    .map(|resultado| resultado.is_ok())
    .unwrap_or(false)
}

/// Cuida de uma conexão WebSocket do começo ao fim.
async fn tratar_websocket(
    stream: TcpStream,
    endereco: String,
    estado: Arc<EstadoChat>,
    prazos: Prazos,
) {
    if !estado.registrar_conexao() {
        eprintln!("Conexão recusada (servidor cheio): {endereco}");
        return;
    }
    // A vaga é liberada em qualquer saída desta função.
    struct Vaga(Arc<EstadoChat>);
    impl Drop for Vaga {
        fn drop(&mut self) {
            self.0.liberar_conexao();
        }
    }
    let _vaga = Vaga(estado.clone());

    // Handshake com prazo: socket que conecta e fica mudo não segura vaga.
    let ws_stream = match tokio::time::timeout(
        prazos.handshake,
        tokio_tungstenite::accept_async_with_config(stream, Some(config_websocket())),
    )
    .await
    {
        Ok(Ok(ws)) => ws,
        Ok(Err(e)) => {
            eprintln!("Erro no handshake WebSocket de {endereco}: {e}");
            return;
        }
        Err(_) => {
            eprintln!("Handshake WebSocket demorou demais: {endereco}");
            return;
        }
    };
    let (mut escritor, mut leitor) = ws_stream.split();

    // 1) Entrada: o cliente manda só o nome de usuário, dentro do prazo
    // (o navegador manda sozinho ao abrir; silêncio aqui libera a vaga).
    let prazo_entrada = tokio::time::Instant::now() + prazos.entrada;
    let apelido = loop {
        let texto = loop {
            match tokio::time::timeout_at(prazo_entrada, leitor.next()).await {
                Ok(Some(Ok(Message::Text(texto)))) => break texto.to_string(),
                Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
                _ => return,
            }
        };
        let pedido: Value = serde_json::from_str(&texto).unwrap_or(Value::Null);
        if pedido["tipo"] != "entrar" {
            continue;
        }
        let apelido = limpar_nome(pedido["nome"].as_str().unwrap_or(""), 20);
        if !apelido_valido(&apelido) {
            let erro = json!({"tipo": "erro", "texto": "Escolha um nome válido para entrar."});
            if !enviar(&mut escritor, erro).await {
                return;
            }
            continue;
        }
        if !estado.adicionar_usuario(&endereco, &apelido) {
            let erro = json!({
                "tipo": "erro",
                "texto": "Esse nome já está em uso. Escolha outro.",
            });
            if !enviar(&mut escritor, erro).await {
                return;
            }
            continue;
        }
        break apelido;
    };

    println!("{apelido} entrou ({endereco})");
    let bem_vindo = json!({
        "tipo": "bem_vindo",
        "nome": apelido,
        "salas": estado.listar_salas(),
        "usuarios": estado.listar_usuarios(),
    });
    if !enviar(&mut escritor, bem_vindo).await {
        estado.remover_usuario(&endereco);
        return;
    }
    estado.transmitir(evento_sistema(
        "Geral",
        &format!("{apelido} entrou no chat"),
    ));
    estado.transmitir_presenca();

    // 2) Conversa: recebe pedidos do cliente e eventos de todo mundo.
    let mut receptor = estado.transmissor.subscribe();
    let mut ritmos = Ritmos::novos();
    let mut envio: Option<EnvioEmAndamento> = None;
    // Último sinal do cliente (mensagem, ping ou pong) e próximo ping
    // nosso: cliente silencioso demais é desconectado e libera a vaga.
    let mut ultima_atividade = Instant::now();
    let mut proximo_ping = tokio::time::Instant::now() + prazos.ping;
    loop {
        // Prazo do envio em andamento: vencido, o envio é cancelado e a
        // vaga liberada mesmo se o cliente ficar em silêncio.
        let prazo_envio = envio
            .as_ref()
            .map(|e| tokio::time::Instant::from_std(e.comecou_em + ENVIO_TIMEOUT))
            .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(3600));
        let prazo_ocioso = tokio::time::Instant::from_std(ultima_atividade + prazos.ocioso);
        tokio::select! {
            _ = tokio::time::sleep_until(prazo_envio), if envio.is_some() => {
                cancelar_envio(&estado, &mut envio);
                let erro = erro_arquivo("O envio demorou demais e foi cancelado.");
                if !enviar(&mut escritor, erro).await {
                    break;
                }
            }
            _ = tokio::time::sleep_until(proximo_ping) => {
                if ocioso_expirou(ultima_atividade, Instant::now(), prazos.ocioso) {
                    break;
                }
                proximo_ping = tokio::time::Instant::now() + prazos.ping;
                let ping = tokio::time::timeout(
                    ESCRITA_TIMEOUT,
                    escritor.send(Message::Ping(Vec::new().into())),
                )
                .await;
                if !matches!(ping, Ok(Ok(()))) {
                    break;
                }
            }
            _ = tokio::time::sleep_until(prazo_ocioso) => {
                // Nenhum sinal do cliente no prazo (nem pong): encerra.
                break;
            }
            msg = leitor.next() => {
                match msg {
                    Some(Ok(Message::Text(texto))) => {
                        ultima_atividade = Instant::now();
                        let pedido: Value =
                            serde_json::from_str(&texto).unwrap_or(Value::Null);
                        let resposta = tratar_pedido(
                            &estado,
                            &apelido,
                            &pedido,
                            &mut ritmos,
                            &mut envio,
                        );
                        if let Some(resposta) = resposta {
                            if !enviar(&mut escritor, resposta).await {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Ping(dados))) => {
                        ultima_atividade = Instant::now();
                        let pong = tokio::time::timeout(
                            ESCRITA_TIMEOUT,
                            escritor.send(Message::Pong(dados)),
                        )
                        .await;
                        if !matches!(pong, Ok(Ok(()))) {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        ultima_atividade = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                }
            }
            resultado = receptor.recv() => {
                match resultado {
                    Ok(evento) => {
                        let escrita = tokio::time::timeout(
                            ESCRITA_TIMEOUT,
                            escritor.send(Message::Text(evento.into())),
                        )
                        .await;
                        if !matches!(escrita, Ok(Ok(()))) {
                            break;
                        }
                    }
                    // Cliente lento demais: atrasou além da fila curta.
                    // Desconecta em vez de deixar eventos (arquivo tem
                    // ~2,7 MB) presos na memória por causa dele.
                    Err(broadcast::error::RecvError::Lagged(_)) => break,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    // 3) Saída: libera o envio pendente, avisa a sala e atualiza a presença.
    if envio.is_some() {
        *estado.envios_em_andamento.lock().unwrap() -= 1;
    }
    if estado.remover_usuario(&endereco).is_some() {
        estado.transmitir(evento_sistema("Geral", &format!("{apelido} saiu do chat")));
        estado.transmitir_presenca();
    }
    println!("{apelido} saiu ({endereco})");
}

/// Executa um pedido do cliente já conectado.
/// Retorna um aviso só para quem pediu (erro de arquivo, limite), se houver.
fn tratar_pedido(
    estado: &EstadoChat,
    apelido: &str,
    pedido: &Value,
    ritmos: &mut Ritmos,
    envio: &mut Option<EnvioEmAndamento>,
) -> Option<Value> {
    match pedido["tipo"].as_str() {
        Some("mensagem") => {
            let sala = pedido["sala"].as_str().unwrap_or("Geral");
            let texto = pedido["texto"].as_str().unwrap_or("").trim();
            if !texto.is_empty() && estado.sala_existe(sala) {
                if !ritmos.mensagens.permitir() {
                    return Some(erro_arquivo(
                        "Calma! Muitas mensagens seguidas. Espere um pouco.",
                    ));
                }
                let limpo: String = texto.chars().take(500).collect();
                // O eco volta também para quem enviou: é o "entregue" (✓).
                estado.transmitir(evento_mensagem(sala, apelido, &limpo));
            }
        }
        Some("digitando") => {
            let sala = pedido["sala"].as_str().unwrap_or("Geral");
            if estado.sala_existe(sala) && ritmos.digitando.permitir() {
                estado.transmitir(json!({
                    "tipo": "digitando",
                    "sala": sala,
                    "nome": apelido,
                }));
            }
        }
        Some("criar_sala") => {
            let nome = limpar_nome(pedido["nome"].as_str().unwrap_or(""), 24);
            if !nome.is_empty() && !estado.sala_existe(&nome) {
                if !ritmos.salas.permitir() {
                    return Some(erro_arquivo(
                        "Muitas salas criadas seguidas. Espere um minuto.",
                    ));
                }
                match estado.criar_sala(&nome) {
                    Some(sala) => {
                        estado.transmitir(json!({"tipo": "sala_criada", "sala": sala}));
                    }
                    None => {
                        return Some(erro_arquivo("O limite de salas do servidor foi atingido."));
                    }
                }
            }
        }
        Some("arquivo_inicio") => {
            return comecar_envio(estado, pedido, &mut ritmos.arquivos, envio);
        }
        Some("arquivo_parte") => {
            return receber_parte(estado, pedido, envio);
        }
        Some("arquivo_fim") => {
            return terminar_envio(estado, apelido, envio);
        }
        Some("arquivo_cancelar") => {
            cancelar_envio(estado, envio);
        }
        _ => {}
    }
    None
}

fn erro_arquivo(texto: &str) -> Value {
    json!({"tipo": "erro_arquivo", "texto": texto})
}

/// Começo de um envio: confere sala, tamanho declarado, ritmo e o teto
/// de envios simultâneos antes de guardar qualquer byte.
fn comecar_envio(
    estado: &EstadoChat,
    pedido: &Value,
    ritmo_arquivos: &mut Limitador,
    envio: &mut Option<EnvioEmAndamento>,
) -> Option<Value> {
    if envio.is_some() {
        return Some(erro_arquivo("Espere o envio atual terminar."));
    }
    let sala = pedido["sala"].as_str().unwrap_or("Geral");
    if !estado.sala_existe(sala) {
        return Some(erro_arquivo("Essa sala não existe."));
    }
    let tamanho = pedido["tamanho"].as_u64().unwrap_or(0) as usize;
    if tamanho == 0 || tamanho > ARQUIVO_MAX_BYTES {
        return Some(erro_arquivo(
            "Arquivo grande demais. O limite é 2 MB por arquivo.",
        ));
    }
    if !ritmo_arquivos.permitir() {
        return Some(erro_arquivo(
            "Muitos arquivos seguidos. Espere um minuto e tente de novo.",
        ));
    }
    {
        let mut em_andamento = estado.envios_em_andamento.lock().unwrap();
        if *em_andamento >= ENVIOS_SIMULTANEOS_MAX {
            return Some(erro_arquivo(
                "Muita gente enviando arquivo agora. Tente de novo em instantes.",
            ));
        }
        *em_andamento += 1;
    }
    *envio = Some(EnvioEmAndamento {
        sala: sala.to_string(),
        nome: limpar_nome_arquivo(pedido["nome"].as_str().unwrap_or("arquivo")),
        tamanho_declarado: tamanho,
        bytes: Vec::with_capacity(tamanho),
        comecou_em: Instant::now(),
    });
    None
}

/// Um pedaço do arquivo (base64). Se passar do tamanho declarado ou
/// demorar demais, o envio inteiro é descartado.
fn receber_parte(
    estado: &EstadoChat,
    pedido: &Value,
    envio: &mut Option<EnvioEmAndamento>,
) -> Option<Value> {
    let atual = envio.as_mut()?;
    if atual.comecou_em.elapsed() > ENVIO_TIMEOUT {
        cancelar_envio(estado, envio);
        return Some(erro_arquivo("O envio demorou demais e foi cancelado."));
    }
    let dados = pedido["dados"].as_str().unwrap_or("");
    // Confere o tamanho codificado ANTES de decodificar: pedaço maior
    // que o legítimo (48 KiB de arquivo) nem chega ao decodificador.
    if dados.len() > PARTE_BASE64_MAX {
        cancelar_envio(estado, envio);
        return Some(erro_arquivo("Pedaço do arquivo grande demais."));
    }
    match BASE64.decode(dados) {
        Ok(pedaco) => {
            if atual.bytes.len() + pedaco.len() > atual.tamanho_declarado {
                cancelar_envio(estado, envio);
                return Some(erro_arquivo("O arquivo passou do tamanho combinado."));
            }
            atual.bytes.extend_from_slice(&pedaco);
            None
        }
        Err(_) => {
            cancelar_envio(estado, envio);
            Some(erro_arquivo("Pedaço do arquivo veio corrompido."))
        }
    }
}

/// Fim do envio: confere tamanho final e tipo real (magic bytes) e só
/// então distribui para a sala. O servidor não guarda cópia nenhuma.
fn terminar_envio(
    estado: &EstadoChat,
    apelido: &str,
    envio: &mut Option<EnvioEmAndamento>,
) -> Option<Value> {
    let atual = envio.take()?;
    *estado.envios_em_andamento.lock().unwrap() -= 1;

    if atual.comecou_em.elapsed() > ENVIO_TIMEOUT {
        return Some(erro_arquivo("O envio demorou demais e foi cancelado."));
    }
    if atual.bytes.len() != atual.tamanho_declarado {
        return Some(erro_arquivo("O arquivo chegou incompleto."));
    }
    let tipo = match detectar_tipo(&atual.bytes) {
        Some(tipo) if extensao_combina(&atual.nome, &tipo) => tipo,
        _ => {
            return Some(erro_arquivo(
                "Tipo de arquivo não aceito. Envie foto (PNG, JPG, GIF, WEBP) ou documento (PDF, DOCX, XLSX, PPTX, TXT, MD).",
            ));
        }
    };
    // ZIP renomeado não vira documento: DOCX/XLSX/PPTX precisam da
    // estrutura interna do formato.
    if tipo == TipoArquivo::Documento("application/zip")
        && !estrutura_ooxml_valida(&atual.nome, &atual.bytes)
    {
        return Some(erro_arquivo(
            "Tipo de arquivo não aceito. Envie foto (PNG, JPG, GIF, WEBP) ou documento (PDF, DOCX, XLSX, PPTX, TXT, MD).",
        ));
    }
    estado.transmitir(json!({
        "tipo": "arquivo",
        "sala": atual.sala,
        "remetente": apelido,
        "nome": atual.nome,
        "tamanho": atual.bytes.len(),
        "mime": mime_final(&atual.nome, &tipo),
        "eh_imagem": matches!(tipo, TipoArquivo::Imagem(_)),
        "dados": BASE64.encode(&atual.bytes),
        "hora": hora_atual(),
    }));
    None
}

fn cancelar_envio(estado: &EstadoChat, envio: &mut Option<EnvioEmAndamento>) {
    if envio.take().is_some() {
        *estado.envios_em_andamento.lock().unwrap() -= 1;
    }
}

/// Lê e descarta os cabeçalhos do pedido HTTP, até a linha em branco.
///
/// Isto é obrigatório antes de responder: fechar o socket com pedido não
/// lido faz o sistema mandar um RST, que descarta o que ainda não foi
/// entregue do outro lado — atrás do proxy da hospedagem, o CSS e o JS
/// chegavam cortados em 4096 bytes e a página abria sem estilo e sem
/// funcionar. Com teto de tamanho: cabeçalho gigante é recusado.
async fn consumir_cabecalhos_http(stream: &mut TcpStream) -> bool {
    let mut lido: Vec<u8> = Vec::new();
    let mut pedaco = [0u8; 1024];
    loop {
        if lido.windows(4).any(|janela| janela == b"\r\n\r\n")
            || lido.windows(2).any(|janela| janela == b"\n\n")
        {
            return true;
        }
        if lido.len() > PEDIDO_HTTP_MAX_BYTES {
            return false;
        }
        match stream.read(&mut pedaco).await {
            Ok(0) => return !lido.is_empty(),
            Ok(n) => lido.extend_from_slice(&pedaco[..n]),
            Err(_) => return false,
        }
    }
}

/// Responde um pedido HTTP simples (página, estilo, script ou saúde).
async fn responder_http(mut stream: TcpStream, caminho: &str) {
    if !consumir_cabecalhos_http(&mut stream).await {
        return;
    }
    let (status, tipo, corpo) = match caminho {
        "/" | "/index.html" => ("200 OK", "text/html; charset=utf-8", HTML),
        "/style.css" => ("200 OK", "text/css; charset=utf-8", CSS),
        "/app.js" => ("200 OK", "text/javascript; charset=utf-8", JS),
        "/health" => ("200 OK", "text/plain; charset=utf-8", "ok"),
        _ => (
            "404 Not Found",
            "text/plain; charset=utf-8",
            "não encontrado",
        ),
    };
    let cabecalho = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {tipo}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        corpo.len()
    );
    if stream.write_all(cabecalho.as_bytes()).await.is_err()
        || stream.write_all(corpo.as_bytes()).await.is_err()
    {
        return;
    }
    // Fecha só o lado de escrita (o cliente vê o fim da resposta) e drena
    // qualquer resto que o cliente tenha mandado, com teto e prazo curto:
    // fechar com dado não lido geraria o RST que corta a resposta.
    let _ = stream.shutdown().await;
    let mut resto = [0u8; 1024];
    let mut drenado = 0usize;
    while drenado <= PEDIDO_HTTP_MAX_BYTES {
        match tokio::time::timeout(Duration::from_millis(200), stream.read(&mut resto)).await {
            Ok(Ok(0)) | Err(_) => break,
            Ok(Ok(n)) => drenado += n,
            Ok(Err(_)) => break,
        }
    }
}

/// Decide o que a conexão quer: página HTTP ou WebSocket.
async fn tratar_conexao(
    stream: TcpStream,
    endereco: String,
    estado: Arc<EstadoChat>,
    prazos: Prazos,
) {
    // Espia o começo do pedido sem consumir: WebSocket pede "Upgrade".
    // Com prazo: socket que conecta e não manda nada é fechado.
    let mut inicio = [0u8; 2048];
    let lidos = match tokio::time::timeout(prazos.handshake, stream.peek(&mut inicio)).await {
        Ok(Ok(n)) => n,
        _ => return,
    };
    let pedido = String::from_utf8_lossy(&inicio[..lidos]).to_lowercase();

    if pedido.contains("upgrade: websocket") {
        tratar_websocket(stream, endereco, estado, prazos).await;
    } else {
        let caminho = pedido
            .lines()
            .next()
            .and_then(|linha| linha.split_whitespace().nth(1))
            .unwrap_or("/")
            .split('?')
            .next()
            .unwrap_or("/")
            .to_string();
        let _ = tokio::time::timeout(prazos.handshake, responder_http(stream, &caminho)).await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let estado = EstadoChat::novo();

    // Hospedagem (Render e afins) informa a porta em PORT; local usa 8080.
    let endereco = match std::env::var("PORT") {
        Ok(porta) => format!("0.0.0.0:{porta}"),
        Err(_) => std::env::var("CHAT_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into()),
    };

    let listener = TcpListener::bind(&endereco).await?;
    println!("Chat rodando em http://{endereco}");

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                let estado = estado.clone();
                tokio::spawn(tratar_conexao(
                    stream,
                    addr.to_string(),
                    estado,
                    PRAZOS_PADRAO,
                ));
            }
            Err(e) => eprintln!("Erro ao aceitar conexão: {e}"),
        }
    }
}

#[cfg(test)]
mod testes {
    use super::*;

    /// Atalho para os testes: pedido com limitadores e envio novos.
    fn pedir(estado: &EstadoChat, apelido: &str, pedido: Value) -> Option<Value> {
        tratar_pedido(estado, apelido, &pedido, &mut Ritmos::novos(), &mut None)
    }

    #[test]
    fn salas_fixas_nascem_com_o_servidor() {
        let estado = EstadoChat::novo();
        assert_eq!(estado.listar_salas(), vec!["Geral", "Estudos", "Jogos"]);
    }

    #[test]
    fn apelido_repetido_e_recusado() {
        let estado = EstadoChat::novo();
        assert!(estado.adicionar_usuario("1", "Pedro"));
        assert!(!estado.adicionar_usuario("2", "pedro"));
        assert_eq!(estado.listar_usuarios(), vec!["Pedro"]);
    }

    #[test]
    fn remover_usuario_atualiza_presenca() {
        let estado = EstadoChat::novo();
        estado.adicionar_usuario("1", "Maria");
        estado.adicionar_usuario("2", "Ana");
        assert_eq!(estado.remover_usuario("1").as_deref(), Some("Maria"));
        assert_eq!(estado.listar_usuarios(), vec!["Ana"]);
    }

    #[test]
    fn criar_sala_nova_e_recusar_repetida() {
        let estado = EstadoChat::novo();
        assert_eq!(estado.criar_sala("Música").as_deref(), Some("Música"));
        assert_eq!(estado.criar_sala("música"), None);
        assert_eq!(estado.criar_sala("Geral"), None);
        assert!(estado.sala_existe("MÚSICA"));
    }

    #[test]
    fn limpar_nome_tira_espacos_e_limita() {
        assert_eq!(limpar_nome("  Pedro   Augusto ", 20), "Pedro Augusto");
        assert_eq!(limpar_nome("abcdefghij", 4), "abcd");
        assert_eq!(limpar_nome("   ", 20), "");
    }

    #[test]
    fn apelido_sistema_e_vazio_sao_invalidos() {
        assert!(!apelido_valido(""));
        assert!(!apelido_valido("Sistema"));
        assert!(apelido_valido("Maria"));
    }

    #[test]
    fn evento_mensagem_tem_campos_do_protocolo() {
        let evento = evento_mensagem("Estudos", "Maria", "Oi!");
        assert_eq!(evento["tipo"], "mensagem");
        assert_eq!(evento["sala"], "Estudos");
        assert_eq!(evento["remetente"], "Maria");
        assert_eq!(evento["texto"], "Oi!");
        assert_eq!(evento["hora"].as_str().unwrap().len(), 5);
    }

    #[test]
    fn pedido_mensagem_para_sala_inexistente_e_ignorado() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        pedir(
            &estado,
            "Pedro",
            json!({"tipo": "mensagem", "sala": "Nada", "texto": "oi"}),
        );
        assert!(receptor.try_recv().is_err());
    }

    #[test]
    fn pedido_mensagem_valida_e_transmitido() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        pedir(
            &estado,
            "Pedro",
            json!({"tipo": "mensagem", "sala": "Geral", "texto": "  Olá, pessoal!  "}),
        );
        let evento: Value = serde_json::from_str(&receptor.try_recv().unwrap()).unwrap();
        assert_eq!(evento["texto"], "Olá, pessoal!");
        assert_eq!(evento["remetente"], "Pedro");
    }

    #[test]
    fn pedido_digitando_e_criar_sala_sao_transmitidos() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        pedir(
            &estado,
            "Maria",
            json!({"tipo": "digitando", "sala": "Jogos"}),
        );
        pedir(
            &estado,
            "Maria",
            json!({"tipo": "criar_sala", "nome": "Filmes"}),
        );
        let digitando: Value = serde_json::from_str(&receptor.try_recv().unwrap()).unwrap();
        let criada: Value = serde_json::from_str(&receptor.try_recv().unwrap()).unwrap();
        assert_eq!(digitando["tipo"], "digitando");
        assert_eq!(digitando["nome"], "Maria");
        assert_eq!(criada["tipo"], "sala_criada");
        assert_eq!(criada["sala"], "Filmes");
    }
    #[test]
    fn detectar_tipo_pelos_magic_bytes() {
        assert_eq!(
            detectar_tipo(&[0x89, b'P', b'N', b'G', 0, 0]),
            Some(TipoArquivo::Imagem("image/png"))
        );
        assert_eq!(
            detectar_tipo(b"%PDF-1.7 resto"),
            Some(TipoArquivo::Documento("application/pdf"))
        );
        // Executável Windows (MZ) e script não passam.
        assert_eq!(detectar_tipo(b"MZ\x90\x00 programa"), None);
        assert_eq!(detectar_tipo(b"<script>alert(1)</script>"), None);
        assert_eq!(detectar_tipo(b"<svg onload=alert(1)>"), None);
        assert_eq!(
            detectar_tipo("anotações da aula".as_bytes()),
            Some(TipoArquivo::Documento("text/plain"))
        );
    }

    #[test]
    fn extensao_precisa_combinar_com_o_tipo_real() {
        let png = TipoArquivo::Imagem("image/png");
        assert!(extensao_combina("foto.png", &png));
        assert!(!extensao_combina("foto.exe", &png));
        assert!(!extensao_combina("foto.pdf", &png));
        let zip = TipoArquivo::Documento("application/zip");
        assert!(extensao_combina("trabalho.docx", &zip));
        assert!(!extensao_combina("pacote.zip", &zip));
    }

    #[test]
    fn nome_de_arquivo_e_limpo() {
        assert_eq!(limpar_nome_arquivo("../../etc/passwd.txt"), "passwd.txt");
        assert_eq!(limpar_nome_arquivo("C:\\fotos\\praia.jpg"), "praia.jpg");
        assert_eq!(limpar_nome_arquivo("<img src=x>.png"), "<img src=x>.png");
        assert_eq!(limpar_nome_arquivo("..."), "arquivo");
    }

    #[test]
    fn limitador_barra_excesso_na_janela() {
        let mut limitador = Limitador::novo(3);
        assert!(limitador.permitir());
        assert!(limitador.permitir());
        assert!(limitador.permitir());
        assert!(!limitador.permitir());
    }

    #[test]
    fn arquivo_grande_demais_e_recusado_no_inicio() {
        let estado = EstadoChat::novo();
        let resposta = pedir(
            &estado,
            "Pedro",
            json!({"tipo": "arquivo_inicio", "sala": "Geral", "nome": "video.mp4",
                   "tamanho": ARQUIVO_MAX_BYTES + 1}),
        );
        assert_eq!(resposta.unwrap()["tipo"], "erro_arquivo");
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 0);
    }

    #[test]
    fn arquivo_valido_e_distribuido_e_invalido_e_recusado() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        let mut ritmos = Ritmos::novos();
        let mut envio = None;
        let mut mandar = |pedido: Value, envio: &mut Option<EnvioEmAndamento>| {
            tratar_pedido(&estado, "Maria", &pedido, &mut ritmos, envio)
        };

        // PDF de verdade, em dois pedaços.
        let pdf = b"%PDF-1.7 conteudo do trabalho";
        assert!(
            mandar(
                json!({"tipo": "arquivo_inicio", "sala": "Estudos", "nome": "trabalho.pdf",
                   "tamanho": pdf.len()}),
                &mut envio,
            )
            .is_none()
        );
        let metade = pdf.len() / 2;
        assert!(
            mandar(
                json!({"tipo": "arquivo_parte", "dados": BASE64.encode(&pdf[..metade])}),
                &mut envio,
            )
            .is_none()
        );
        assert!(
            mandar(
                json!({"tipo": "arquivo_parte", "dados": BASE64.encode(&pdf[metade..])}),
                &mut envio,
            )
            .is_none()
        );
        assert!(mandar(json!({"tipo": "arquivo_fim"}), &mut envio).is_none());
        let evento: Value = serde_json::from_str(&receptor.try_recv().unwrap()).unwrap();
        assert_eq!(evento["tipo"], "arquivo");
        assert_eq!(evento["nome"], "trabalho.pdf");
        assert_eq!(evento["eh_imagem"], false);
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 0);

        // Executável disfarçado de foto: recusado no fim, nada distribuído.
        let exe = b"MZ programa malicioso";
        mandar(
            json!({"tipo": "arquivo_inicio", "sala": "Geral", "nome": "foto.png",
                   "tamanho": exe.len()}),
            &mut envio,
        );
        mandar(
            json!({"tipo": "arquivo_parte", "dados": BASE64.encode(exe)}),
            &mut envio,
        );
        let resposta = mandar(json!({"tipo": "arquivo_fim"}), &mut envio);
        assert_eq!(resposta.unwrap()["tipo"], "erro_arquivo");
        assert!(receptor.try_recv().is_err());
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 0);
    }

    #[test]
    fn config_websocket_limita_mensagem_e_frame() {
        let config = config_websocket();
        assert_eq!(config.max_message_size, Some(128 * 1024));
        assert_eq!(config.max_frame_size, Some(128 * 1024));
        // Pedaço legítimo (64 KiB em base64 + JSON) cabe com folga.
        assert!(PARTE_BASE64_MAX < MENSAGEM_WS_MAX_BYTES);
    }

    #[test]
    fn parte_base64_gigante_e_recusada_e_libera_a_vaga() {
        let estado = EstadoChat::novo();
        let mut ritmos = Ritmos::novos();
        let mut envio = None;
        tratar_pedido(
            &estado,
            "Pedro",
            &json!({"tipo": "arquivo_inicio", "sala": "Geral", "nome": "foto.png",
                    "tamanho": 1024}),
            &mut ritmos,
            &mut envio,
        );
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 1);
        let gigante = "A".repeat(PARTE_BASE64_MAX + 4);
        let resposta = tratar_pedido(
            &estado,
            "Pedro",
            &json!({"tipo": "arquivo_parte", "dados": gigante}),
            &mut ritmos,
            &mut envio,
        );
        assert_eq!(resposta.unwrap()["tipo"], "erro_arquivo");
        assert!(envio.is_none());
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 0);
    }

    #[test]
    fn fila_de_eventos_e_curta_e_acusa_atraso() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        for i in 0..(FILA_EVENTOS + 8) {
            estado.transmitir(json!({"tipo": "mensagem", "texto": i}));
        }
        // Quem não leu a tempo recebe Lagged (e a conexão é encerrada).
        assert!(matches!(
            receptor.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(_))
        ));
    }

    #[test]
    fn teto_de_conexoes_e_respeitado() {
        let estado = EstadoChat::novo();
        for _ in 0..CONEXOES_MAX {
            assert!(estado.registrar_conexao());
        }
        assert!(!estado.registrar_conexao());
        estado.liberar_conexao();
        assert!(estado.registrar_conexao());
    }

    #[test]
    fn digitando_tem_limite_de_ritmo() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        let mut ritmos = Ritmos::novos();
        let mut recebidos = 0;
        for _ in 0..(DIGITANDO_POR_JANELA + 10) {
            tratar_pedido(
                &estado,
                "Maria",
                &json!({"tipo": "digitando", "sala": "Geral"}),
                &mut ritmos,
                &mut None,
            );
            // Lê na hora para não esbarrar na fila curta de eventos.
            if receptor.try_recv().is_ok() {
                recebidos += 1;
            }
        }
        assert_eq!(recebidos, DIGITANDO_POR_JANELA);
    }

    #[test]
    fn criar_sala_tem_ritmo_e_teto_total() {
        let estado = EstadoChat::novo();
        let mut ritmos = Ritmos::novos();
        for i in 0..SALAS_CRIADAS_POR_JANELA {
            let r = tratar_pedido(
                &estado,
                "Pedro",
                &json!({"tipo": "criar_sala", "nome": format!("Sala {i}")}),
                &mut ritmos,
                &mut None,
            );
            assert!(r.is_none());
        }
        let r = tratar_pedido(
            &estado,
            "Pedro",
            &json!({"tipo": "criar_sala", "nome": "Sala extra"}),
            &mut ritmos,
            &mut None,
        );
        assert_eq!(r.unwrap()["tipo"], "erro_arquivo");
        assert!(!estado.sala_existe("Sala extra"));

        // Teto total: enche até SALAS_MAX e a próxima é recusada.
        let estado = EstadoChat::novo();
        let mut i = 0;
        while estado.listar_salas().len() < SALAS_MAX {
            assert!(estado.criar_sala(&format!("Extra {i}")).is_some());
            i += 1;
        }
        assert_eq!(estado.criar_sala("Uma a mais"), None);
    }

    #[test]
    fn arquivo_fim_depois_do_prazo_e_cancelado_e_libera_a_vaga() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        *estado.envios_em_andamento.lock().unwrap() = 1;
        let pdf = b"%PDF-1.7 trabalho";
        let mut envio = Some(EnvioEmAndamento {
            sala: "Geral".to_string(),
            nome: "trabalho.pdf".to_string(),
            tamanho_declarado: pdf.len(),
            bytes: pdf.to_vec(),
            comecou_em: Instant::now() - ENVIO_TIMEOUT - Duration::from_secs(1),
        });
        let resposta = terminar_envio(&estado, "Maria", &mut envio);
        assert_eq!(resposta.unwrap()["tipo"], "erro_arquivo");
        assert!(envio.is_none());
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 0);
        assert!(receptor.try_recv().is_err());
    }

    #[test]
    fn texto_comecando_com_menor_que_e_recusado() {
        for disfarce in [
            "<!-- comentario -->",
            "<?xml version=\"1.0\"?>",
            "<body onload=alert(1)>",
            "   <div>oi</div>",
            "\u{feff}<html>oi</html>",
        ] {
            assert_eq!(detectar_tipo(disfarce.as_bytes()), None, "{disfarce}");
        }
        // Texto comum, inclusive com < no meio, continua aceito.
        assert_eq!(
            detectar_tipo("# Resumo\nse a < b, entao...".as_bytes()),
            Some(TipoArquivo::Documento("text/plain"))
        );
    }

    /// Monta um ZIP mínimo (entradas guardadas, sem compressão) só com
    /// os nomes dados — o suficiente para conferir a estrutura OOXML.
    fn montar_zip(nomes: &[&str]) -> Vec<u8> {
        let mut zip = Vec::new();
        let mut central = Vec::new();
        for nome in nomes {
            let posicao = zip.len() as u32;
            zip.extend_from_slice(b"PK\x03\x04");
            zip.extend_from_slice(&[0u8; 26]);
            // nome_len fica nos bytes 26..28 do cabeçalho local.
            let nome_len = (nome.len() as u16).to_le_bytes();
            let base = zip.len() - 26;
            zip[base + 22] = nome_len[0];
            zip[base + 23] = nome_len[1];
            zip.extend_from_slice(nome.as_bytes());

            central.extend_from_slice(b"PK\x01\x02");
            central.extend_from_slice(&[0u8; 42]);
            let base = central.len() - 42;
            central[base + 24] = nome_len[0];
            central[base + 25] = nome_len[1];
            central[base + 38..base + 42].copy_from_slice(&posicao.to_le_bytes());
            central.extend_from_slice(nome.as_bytes());
        }
        let inicio_central = zip.len() as u32;
        let tamanho_central = central.len() as u32;
        zip.extend_from_slice(&central);
        zip.extend_from_slice(b"PK\x05\x06");
        zip.extend_from_slice(&[0u8; 18]);
        let base = zip.len() - 18;
        let total = (nomes.len() as u16).to_le_bytes();
        zip[base + 6] = total[0];
        zip[base + 7] = total[1];
        zip[base + 8..base + 12].copy_from_slice(&tamanho_central.to_le_bytes());
        zip[base + 12..base + 16].copy_from_slice(&inicio_central.to_le_bytes());
        zip
    }

    #[test]
    fn zip_renomeado_nao_vira_documento() {
        // ZIP qualquer renomeado para .docx: sem a estrutura, recusado.
        let zip_comum = montar_zip(&["foto.png", "leia-me.txt"]);
        assert!(!estrutura_ooxml_valida("trabalho.docx", &zip_comum));
        // Só [Content_Types].xml, sem a parte principal: recusado.
        let incompleto = montar_zip(&["[Content_Types].xml"]);
        assert!(!estrutura_ooxml_valida("trabalho.docx", &incompleto));
        // Estrutura de cada formato: aceita, e só no formato certo.
        let docx = montar_zip(&["[Content_Types].xml", "word/document.xml"]);
        assert!(estrutura_ooxml_valida("trabalho.docx", &docx));
        assert!(!estrutura_ooxml_valida("planilha.xlsx", &docx));
        let xlsx = montar_zip(&["[Content_Types].xml", "xl/workbook.xml"]);
        assert!(estrutura_ooxml_valida("planilha.xlsx", &xlsx));
        let pptx = montar_zip(&["[Content_Types].xml", "ppt/presentation.xml"]);
        assert!(estrutura_ooxml_valida("slides.pptx", &pptx));
        // ZIP malformado (só a assinatura) não passa.
        assert!(!estrutura_ooxml_valida(
            "trabalho.docx",
            b"PK\x03\x04 resto"
        ));
        assert_eq!(entradas_zip(b"nao e zip"), None);
    }

    #[test]
    fn zip_renomeado_e_recusado_no_fim_do_envio() {
        let estado = EstadoChat::novo();
        let mut receptor = estado.transmissor.subscribe();
        *estado.envios_em_andamento.lock().unwrap() = 1;
        let zip_comum = montar_zip(&["programa.exe"]);
        let mut envio = Some(EnvioEmAndamento {
            sala: "Geral".to_string(),
            nome: "trabalho.docx".to_string(),
            tamanho_declarado: zip_comum.len(),
            bytes: zip_comum,
            comecou_em: Instant::now(),
        });
        let resposta = terminar_envio(&estado, "Maria", &mut envio);
        assert_eq!(resposta.unwrap()["tipo"], "erro_arquivo");
        assert!(receptor.try_recv().is_err());
        assert_eq!(*estado.envios_em_andamento.lock().unwrap(), 0);
    }

    #[test]
    fn prazos_contra_socket_silencioso() {
        assert_eq!(HANDSHAKE_TIMEOUT, Duration::from_secs(10));
        assert_eq!(ENTRADA_TIMEOUT, Duration::from_secs(10));
        // O ping precisa ser bem mais frequente que o prazo de silêncio,
        // senão quem está só lendo (pong automático) cairia à toa.
        assert!(PING_INTERVALO * 2 < OCIOSO_TIMEOUT);
        let agora = Instant::now();
        assert!(!ocioso_expirou(agora, agora, OCIOSO_TIMEOUT));
        assert!(ocioso_expirou(
            agora - OCIOSO_TIMEOUT,
            agora,
            OCIOSO_TIMEOUT
        ));
    }

    /// Sobe o servidor de verdade numa porta livre, com prazos curtos.
    async fn subir_servidor(prazos: Prazos) -> (Arc<EstadoChat>, std::net::SocketAddr) {
        let estado = EstadoChat::novo();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endereco = listener.local_addr().unwrap();
        let estado_servidor = estado.clone();
        tokio::spawn(async move {
            loop {
                let (stream, addr) = listener.accept().await.unwrap();
                tokio::spawn(tratar_conexao(
                    stream,
                    addr.to_string(),
                    estado_servidor.clone(),
                    prazos,
                ));
            }
        });
        (estado, endereco)
    }

    fn prazos_curtos() -> Prazos {
        Prazos {
            handshake: Duration::from_millis(200),
            entrada: Duration::from_millis(200),
            ping: Duration::from_millis(50),
            ocioso: Duration::from_millis(300),
        }
    }

    #[tokio::test]
    async fn socket_mudo_no_handshake_e_fechado_e_libera_vaga() {
        use tokio::io::AsyncReadExt;
        let (estado, endereco) = subir_servidor(prazos_curtos()).await;
        // Conecta, pede upgrade e fica mudo: o servidor fecha sozinho.
        let mut socket = TcpStream::connect(endereco).await.unwrap();
        socket
            .write_all(b"GET / HTTP/1.1\r\nUpgrade: websocket\r\n\r\n")
            .await
            .unwrap();
        let mut buf = [0u8; 64];
        let lidos = tokio::time::timeout(Duration::from_secs(2), socket.read(&mut buf))
            .await
            .expect("servidor deveria fechar o socket mudo")
            .unwrap_or(0);
        assert_eq!(lidos, 0);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*estado.conexoes.lock().unwrap(), 0);
    }

    #[tokio::test]
    async fn arquivo_grande_chega_inteiro_com_pedido_nao_lido() {
        use tokio::io::AsyncReadExt;
        let (_estado, endereco) = subir_servidor(PRAZOS_PADRAO).await;
        let mut socket = TcpStream::connect(endereco).await.unwrap();
        // Pedido com cabeçalho grande, como o de um proxy: se o servidor
        // responder e fechar sem ler o pedido, o sistema manda RST e a
        // resposta grande (CSS/JS) chega truncada em quem está do outro
        // lado. Esperar antes de ler imita o proxy lento da hospedagem.
        let pedido = format!(
            "GET /style.css HTTP/1.1\r\nHost: exemplo\r\nX-Enchimento: {}\r\nConnection: close\r\n\r\n",
            "a".repeat(8192)
        );
        socket.write_all(pedido.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut resposta = Vec::new();
        let lidos = tokio::time::timeout(Duration::from_secs(5), socket.read_to_end(&mut resposta))
            .await
            .expect("resposta deveria terminar")
            .expect("resposta não pode vir cortada por RST");
        assert!(lidos > CSS.len(), "resposta truncada: {lidos} bytes");
        assert!(
            resposta.ends_with(CSS.as_bytes()),
            "CSS deveria chegar inteiro ({} bytes)",
            CSS.len()
        );
    }

    #[tokio::test]
    async fn quem_nao_manda_o_nome_e_desconectado() {
        let (estado, endereco) = subir_servidor(prazos_curtos()).await;
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{endereco}"))
            .await
            .unwrap();
        // Handshake feito, mas nenhum nome: prazo de entrada encerra.
        let fechou = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Ping(_))) => continue,
                    _ => break true,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(fechou);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(*estado.conexoes.lock().unwrap(), 0);
        assert!(estado.listar_usuarios().is_empty());
    }

    #[tokio::test]
    async fn cliente_silencioso_cai_e_quem_responde_pong_fica() {
        let (estado, endereco) = subir_servidor(prazos_curtos()).await;

        // Silencioso: entra e para de ler (não responde pong).
        let (mut mudo, _) = tokio_tungstenite::connect_async(format!("ws://{endereco}"))
            .await
            .unwrap();
        mudo.send(Message::Text(
            json!({"tipo": "entrar", "nome": "Mudo"}).to_string().into(),
        ))
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(900)).await;
        assert!(
            estado.listar_usuarios().is_empty(),
            "silencioso deveria ter caído: {:?}",
            estado.listar_usuarios()
        );
        drop(mudo);

        // Ativo: lê as mensagens (o pong é automático ao ler) e continua
        // conectado bem além do prazo de silêncio.
        let (mut ativo, _) = tokio_tungstenite::connect_async(format!("ws://{endereco}"))
            .await
            .unwrap();
        ativo
            .send(Message::Text(
                json!({"tipo": "entrar", "nome": "Ativo"})
                    .to_string()
                    .into(),
            ))
            .await
            .unwrap();
        let eco = tokio::time::timeout(Duration::from_secs(3), async {
            let mut mandou = false;
            let comecou = Instant::now();
            loop {
                if !mandou && comecou.elapsed() > Duration::from_millis(800) {
                    ativo
                        .send(Message::Text(
                            json!({"tipo": "mensagem", "sala": "Geral", "texto": "ainda aqui"})
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    mandou = true;
                }
                match ativo.next().await {
                    Some(Ok(Message::Text(texto))) => {
                        let evento: Value = serde_json::from_str(&texto).unwrap();
                        if evento["tipo"] == "mensagem" {
                            break true;
                        }
                    }
                    Some(Ok(_)) => continue,
                    _ => break false,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(eco, "quem responde pong não pode cair por silêncio");
        assert_eq!(estado.listar_usuarios(), vec!["Ativo"]);
    }
}
