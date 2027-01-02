// Conversa — cliente web do chat.
// Tudo que vem de outras pessoas entra na página como texto (textContent),
// nunca como HTML: nome, mensagem e nome de arquivo não viram código.

"use strict";

const $ = (id) => document.getElementById(id);

const LIMITE_ARQUIVO = 2 * 1024 * 1024; // 2 MB, mesmo limite do servidor
const PEDACO_ARQUIVO = 48 * 1024; // pedaços do envio (antes do base64)
const CORES_AVATAR = [
  "#5b5fc7", "#8764b8", "#038387", "#ca5010", "#986f0b",
  "#498205", "#0078d4", "#c239b3", "#69797e", "#8e562e",
];

const estado = {
  ws: null,
  meuNome: "",
  salas: [], // nomes das salas
  salaAtual: "Geral",
  usuarios: [], // quem está online
  mensagens: new Map(), // sala -> [eventos]
  naoLidas: new Map(), // sala -> quantidade
  ultima: new Map(), // sala -> {texto, hora}
  digitando: new Map(), // sala -> Map(nome -> timeout)
  vista: "conversas", // "conversas" (Chat), "equipes" ou "contatos" (Pessoas)
  busca: "",
  filtroNaoLidas: false, // chip "Não lidas" da lista de salas
  abaConversa: "conversa", // "conversa" ou "arquivos" (só fotos e documentos)
  somLigado: localStorage.getItem("conversa-som") === "1",
  enviandoArquivo: false,
  cancelarEnvio: false,
};

// ---------- utilidades ----------

function corDoNome(nome) {
  let soma = 0;
  for (const letra of nome) soma = (soma * 31 + letra.codePointAt(0)) >>> 0;
  return CORES_AVATAR[soma % CORES_AVATAR.length];
}

function iniciais(nome) {
  const partes = nome.trim().split(/\s+/);
  const primeira = partes[0]?.[0] ?? "?";
  const segunda = partes.length > 1 ? partes[partes.length - 1][0] : "";
  return (primeira + segunda).toUpperCase();
}

function criarAvatar(nome, comPontoOnline = false) {
  const avatar = document.createElement("span");
  avatar.className = "avatar";
  avatar.style.background = corDoNome(nome);
  avatar.textContent = iniciais(nome);
  if (comPontoOnline) {
    const ponto = document.createElement("span");
    ponto.className = "ponto-online";
    avatar.appendChild(ponto);
  }
  return avatar;
}

function formatarTamanho(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${Math.round(bytes / 1024)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1).replace(".", ",")} MB`;
}

function totalNaoLidas() {
  let total = 0;
  for (const qtd of estado.naoLidas.values()) total += qtd;
  return total;
}

function atualizarTitulo() {
  const total = totalNaoLidas();
  document.title = total > 0 ? `(${total}) Conversa` : "Conversa — chat em tempo real";
}

// ---------- tema claro/escuro ----------

// A primeira pintura já vem com o tema certo (script no <head>); aqui só
// trocamos, lembramos a escolha e seguimos o sistema se não houver escolha.
function temaEscuroAtivo() {
  return document.documentElement.dataset.tema === "escuro";
}

function atualizarBotoesTema() {
  const escuro = temaEscuroAtivo();
  for (const id of ["btn-tema", "btn-tema-entrada"]) {
    const botao = $(id);
    botao.setAttribute("aria-pressed", String(escuro));
    botao.title = escuro ? "Ativar modo claro" : "Ativar modo escuro";
    botao.setAttribute("aria-label", botao.title);
    botao.querySelector(".icone-lua").hidden = escuro;
    botao.querySelector(".icone-sol").hidden = !escuro;
  }
  $("rotulo-tema").textContent = escuro ? "Modo claro" : "Modo escuro";
  document.querySelector('meta[name="theme-color"]').content =
    escuro ? "#292929" : "#464775";
}

function aplicarTema(escuro, lembrar) {
  if (escuro) document.documentElement.dataset.tema = "escuro";
  else delete document.documentElement.dataset.tema;
  if (lembrar) localStorage.setItem("conversa-tema", escuro ? "escuro" : "claro");
  atualizarBotoesTema();
}

for (const id of ["btn-tema", "btn-tema-entrada"]) {
  $(id).addEventListener("click", () => aplicarTema(!temaEscuroAtivo(), true));
}
window.matchMedia("(prefers-color-scheme: dark)")
  .addEventListener("change", (evento) => {
    if (!localStorage.getItem("conversa-tema")) aplicarTema(evento.matches, false);
  });
atualizarBotoesTema();

// ---------- conexão ----------

function conectar(nome) {
  const protocolo = location.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(`${protocolo}//${location.host}`);
  estado.ws = ws;

  ws.onopen = () => ws.send(JSON.stringify({ tipo: "entrar", nome }));

  ws.onmessage = (evento) => {
    let dados;
    try {
      dados = JSON.parse(evento.data);
    } catch {
      return;
    }
    tratarEvento(dados);
  };

  ws.onclose = () => {
    const status = $("status-conexao");
    status.textContent = "desconectado";
    status.className = "status";
    $("campo-mensagem").disabled = true;
    $("btn-enviar").disabled = true;
    $("btn-anexar").disabled = true;
    $("btn-emoji").disabled = true;
  };
}

function enviarPedido(pedido) {
  if (estado.ws?.readyState === WebSocket.OPEN) {
    estado.ws.send(JSON.stringify(pedido));
  }
}

function tratarEvento(dados) {
  switch (dados.tipo) {
    case "bem_vindo":
      estado.meuNome = dados.nome;
      estado.salas = dados.salas;
      estado.usuarios = dados.usuarios;
      localStorage.setItem("conversa-nome", dados.nome);
      entrarNoApp();
      break;
    case "erro": {
      const erro = $("erro-entrada");
      erro.textContent = dados.texto;
      erro.hidden = false;
      $("btn-entrar").disabled = false;
      estado.ws?.close();
      break;
    }
    case "presenca":
      estado.usuarios = dados.usuarios;
      desenharTudo();
      break;
    case "sala_criada":
      if (!estado.salas.includes(dados.sala)) estado.salas.push(dados.sala);
      desenharTudo();
      break;
    case "mensagem":
    case "arquivo":
      receberMensagem(dados);
      break;
    case "sistema":
      guardarMensagem(dados);
      if (dados.sala === estado.salaAtual) desenharMensagens();
      break;
    case "digitando":
      marcarDigitando(dados.sala, dados.nome);
      break;
    case "erro_arquivo":
      mostrarAviso("Ops", dados.texto, null);
      break;
  }
}

function entrarNoApp() {
  $("entrada").hidden = true;
  $("app").hidden = false;
  $("meu-nome").textContent = estado.meuNome;
  const meuAvatar = criarAvatar(estado.meuNome, true);
  meuAvatar.id = "meu-avatar";
  $("meu-avatar").replaceWith(meuAvatar);
  const status = $("status-conexao");
  status.textContent = "conectado";
  status.className = "status conectado";
  $("campo-mensagem").disabled = false;
  $("btn-enviar").disabled = false;
  $("btn-anexar").disabled = false;
  $("btn-emoji").disabled = false;
  atualizarBotaoSom();
  atualizarBotaoNotificacoes();
  desenharTudo();
  $("campo-mensagem").focus();
}

// ---------- mensagens ----------

function guardarMensagem(dados) {
  if (!estado.mensagens.has(dados.sala)) estado.mensagens.set(dados.sala, []);
  estado.mensagens.get(dados.sala).push(dados);
}

function resumoDaMensagem(dados) {
  if (dados.tipo === "arquivo") {
    return dados.eh_imagem ? "Foto" : `Documento: ${dados.nome}`;
  }
  return dados.texto;
}

function receberMensagem(dados) {
  guardarMensagem(dados);
  const minha = dados.remetente === estado.meuNome;
  estado.ultima.set(dados.sala, {
    texto: `${minha ? "Você" : dados.remetente}: ${resumoDaMensagem(dados)}`,
    hora: dados.hora,
  });
  limparDigitando(dados.sala, dados.remetente);

  const estouVendo = dados.sala === estado.salaAtual && !document.hidden;
  if (!minha && !estouVendo) {
    estado.naoLidas.set(dados.sala, (estado.naoLidas.get(dados.sala) ?? 0) + 1);
    avisarNovaMensagem(dados);
  }
  if (dados.sala === estado.salaAtual) desenharMensagens();
  desenharTudo();
}

function desenharMensagens() {
  const caixa = $("mensagens");
  caixa.replaceChildren();
  let eventos = estado.mensagens.get(estado.salaAtual) ?? [];
  if (estado.abaConversa === "arquivos") {
    eventos = eventos.filter((dados) => dados.tipo === "arquivo");
  }
  if (eventos.length > 0) {
    const divisor = document.createElement("div");
    divisor.className = "divisor-dia";
    divisor.textContent = "Hoje";
    caixa.appendChild(divisor);
  } else if (estado.abaConversa === "arquivos") {
    const vazio = document.createElement("p");
    vazio.className = "mensagens-vazias";
    vazio.textContent = "Nenhuma foto ou documento nesta sala ainda.";
    caixa.appendChild(vazio);
  }
  let anterior = null;
  for (const dados of eventos) {
    if (dados.tipo === "sistema") {
      caixa.appendChild(linhaSistema(dados));
      anterior = null;
      continue;
    }
    // Agrupamento: mensagens seguidas da mesma pessoa não repetem
    // avatar nem nome, como nos aplicativos de conversa de trabalho.
    const agrupada = anterior?.remetente === dados.remetente;
    caixa.appendChild(linhaMensagem(dados, agrupada));
    anterior = dados;
  }
  caixa.scrollTop = caixa.scrollHeight;
}

function linhaSistema(dados) {
  const linha = document.createElement("div");
  linha.className = "aviso-sistema";
  linha.textContent = dados.texto;
  return linha;
}

const SVG_ENTREGUE =
  '<svg viewBox="0 0 24 24" aria-label="entregue"><path d="M20 6 9 17l-5-5"/></svg>';
const SVG_DOC =
  '<svg viewBox="0 0 24 24"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6"/><path d="M16 13H8M16 17H8M10 9H8"/></svg>';

function linhaMensagem(dados, agrupada = false) {
  const minha = dados.remetente === estado.meuNome;
  const linha = document.createElement("div");
  linha.className =
    "linha-msg" + (minha ? " minha" : "") + (agrupada ? " agrupada" : "");
  linha.appendChild(criarAvatar(dados.remetente));

  const coluna = document.createElement("div");
  coluna.className = "coluna-msg";
  if (!minha && !agrupada) {
    const autor = document.createElement("div");
    autor.className = "autor";
    const nome = document.createElement("span");
    nome.textContent = dados.remetente;
    const hora = document.createElement("span");
    hora.className = "autor-hora";
    hora.textContent = dados.hora;
    autor.append(nome, hora);
    coluna.appendChild(autor);
  }
  const bolha = document.createElement("div");
  bolha.className = "bolha";

  if (dados.tipo === "arquivo" && dados.eh_imagem) {
    const img = document.createElement("img");
    img.className = "foto";
    img.alt = dados.nome;
    img.addEventListener("load", () => {
      const caixa = $("mensagens");
      caixa.scrollTop = caixa.scrollHeight;
    });
    img.src = urlDoArquivo(dados);
    bolha.appendChild(img);
  } else if (dados.tipo === "arquivo") {
    bolha.appendChild(cartaoDocumento(dados));
  } else {
    const texto = document.createElement("div");
    texto.className = "texto";
    texto.textContent = dados.texto;
    bolha.appendChild(texto);
  }

  const meta = document.createElement("div");
  meta.className = "meta";
  if (minha || agrupada) {
    const hora = document.createElement("span");
    hora.textContent = dados.hora;
    meta.appendChild(hora);
  }
  if (minha) {
    // O servidor devolveu a mensagem para todo mundo: entregue (✓).
    // Não fingimos "lido": não há confirmação de leitura no protocolo.
    const entregue = document.createElement("span");
    entregue.innerHTML = SVG_ENTREGUE;
    meta.appendChild(entregue);
  }
  if (meta.childNodes.length > 0) bolha.appendChild(meta);
  coluna.appendChild(bolha);
  linha.appendChild(coluna);
  return linha;
}

// Arquivo vira Blob local: a imagem mostra sem sair do navegador e o
// documento só baixa quando a pessoa clica (nunca abre sozinho).
function urlDoArquivo(dados) {
  if (!dados._url) {
    const binario = atob(dados.dados);
    const bytes = new Uint8Array(binario.length);
    for (let i = 0; i < binario.length; i++) bytes[i] = binario.charCodeAt(i);
    dados._url = URL.createObjectURL(new Blob([bytes], { type: dados.mime }));
  }
  return dados._url;
}

function cartaoDocumento(dados) {
  const cartao = document.createElement("a");
  cartao.className = "cartao-doc";
  cartao.href = urlDoArquivo(dados);
  cartao.download = dados.nome;

  const icone = document.createElement("span");
  icone.className = "doc-icone";
  icone.innerHTML = SVG_DOC;

  const texto = document.createElement("span");
  texto.className = "doc-texto";
  const nome = document.createElement("span");
  nome.className = "doc-nome";
  nome.textContent = dados.nome;
  const info = document.createElement("span");
  info.className = "doc-info";
  info.textContent = `${formatarTamanho(dados.tamanho)} · baixar`;
  texto.append(nome, info);

  cartao.append(icone, texto);
  return cartao;
}

// ---------- digitando ----------

function marcarDigitando(sala, nome) {
  if (nome === estado.meuNome) return;
  if (!estado.digitando.has(sala)) estado.digitando.set(sala, new Map());
  const daSala = estado.digitando.get(sala);
  clearTimeout(daSala.get(nome));
  daSala.set(nome, setTimeout(() => limparDigitando(sala, nome), 3000));
  desenharDigitando();
  desenharLista();
}

function limparDigitando(sala, nome) {
  const daSala = estado.digitando.get(sala);
  if (!daSala?.has(nome)) return;
  clearTimeout(daSala.get(nome));
  daSala.delete(nome);
  desenharDigitando();
  desenharLista();
}

function nomesDigitando(sala) {
  return [...(estado.digitando.get(sala)?.keys() ?? [])];
}

function desenharDigitando() {
  const nomes = nomesDigitando(estado.salaAtual);
  const linha = $("digitando");
  if (nomes.length === 0) {
    linha.hidden = true;
    return;
  }
  linha.replaceChildren();
  const pontinhos = document.createElement("span");
  pontinhos.className = "pontinhos";
  pontinhos.innerHTML = "<i></i><i></i><i></i>";
  const texto = document.createElement("span");
  texto.textContent =
    nomes.length === 1
      ? `${nomes[0]} está digitando…`
      : `${nomes.join(", ")} estão digitando…`;
  linha.append(pontinhos, texto);
  linha.hidden = false;
}

// ---------- notificações ----------

function avisarNovaMensagem(dados) {
  const resumo = resumoDaMensagem(dados);
  mostrarAviso(`${dados.remetente} · ${dados.sala}`, resumo, dados.sala, dados.remetente);
  tocarSom();
  atualizarTitulo();
  if ("Notification" in window && Notification.permission === "granted" && document.hidden) {
    new Notification(`${dados.remetente} em ${dados.sala}`, { body: resumo });
  }
}

function mostrarAviso(titulo, texto, sala, autor) {
  const aviso = document.createElement("div");
  aviso.className = "aviso";
  if (autor) aviso.appendChild(criarAvatar(autor));
  const corpo = document.createElement("div");
  const forte = document.createElement("strong");
  forte.textContent = titulo;
  const span = document.createElement("span");
  span.textContent = texto;
  corpo.append(forte, span);
  aviso.appendChild(corpo);
  aviso.addEventListener("click", () => {
    if (sala) abrirSala(sala);
    aviso.remove();
  });
  $("avisos").appendChild(aviso);
  setTimeout(() => aviso.remove(), 7000);
}

let contextoAudio = null;
function tocarSom() {
  if (!estado.somLigado) return;
  try {
    contextoAudio ??= new (window.AudioContext || window.webkitAudioContext)();
    const oscilador = contextoAudio.createOscillator();
    const ganho = contextoAudio.createGain();
    oscilador.frequency.value = 880;
    ganho.gain.setValueAtTime(0.08, contextoAudio.currentTime);
    ganho.gain.exponentialRampToValueAtTime(0.001, contextoAudio.currentTime + 0.25);
    oscilador.connect(ganho).connect(contextoAudio.destination);
    oscilador.start();
    oscilador.stop(contextoAudio.currentTime + 0.25);
  } catch {
    // Sem áudio disponível: a notificação visual continua valendo.
  }
}

function atualizarBotaoSom() {
  $("btn-som").setAttribute("aria-pressed", String(estado.somLigado));
  $("rotulo-som").textContent = estado.somLigado ? "Som ligado" : "Som desligado";
}

function atualizarBotaoNotificacoes() {
  const rotulo = $("rotulo-notificacoes");
  if (!("Notification" in window)) {
    rotulo.textContent = "Notificações indisponíveis";
  } else if (Notification.permission === "granted") {
    rotulo.textContent = "Notificações ativas";
  } else if (Notification.permission === "denied") {
    rotulo.textContent = "Notificações bloqueadas";
  } else {
    rotulo.textContent = "Ativar notificações";
  }
}

// ---------- desenho das listas ----------

function desenharTudo() {
  desenharTrilho();
  desenharLista();
  desenharTopoConversa();
  atualizarTitulo();
}

function badge(quantidade) {
  const selo = document.createElement("span");
  selo.className = "badge";
  selo.textContent = quantidade > 99 ? "99+" : String(quantidade);
  return selo;
}

function desenharTrilho() {
  $("nav-conversas").classList.toggle("ativo", estado.vista === "conversas");
  $("nav-equipes").classList.toggle("ativo", estado.vista === "equipes");
  $("nav-contatos").classList.toggle("ativo", estado.vista === "contatos");
  // Sem selo de contagem em Pessoas: número ali parecia mensagem não lida.
  // Quem está online aparece na lista de pessoas e no topo da conversa.
}

function desenharLista() {
  const lista = $("lista");
  const busca = estado.busca.toLowerCase();
  lista.replaceChildren();
  const titulos = {
    conversas: ["Chat", "Salas de conversa"],
    equipes: ["Equipes", "Salas e canais da equipe"],
    contatos: ["Pessoas", "Quem está online agora"],
  };
  [$("titulo-lista").textContent, $("subtitulo-lista").textContent] =
    titulos[estado.vista];
  $("lista-filtros").hidden = estado.vista === "contatos";
  $("filtro-todas").classList.toggle("ativo", !estado.filtroNaoLidas);
  $("filtro-nao-lidas").classList.toggle("ativo", estado.filtroNaoLidas);

  if (estado.vista === "contatos") {
    // Contatos é só uma lista de quem está online. Sem fixar nem arquivar.
    const pessoas = estado.usuarios.filter((nome) => nome.toLowerCase().includes(busca));
    if (pessoas.length === 0) return listaVazia(lista, "Ninguém online com esse nome.");
    lista.appendChild(secaoDaLista(`Online agora · ${pessoas.length}`));
    for (const nome of pessoas) lista.appendChild(itemContato(nome));
    return;
  }

  const salas = estado.salas
    .filter((sala) => sala.toLowerCase().includes(busca))
    .filter((sala) => !estado.filtroNaoLidas || (estado.naoLidas.get(sala) ?? 0) > 0)
    .sort((a, b) => {
      const horaA = estado.ultima.get(a)?.hora ?? "";
      const horaB = estado.ultima.get(b)?.hora ?? "";
      return horaB.localeCompare(horaA);
    });
  if (salas.length === 0) {
    return listaVazia(lista, estado.filtroNaoLidas
      ? "Nenhuma sala com mensagens não lidas."
      : "Nenhuma sala com esse nome.");
  }
  lista.appendChild(secaoDaLista("Recentes"));
  for (const sala of salas) lista.appendChild(itemConversa(sala));
}

function secaoDaLista(texto) {
  const secao = document.createElement("li");
  secao.className = "lista-secao";
  secao.textContent = texto;
  return secao;
}

function listaVazia(lista, texto) {
  const item = document.createElement("li");
  item.className = "lista-vazia";
  item.textContent = texto;
  lista.appendChild(item);
}

function itemConversa(sala) {
  const item = document.createElement("li");
  const botao = document.createElement("button");
  botao.type = "button";
  botao.className = sala === estado.salaAtual ? "item-lista ativo" : "item-lista";
  const avatarSala = criarAvatar(sala);
  avatarSala.classList.add("avatar-sala-lista");
  botao.appendChild(avatarSala);

  const texto = document.createElement("span");
  texto.className = "item-texto";
  const linha = document.createElement("span");
  linha.className = "item-linha";
  const nome = document.createElement("span");
  nome.className = "item-nome";
  nome.textContent = sala;
  const hora = document.createElement("span");
  hora.className = "item-hora";
  hora.textContent = estado.ultima.get(sala)?.hora ?? "";
  linha.append(nome, hora);

  const preview = document.createElement("span");
  const digitando = nomesDigitando(sala);
  if (digitando.length > 0) {
    preview.className = "item-preview digitando-agora";
    preview.textContent = `${digitando[0]} está digitando…`;
  } else {
    preview.className = "item-preview";
    preview.textContent = estado.ultima.get(sala)?.texto ?? "Nenhuma mensagem ainda";
  }
  texto.append(linha, preview);
  botao.appendChild(texto);

  const naoLidas = estado.naoLidas.get(sala) ?? 0;
  if (naoLidas > 0) botao.appendChild(badge(naoLidas));
  botao.addEventListener("click", () => abrirSala(sala));
  item.appendChild(botao);
  return item;
}

function itemContato(nome) {
  const item = document.createElement("li");
  item.className = "item-lista";
  item.appendChild(criarAvatar(nome, true));
  const texto = document.createElement("span");
  texto.className = "item-texto";
  const linha = document.createElement("span");
  linha.className = "item-linha";
  const nomeEl = document.createElement("span");
  nomeEl.className = "item-nome";
  nomeEl.textContent = nome === estado.meuNome ? `${nome} (você)` : nome;
  linha.appendChild(nomeEl);
  const preview = document.createElement("span");
  preview.className = "item-preview";
  preview.textContent = "online agora";
  texto.append(linha, preview);
  item.appendChild(texto);
  return item;
}

function desenharTopoConversa() {
  $("sala-nome").textContent = estado.salaAtual;
  const avatar = criarAvatar(estado.salaAtual);
  avatar.id = "sala-avatar";
  avatar.classList.add("avatar-sala");
  $("sala-avatar").replaceWith(avatar);
  const outros = estado.usuarios.filter((nome) => nome !== estado.meuNome);
  $("sala-participantes").textContent =
    estado.usuarios.length === 0
      ? ""
      : `${estado.usuarios.length} online · ${estado.usuarios.join(", ")}`;
  void outros;
}

function abrirSala(sala) {
  estado.salaAtual = sala;
  estado.abaConversa = "conversa";
  desenharAbas();
  if (estado.vista === "contatos") estado.vista = "conversas";
  estado.naoLidas.delete(sala);
  desenharTudo();
  desenharMensagens();
  desenharDigitando();
  $("campo-mensagem").focus();
}

// ---------- enviar arquivo ----------

// Foto grande é reduzida no navegador (máx. 1600px, JPEG) antes de enviar:
// menos peso na rede e no servidor, qualidade de sobra para conversa.
async function prepararArquivo(arquivo) {
  if (!arquivo.type.startsWith("image/") || arquivo.type === "image/gif") {
    return arquivo;
  }
  try {
    const bitmap = await createImageBitmap(arquivo);
    const escala = Math.min(1, 1600 / Math.max(bitmap.width, bitmap.height));
    if (escala === 1 && arquivo.size <= LIMITE_ARQUIVO) return arquivo;
    const tela = document.createElement("canvas");
    tela.width = Math.round(bitmap.width * escala);
    tela.height = Math.round(bitmap.height * escala);
    tela.getContext("2d").drawImage(bitmap, 0, 0, tela.width, tela.height);
    const blob = await new Promise((resolve) => tela.toBlob(resolve, "image/jpeg", 0.82));
    if (!blob) return arquivo;
    const nome = arquivo.name.replace(/\.[^.]+$/, "") + ".jpg";
    return new File([blob], nome, { type: "image/jpeg" });
  } catch {
    return arquivo;
  }
}

function bytesParaBase64(bytes) {
  let binario = "";
  const passo = 0x8000;
  for (let i = 0; i < bytes.length; i += passo) {
    binario += String.fromCharCode(...bytes.subarray(i, i + passo));
  }
  return btoa(binario);
}

async function enviarArquivo(arquivoOriginal) {
  if (estado.enviandoArquivo) {
    mostrarAviso("Ops", "Espere o envio atual terminar.", null);
    return;
  }
  const arquivo = await prepararArquivo(arquivoOriginal);
  if (arquivo.size > LIMITE_ARQUIVO) {
    mostrarAviso(
      "Arquivo grande demais",
      `"${arquivo.name}" tem ${formatarTamanho(arquivo.size)}. O limite é 2 MB por arquivo.`,
      null,
    );
    return;
  }

  estado.enviandoArquivo = true;
  estado.cancelarEnvio = false;
  $("envio-nome").textContent = `Enviando ${arquivo.name}…`;
  $("envio-progresso").value = 0;
  $("envio-arquivo").hidden = false;

  try {
    const bytes = new Uint8Array(await arquivo.arrayBuffer());
    enviarPedido({
      tipo: "arquivo_inicio",
      sala: estado.salaAtual,
      nome: arquivo.name,
      tamanho: bytes.length,
    });
    for (let inicio = 0; inicio < bytes.length; inicio += PEDACO_ARQUIVO) {
      if (estado.cancelarEnvio) {
        enviarPedido({ tipo: "arquivo_cancelar" });
        return;
      }
      // Respeita o ritmo da conexão: não enfileira tudo de uma vez.
      while (estado.ws.bufferedAmount > 512 * 1024) {
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      enviarPedido({
        tipo: "arquivo_parte",
        dados: bytesParaBase64(bytes.subarray(inicio, inicio + PEDACO_ARQUIVO)),
      });
      $("envio-progresso").value = Math.round(
        ((inicio + PEDACO_ARQUIVO) / bytes.length) * 100,
      );
    }
    enviarPedido({ tipo: "arquivo_fim" });
  } finally {
    estado.enviandoArquivo = false;
    $("envio-arquivo").hidden = true;
  }
}

// ---------- eventos da página ----------

$("form-entrada").addEventListener("submit", (evento) => {
  evento.preventDefault();
  const nome = $("campo-nome").value.trim();
  if (!nome) return;
  $("erro-entrada").hidden = true;
  $("btn-entrar").disabled = true;
  conectar(nome);
});

$("form-mensagem").addEventListener("submit", (evento) => {
  evento.preventDefault();
  const campo = $("campo-mensagem");
  const texto = campo.value.trim();
  if (!texto) return;
  enviarPedido({ tipo: "mensagem", sala: estado.salaAtual, texto });
  campo.value = "";
});

let ultimoAvisoDigitando = 0;
$("campo-mensagem").addEventListener("input", () => {
  const agora = Date.now();
  if (agora - ultimoAvisoDigitando > 1500) {
    ultimoAvisoDigitando = agora;
    enviarPedido({ tipo: "digitando", sala: estado.salaAtual });
  }
});

$("nav-conversas").addEventListener("click", () => {
  estado.vista = "conversas";
  desenharTudo();
});
$("nav-equipes").addEventListener("click", () => {
  estado.vista = "equipes";
  desenharTudo();
});
$("nav-contatos").addEventListener("click", () => {
  estado.vista = "contatos";
  desenharTudo();
});

$("campo-busca").addEventListener("input", (evento) => {
  estado.busca = evento.target.value;
  desenharLista();
});

$("btn-nova-sala").addEventListener("click", () => {
  $("modal-sala").hidden = false;
  $("campo-sala").focus();
});
$("btn-cancelar-sala").addEventListener("click", () => {
  $("modal-sala").hidden = true;
});
$("form-sala").addEventListener("submit", (evento) => {
  evento.preventDefault();
  const nome = $("campo-sala").value.trim();
  if (!nome) return;
  enviarPedido({ tipo: "criar_sala", nome });
  $("campo-sala").value = "";
  $("modal-sala").hidden = true;
  // Abre a sala nova assim que o servidor confirmar (ou se já existir).
  setTimeout(() => {
    const existente = estado.salas.find(
      (sala) => sala.toLowerCase() === nome.toLowerCase(),
    );
    if (existente) abrirSala(existente);
  }, 300);
});

$("btn-anexar").addEventListener("click", () => $("campo-arquivo").click());
$("campo-arquivo").addEventListener("change", (evento) => {
  const arquivo = evento.target.files[0];
  evento.target.value = "";
  if (arquivo) enviarArquivo(arquivo);
});
$("btn-cancelar-envio").addEventListener("click", () => {
  estado.cancelarEnvio = true;
});

$("btn-som").addEventListener("click", () => {
  estado.somLigado = !estado.somLigado;
  localStorage.setItem("conversa-som", estado.somLigado ? "1" : "0");
  atualizarBotaoSom();
  if (estado.somLigado) tocarSom();
});

$("btn-notificacoes").addEventListener("click", async () => {
  // Permissão só é pedida neste clique, nunca sozinha ao abrir a página.
  if ("Notification" in window && Notification.permission === "default") {
    await Notification.requestPermission();
  }
  atualizarBotaoNotificacoes();
});

document.addEventListener("visibilitychange", () => {
  if (!document.hidden && estado.meuNome) {
    estado.naoLidas.delete(estado.salaAtual);
    desenharTudo();
  }
});

function desenharAbas() {
  const arquivos = estado.abaConversa === "arquivos";
  $("aba-conversa").classList.toggle("ativa", !arquivos);
  $("aba-arquivos").classList.toggle("ativa", arquivos);
  $("aba-conversa").setAttribute("aria-selected", String(!arquivos));
  $("aba-arquivos").setAttribute("aria-selected", String(arquivos));
}
$("aba-conversa").addEventListener("click", () => {
  estado.abaConversa = "conversa";
  desenharAbas();
  desenharMensagens();
});
$("aba-arquivos").addEventListener("click", () => {
  estado.abaConversa = "arquivos";
  desenharAbas();
  desenharMensagens();
});

$("filtro-todas").addEventListener("click", () => {
  estado.filtroNaoLidas = false;
  desenharLista();
});
$("filtro-nao-lidas").addEventListener("click", () => {
  estado.filtroNaoLidas = true;
  desenharLista();
});

// Emoji: painelzinho arredondado acima do compositor, insere no texto.
function fecharEmoji() {
  $("emoji-pop").hidden = true;
  $("btn-emoji").setAttribute("aria-expanded", "false");
}
$("btn-emoji").addEventListener("click", () => {
  const abrir = $("emoji-pop").hidden;
  $("emoji-pop").hidden = !abrir;
  $("btn-emoji").setAttribute("aria-expanded", String(abrir));
});
$("emoji-pop").addEventListener("click", (evento) => {
  const emoji = evento.target.closest("button")?.dataset.emoji;
  if (!emoji) return;
  const campo = $("campo-mensagem");
  campo.setRangeText(emoji, campo.selectionStart, campo.selectionEnd, "end");
  campo.dispatchEvent(new Event("input", { bubbles: true }));
  fecharEmoji();
  campo.focus();
});
document.addEventListener("click", (evento) => {
  if (!$("emoji-pop").hidden &&
      !evento.target.closest(".compositor-area")) fecharEmoji();
});
document.addEventListener("keydown", (evento) => {
  if (evento.key === "Escape") fecharEmoji();
});

// Nome lembrado da última vez: é só digitar (ou confirmar) e entrar.
const nomeLembrado = localStorage.getItem("conversa-nome");
if (nomeLembrado) $("campo-nome").value = nomeLembrado;
$("campo-nome").focus();
