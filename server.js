/*
 * AgroControl IFCE - Backend do MVP
 *  - recebe leituras do ESP32 via MQTT
 *  - classifica o status da umidade do solo
 *  - expõe API REST e WebSocket para o dashboard
 *  - envia comandos de irrigação (limitados a 30 s)
 *
 * Variáveis de ambiente: PORT, MQTT_URL, AUTO_IRRIGACAO=true|false, SEM_SINAL_S
 */
const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const mqtt = require('mqtt');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const MQTT_URL = process.env.MQTT_URL || 'mqtt://localhost:1883';
const MAX_VALVULA_S = 30;                                   // limite fixo do projeto
const SEM_SINAL_MS = Number(process.env.SEM_SINAL_S || 90) * 1000;
const HIST_MAX = 1000;                                      // leituras por zona em memória
const DATA_DIR = path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'leituras.jsonl');
const ZONA_RE = /^[a-zA-Z0-9_-]{1,32}$/;

// Parâmetros de classificação. Somente a faixa ideal (55-75 %) vem do protótipo
// do viveiro; os demais limites são valores PROVISÓRIOS a validar com a equipe.
const config = {
  faixaIdeal: { min: 55, max: 75 },
  limiteCritico: 30,       // abaixo disso: Crítico
  limiteEncharcado: 90,    // acima disso: Encharcado
  auto: process.env.AUTO_IRRIGACAO === 'true',
  autoDuracaoS: 20,
  intervaloMinS: 600       // intervalo mínimo entre irrigações automáticas
};

const zonas = new Map();   // id -> estado
const historico = new Map(); // id -> [leituras]
const eventos = [];        // últimos eventos (mais recente primeiro)

// ---------- utilitários ----------
function classifica(pct) {
  if (typeof pct !== 'number') return 'Desconhecido';
  if (pct < config.limiteCritico) return 'Crítico';
  if (pct < config.faixaIdeal.min) return 'Seco';
  if (pct <= config.faixaIdeal.max) return 'Ideal';
  if (pct <= config.limiteEncharcado) return 'Úmido';
  return 'Encharcado';
}

function getZona(id) {
  if (!zonas.has(id)) {
    zonas.set(id, {
      id, ultima: null, classe: 'Desconhecido', conexao: 'desconhecido',
      valvula: 'fechada', valvulaMotivo: null, ultimaLeituraEm: null,
      ultimaIrrigacaoEm: null, comandoEm: null, fechaEm: null
    });
    historico.set(id, []);
  }
  return zonas.get(id);
}

function publico(z) {
  return {
    id: z.id, ultima: z.ultima, classe: z.classe, conexao: z.conexao,
    valvula: z.valvula, valvulaMotivo: z.valvulaMotivo,
    ultimaLeituraEm: z.ultimaLeituraEm, ultimaIrrigacaoEm: z.ultimaIrrigacaoEm,
    fechaEm: z.valvula === 'aberta' ? z.fechaEm : null
  };
}

function registraEvento(nivel, zona, texto) {
  const ev = { em: Date.now(), nivel, zona, texto };
  eventos.unshift(ev);
  if (eventos.length > 100) eventos.pop();
  broadcast({ tipo: 'evento', dados: ev });
}

const clientes = new Set();
function broadcast(msg) {
  const s = JSON.stringify(msg);
  for (const ws of clientes) if (ws.readyState === 1) ws.send(s);
}

// ---------- persistência simples (JSON Lines) ----------
fs.mkdirSync(DATA_DIR, { recursive: true });
try {
  const linhas = fs.readFileSync(DATA_FILE, 'utf8').split('\n').filter(Boolean).slice(-5000);
  for (const l of linhas) {
    try {
      const r = JSON.parse(l);
      if (!ZONA_RE.test(r.zona)) continue;
      getZona(r.zona);
      const h = historico.get(r.zona);
      h.push(r);
      if (h.length > HIST_MAX) h.shift();
      const z = zonas.get(r.zona);
      z.ultima = r; z.classe = classifica(r.solo_pct); z.ultimaLeituraEm = r.em;
    } catch (_) { /* linha inválida: ignora */ }
  }
} catch (_) { /* arquivo ainda não existe */ }

// ---------- MQTT ----------
const cliente = mqtt.connect(MQTT_URL, { reconnectPeriod: 3000 });
let mqttOk = false;

cliente.on('connect', () => {
  mqttOk = true;
  console.log('[MQTT] conectado a', MQTT_URL);
  cliente.subscribe(['agrocontrol/+/leitura', 'agrocontrol/+/valvula', 'agrocontrol/+/status'], { qos: 1 });
  broadcast({ tipo: 'sistema', dados: { mqtt: true } });
});
cliente.on('close', () => { mqttOk = false; broadcast({ tipo: 'sistema', dados: { mqtt: false } }); });
cliente.on('error', (e) => console.error('[MQTT] erro:', e.message));

cliente.on('message', (topic, payload) => {
  const [, id, tipo] = topic.split('/');
  if (!ZONA_RE.test(id || '')) return;
  const txt = payload.toString();

  if (tipo === 'status') {
    const z = getZona(id);
    const novo = txt === 'online' ? 'online' : 'offline';
    if (z.conexao !== novo) {
      z.conexao = novo;
      registraEvento(novo === 'online' ? 'info' : 'alerta', id, novo === 'online' ? 'Nó conectado' : 'Nó desconectado');
      broadcast({ tipo: 'zona', dados: publico(z) });
    }
    return;
  }

  let obj;
  try { obj = JSON.parse(txt); } catch (_) { return; }

  if (tipo === 'leitura') {
    if (typeof obj.solo_pct !== 'number' || obj.solo_pct < 0 || obj.solo_pct > 100) return;
    const z = getZona(id);
    const agora = Date.now();
    const leitura = {
      zona: id, em: agora,
      solo_pct: obj.solo_pct,
      solo_raw: Number.isFinite(obj.solo_raw) ? obj.solo_raw : null,
      temp_c: Number.isFinite(obj.temp_c) ? obj.temp_c : null,
      umid_ar: Number.isFinite(obj.umid_ar) ? obj.umid_ar : null
    };
    const classeAnterior = z.classe;
    z.ultima = leitura; z.ultimaLeituraEm = agora;
    z.classe = classifica(leitura.solo_pct);
    if (z.conexao !== 'online') z.conexao = 'online';
    if (obj.valvula === 'aberta' || obj.valvula === 'fechada') z.valvula = obj.valvula;

    const h = historico.get(id);
    h.push(leitura);
    if (h.length > HIST_MAX) h.shift();
    fs.appendFile(DATA_FILE, JSON.stringify(leitura) + '\n', () => {});

    if (z.classe === 'Crítico' && classeAnterior !== 'Crítico') {
      registraEvento('alerta', id, `Umidade crítica: ${leitura.solo_pct}%`);
    }
    broadcast({ tipo: 'leitura', dados: leitura });
    broadcast({ tipo: 'zona', dados: publico(z) });
    avaliaAuto(z);
    return;
  }

  if (tipo === 'valvula') {
    const z = getZona(id);
    if (obj.valvula !== 'aberta' && obj.valvula !== 'fechada') return;
    z.valvula = obj.valvula;
    if (obj.valvula === 'fechada') z.fechaEm = null;
    z.valvulaMotivo = typeof obj.motivo === 'string' ? obj.motivo.slice(0, 40) : null;
    let texto = `Válvula ${obj.valvula}` + (z.valvulaMotivo ? ` (${z.valvulaMotivo})` : '');
    if (obj.valvula === 'aberta' && z.comandoEm) {
      texto += ` — confirmada em ${((Date.now() - z.comandoEm) / 1000).toFixed(1)} s`;
      z.comandoEm = null;
    }
    registraEvento('info', id, texto);
    broadcast({ tipo: 'zona', dados: publico(z) });
  }
});

function enviaComando(id, corpo) {
  if (!mqttOk) return false;
  cliente.publish(`agrocontrol/${id}/comando`, JSON.stringify(corpo), { qos: 1 });
  return true;
}

function irrigar(id, duracaoS, origem) {
  const z = getZona(id);
  const d = Math.min(Math.max(Math.round(duracaoS), 1), MAX_VALVULA_S);
  if (!enviaComando(id, { acao: 'irrigar', duracao_s: d })) return null;
  z.comandoEm = Date.now();
  z.ultimaIrrigacaoEm = Date.now();
  z.fechaEm = Date.now() + d * 1000;
  registraEvento('info', id, `Irrigação ${origem} solicitada: ${d} s`);
  return d;
}

function avaliaAuto(z) {
  if (!config.auto || z.valvula !== 'fechada') return;
  if (z.classe !== 'Seco' && z.classe !== 'Crítico') return;
  if (z.ultimaIrrigacaoEm && Date.now() - z.ultimaIrrigacaoEm < config.intervaloMinS * 1000) return;
  irrigar(z.id, config.autoDuracaoS, 'automática');
}

// Detecta nó mudo (sem leituras)
setInterval(() => {
  const agora = Date.now();
  for (const z of zonas.values()) {
    if (z.ultimaLeituraEm && z.conexao === 'online' && agora - z.ultimaLeituraEm > SEM_SINAL_MS) {
      z.conexao = 'sem_sinal';
      registraEvento('alerta', z.id, `Sem leituras há mais de ${SEM_SINAL_MS / 1000} s`);
      broadcast({ tipo: 'zona', dados: publico(z) });
    }
  }
}, 5000);

// ---------- API REST ----------
const app = express();
app.use(express.json({ limit: '10kb' }));
app.use(express.static(path.join(__dirname, 'public')));

app.get('/api/saude', (_req, res) => res.json({ ok: true, mqtt: mqttOk, zonas: zonas.size }));
app.get('/api/zonas', (_req, res) => res.json([...zonas.values()].map(publico)));
app.get('/api/config', (_req, res) => res.json({ ...config, maxValvulaS: MAX_VALVULA_S }));
app.get('/api/eventos', (_req, res) => res.json(eventos));

app.get('/api/zonas/:id/historico', (req, res) => {
  const h = historico.get(req.params.id);
  if (!h) return res.status(404).json({ erro: 'zona desconhecida' });
  const lim = Math.min(Math.max(parseInt(req.query.limite, 10) || 100, 1), HIST_MAX);
  res.json(h.slice(-lim));
});

app.post('/api/zonas/:id/irrigar', (req, res) => {
  const id = req.params.id;
  if (!ZONA_RE.test(id) || !zonas.has(id)) return res.status(404).json({ erro: 'zona desconhecida' });
  const dur = Number(req.body && req.body.duracao_s);
  if (!Number.isFinite(dur) || dur <= 0) return res.status(400).json({ erro: 'duracao_s inválida' });
  if (config.auto) return res.status(409).json({ erro: 'modo automático ativo: mude para o modo manual' });
  const z = zonas.get(id);
  if (z.conexao !== 'online') return res.status(409).json({ erro: 'nó sem conexão' });
  if (z.valvula === 'aberta') return res.status(409).json({ erro: 'válvula já está aberta' });
  const d = irrigar(id, dur, 'manual');
  if (d === null) return res.status(503).json({ erro: 'broker MQTT indisponível' });
  res.status(202).json({ ok: true, duracao_s: d, limitada: d !== Math.round(dur) });
});

app.post('/api/zonas/:id/parar', (req, res) => {
  const id = req.params.id;
  if (!ZONA_RE.test(id) || !zonas.has(id)) return res.status(404).json({ erro: 'zona desconhecida' });
  if (!enviaComando(id, { acao: 'parar' })) return res.status(503).json({ erro: 'broker MQTT indisponível' });
  registraEvento('info', id, 'Parada solicitada');
  res.status(202).json({ ok: true });
});

app.post('/api/config', (req, res) => {
  const b = req.body || {};
  if (typeof b.auto === 'boolean') config.auto = b.auto;
  if (b.faixaIdeal) {
    const { min, max } = b.faixaIdeal;
    if (Number.isFinite(min) && Number.isFinite(max) && min >= 0 && max <= 100 && min < max) {
      config.faixaIdeal = { min, max };
    } else return res.status(400).json({ erro: 'faixaIdeal inválida' });
  }
  registraEvento('info', '-', `Modo alterado para ${config.auto ? 'automático' : 'manual'}`);
  for (const z of zonas.values()) { z.classe = classifica(z.ultima && z.ultima.solo_pct); }
  broadcast({ tipo: 'config', dados: config });
  res.json(config);
});

// ---------- servidor HTTP + WebSocket ----------
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });
wss.on('connection', (ws) => {
  clientes.add(ws);
  ws.send(JSON.stringify({ tipo: 'snapshot', dados: {
    zonas: [...zonas.values()].map(publico), eventos, config, mqtt: mqttOk
  } }));
  ws.on('close', () => clientes.delete(ws));
  ws.on('error', () => clientes.delete(ws));
});

server.listen(PORT, () => console.log(`[HTTP] dashboard em http://localhost:${PORT}`));
