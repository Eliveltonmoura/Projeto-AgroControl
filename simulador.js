/*
 * Simulador de nós ESP32: publica leituras e responde a comandos de irrigação,
 * com os mesmos tópicos e JSON do firmware. Serve para testar o dashboard sem hardware.
 * Uso: node simulador.js            (zona1 e zona2, leitura a cada 5 s)
 *      INTERVALO_S=2 ZONAS=zona1,zona2,zona3 node simulador.js
 */
const mqtt = require('mqtt');
const MQTT_URL = process.env.MQTT_URL || 'mqtt://localhost:1883';
const INTERVALO = Number(process.env.INTERVALO_S || 5) * 1000;
const ZONAS = (process.env.ZONAS || 'zona1,zona2').split(',');
const LIMITE_MS = 30000;

ZONAS.forEach((id, i) => {
  let solo = 40 + i * 25;           // umidade inicial diferente por zona
  let valvula = 'fechada';
  let timer = null;
  const t0 = Date.now();

  const c = mqtt.connect(MQTT_URL, {
    clientId: `sim-${id}`,
    will: { topic: `agrocontrol/${id}/status`, payload: 'offline', retain: true, qos: 1 }
  });

  const pubValvula = (motivo) => c.publish(`agrocontrol/${id}/valvula`,
    JSON.stringify({ zona: id, valvula, motivo }), { retain: true });

  function fecha(motivo) {
    clearTimeout(timer);
    if (valvula === 'aberta') { valvula = 'fechada'; pubValvula(motivo); }
  }

  c.on('connect', () => {
    console.log(`[SIM ${id}] conectado`);
    c.publish(`agrocontrol/${id}/status`, 'online', { retain: true, qos: 1 });
    c.subscribe(`agrocontrol/${id}/comando`, { qos: 1 });
  });

  c.on('message', (_t, payload) => {
    let m; try { m = JSON.parse(payload.toString()); } catch (_) { return; }
    if (m.acao === 'parar') return fecha('comando_parar');
    if (m.acao === 'irrigar') {
      const ms = Math.min((Number(m.duracao_s) || 10) * 1000, LIMITE_MS);
      valvula = 'aberta';
      pubValvula('comando');
      clearTimeout(timer);
      timer = setTimeout(() => fecha(ms >= LIMITE_MS ? 'limite_30s' : 'tempo_concluido'), ms);
    }
  });

  setInterval(() => {
    // com a válvula aberta o solo sobe rápido; fechada, seca devagar
    solo += valvula === 'aberta' ? 6 + Math.random() * 2 : -(0.3 + Math.random() * 0.7);
    solo = Math.max(5, Math.min(98, solo));
    const msg = {
      zona: id,
      solo_pct: Math.round(solo),
      solo_raw: Math.round(2571 - solo * 18.07),
      temp_c: Math.round((29 + Math.random() * 1.5) * 10) / 10,
      umid_ar: Math.round(70 + Math.random() * 10),
      valvula,
      uptime_s: Math.round((Date.now() - t0) / 1000)
    };
    c.publish(`agrocontrol/${id}/leitura`, JSON.stringify(msg));
  }, INTERVALO);
});
