/*
 * Broker MQTT de DESENVOLVIMENTO (sem TLS, sem autenticação), para testar sem instalar o Mosquitto.
 * Em produção, use o Mosquitto com TLS e autenticação (NRFM-04).
 */
const net = require('net');
const aedes = require('aedes')();
const PORT = Number(process.env.MQTT_PORT || 1883);

net.createServer(aedes.handle).listen(PORT, () => {
  console.log(`[BROKER] MQTT de desenvolvimento na porta ${PORT}`);
});
aedes.on('client', (c) => console.log('[BROKER] conectou:', c.id));
aedes.on('clientDisconnect', (c) => console.log('[BROKER] desconectou:', c.id));
