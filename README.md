# AgroControl IFCE — Backend e Dashboard (MVP)

Recebe as leituras do ESP32 por MQTT, mostra no navegador em tempo real e permite ligar e desligar a válvula (modo manual) ou irrigar automaticamente (máx. 30 s por acionamento).

## Rodar (precisa do Node.js 18 ou mais novo)

```
npm install
npm run broker        # terminal 1: broker MQTT de desenvolvimento (porta 1883)
npm start             # terminal 2: servidor + dashboard em http://localhost:3000
npm run simulador     # terminal 3 (opcional): nós falsos para testar sem hardware
```

Com o ESP32 real, não use o simulador. No `agrocontrol_esp32.ino`, coloque em `MQTT_HOST` o IP do computador
que roda o broker (descubra com `ip a` ou `hostname -I`) e deixe o computador e o ESP32 na mesma rede Wi-Fi.
Se o firewall bloquear, libere as portas 1883 e 3000.

Para usar o Mosquitto no lugar do `npm run broker`: `mosquitto -p 1883` (versões novas exigem
`listener 1883` e `allow_anonymous true` num arquivo de configuração, apenas para testes).

## Variáveis (opcionais)
`PORT` (3000), `MQTT_URL` (mqtt://localhost:1883), `AUTO_IRRIGACAO=true`, `SEM_SINAL_S` (90).

## API
| Rota | Função |
|---|---|
| `GET /api/zonas` | Estado atual de cada zona |
| `GET /api/zonas/:id/historico?limite=100` | Últimas leituras |
| `POST /api/zonas/:id/irrigar` `{"duracao_s":20}` | Abre a válvula (limitado a 30 s) |
| `POST /api/zonas/:id/parar` | Fecha a válvula |
| `GET/POST /api/config` | Modo (`{"auto":false}` = manual) e faixa ideal |
| `GET /api/eventos`, `GET /api/saude` | Eventos recentes e estado do servidor |

Tempo real: WebSocket em `/ws`.

## Limitações do MVP (a evoluir)
- Sem login (previsto para a versão 1.1) e sem TLS no broker de desenvolvimento.
- Histórico em arquivo `data/leituras.jsonl`, não em PostgreSQL.
- Limites de status: só a faixa ideal 55–75 % vem do protótipo do viveiro. Crítico (< 30 %) e Encharcado (> 90 %) são valores provisórios em `server.js`.
- O firmware ainda não envia identificador de comando.
