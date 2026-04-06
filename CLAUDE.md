# wallet_intelligence

Sistema de identificación y monitoreo de smart wallets en Solana (Pump.fun / bonding curve).

## Arquitectura

- **wallet_scorer.py** — Batch job de scoring histórico. Extrae wallets desde Pump.fun top tokens,
  analiza historial de transacciones vía Helius Enhanced API, calcula PnL con precios de DexScreener,
  genera score 0-100. Wallets con score > 70 = "smart wallet".

- **wallet_monitor.py** — Servicio persistente WebSocket. Monitorea smart wallets en tiempo real
  via Helius WebSocket. Al detectar compra en Pump.fun → dispara alerta Telegram.

- **telegram_alerts.py** — Módulo de alertas. Formatea y envía mensajes a canal Telegram.

## Base de datos

- Host: localhost:5433 (Docker container: nrfi_postgres)
- DB: wallet_intelligence  |  Owner: dex_user / changeme
- **NO modificar nrfi_db bajo ninguna circunstancia**
- TimescaleDB habilitado: tabla `trades` usa hypertable por timestamp

## Ejecución manual (Fase 1)

```bash
cd /root/wallet_intelligence
python3 services/wallet_scorer.py --days 30 --min-trades 10
python3 services/wallet_scorer.py --days 7 --min-trades 5 --top 100
```

## Servicios systemd

```bash
sudo cp systemd/*.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable wallet-scorer wallet-monitor
sudo systemctl start wallet-monitor
```

## Variables de entorno

Copiar `.env.example` a `.env` y completar:
- `HELIUS_API_KEY` — desde dashboard.helius.dev
- `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` — desde @BotFather
- Las demás tienen defaults razonables

## Restricciones

- Solo tokens Pump.fun / bonding curve. NO Raydium, NO Jupiter.
- Scoring requiere mínimo `--min-trades` transacciones para ser válido.
- Rate limiting: Helius free tier = 10 req/s, DexScreener = 300 req/min.
