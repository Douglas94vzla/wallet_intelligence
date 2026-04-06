-- wallet_intelligence schema
-- Run as: psql -h localhost -p 5433 -U dex_user -d wallet_intelligence -f schema.sql

-- ── Extensions ───────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- ── Wallets ───────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS wallets (
    address         TEXT PRIMARY KEY,
    first_seen      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_scored     TIMESTAMPTZ,
    score           NUMERIC(5,2),
    is_smart        BOOLEAN GENERATED ALWAYS AS (score >= 70) STORED,
    win_rate        NUMERIC(5,4),        -- 0.0–1.0
    total_trades    INT,
    pnl_sol_30d     NUMERIC(20,9),
    pnl_usd_30d     NUMERIC(20,2),
    pnl_sol_7d      NUMERIC(20,9),
    pnl_usd_7d      NUMERIC(20,2),
    pnl_sol_1d      NUMERIC(20,9),
    pnl_usd_1d      NUMERIC(20,2),
    avg_win_sol     NUMERIC(20,9),
    avg_loss_sol    NUMERIC(20,9),
    profit_factor   NUMERIC(10,4),       -- avg_win / avg_loss
    max_drawdown    NUMERIC(10,4),       -- fraction, 0.0–1.0
    consecutive_days_positive  INT,
    consecutive_weeks_positive INT,
    metadata        JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_wallets_score ON wallets (score DESC) WHERE score IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_wallets_smart ON wallets (is_smart) WHERE is_smart = TRUE;

-- ── Trades ────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS trades (
    id              BIGSERIAL,
    wallet_address  TEXT NOT NULL REFERENCES wallets(address) ON DELETE CASCADE,
    signature       TEXT NOT NULL,
    block_time      TIMESTAMPTZ NOT NULL,
    token_mint      TEXT NOT NULL,
    token_symbol    TEXT,
    side            TEXT NOT NULL CHECK (side IN ('buy', 'sell')),
    sol_amount      NUMERIC(20,9) NOT NULL,
    token_amount    NUMERIC(30,9),
    price_usd       NUMERIC(20,9),          -- price at execution
    pnl_sol         NUMERIC(20,9),          -- NULL for buys, realized for sells
    pnl_usd         NUMERIC(20,2),
    is_pump_fun     BOOLEAN DEFAULT TRUE,
    raw_tx          JSONB,
    PRIMARY KEY (id, block_time)
);

SELECT create_hypertable('trades', 'block_time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_trades_wallet ON trades (wallet_address, block_time DESC);
CREATE INDEX IF NOT EXISTS idx_trades_token  ON trades (token_mint, block_time DESC);
CREATE INDEX IF NOT EXISTS idx_trades_sig    ON trades (signature);

-- ── Token prices cache ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS token_prices (
    token_mint      TEXT NOT NULL,
    ts              TIMESTAMPTZ NOT NULL,
    price_usd       NUMERIC(20,9) NOT NULL,
    source          TEXT DEFAULT 'dexscreener',
    PRIMARY KEY (token_mint, ts)
);

SELECT create_hypertable('token_prices', 'ts', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_prices_mint ON token_prices (token_mint, ts DESC);

-- ── Scoring history ───────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS scoring_runs (
    id              BIGSERIAL PRIMARY KEY,
    run_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    wallets_scanned INT,
    smart_wallets   INT,
    days_analyzed   INT,
    min_trades      INT,
    duration_secs   NUMERIC(10,2)
);

-- ── Alerts log ────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alerts_sent (
    id              BIGSERIAL PRIMARY KEY,
    sent_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    wallet_address  TEXT NOT NULL,
    token_mint      TEXT NOT NULL,
    token_symbol    TEXT,
    sol_amount      NUMERIC(20,9),
    wallet_score    NUMERIC(5,2),
    telegram_msg_id BIGINT
);

CREATE INDEX IF NOT EXISTS idx_alerts_wallet ON alerts_sent (wallet_address, sent_at DESC);

-- ── Paper Trading ─────────────────────────────────────────────────────────────

-- Open simulated positions (one row per active paper trade)
CREATE TABLE IF NOT EXISTS paper_positions (
    id                  BIGSERIAL PRIMARY KEY,
    wallet_address      TEXT NOT NULL,
    token_mint          TEXT NOT NULL,
    tier                INT NOT NULL CHECK (tier IN (1, 2)),
    entry_price_raw     NUMERIC(20,9),               -- precio real del wallet copiado (sin slippage)
    entry_price_sol     NUMERIC(20,9),               -- precio simulado que pagaríamos (+12% slippage)
    amount_sol          NUMERIC(20,9) NOT NULL,       -- SOL simulados apostados (2 o 0.5)
    token_amount        NUMERIC(30,9),               -- tokens simulados = amount_sol / entry_price_sol
    timestamp_wallet    TIMESTAMPTZ,                 -- block time de la tx original del wallet
    timestamp_bot       TIMESTAMPTZ NOT NULL,        -- cuando el bot detectó la compra
    delay_seconds       NUMERIC(10,2),               -- timestamp_bot - timestamp_wallet
    opened_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    current_price_sol   NUMERIC(20,9),               -- último precio raw (actualizado por SL monitor)
    last_price_check    TIMESTAMPTZ,
    UNIQUE (wallet_address, token_mint)              -- una posición por wallet+token
);

CREATE INDEX IF NOT EXISTS idx_paper_positions_wallet ON paper_positions (wallet_address);
CREATE INDEX IF NOT EXISTS idx_paper_positions_token  ON paper_positions (token_mint);

-- Closed simulated trades (full history with P&L)
CREATE TABLE IF NOT EXISTS paper_trades (
    id                  BIGSERIAL PRIMARY KEY,
    wallet_address      TEXT NOT NULL,
    token_mint          TEXT NOT NULL,
    tier                INT NOT NULL CHECK (tier IN (1, 2)),
    entry_price_raw     NUMERIC(20,9),               -- precio real de mercado al entrar
    entry_price_sol     NUMERIC(20,9),               -- precio simulado de entrada (+12% slippage)
    exit_price_raw      NUMERIC(20,9),               -- precio real de mercado al salir
    exit_price_sol      NUMERIC(20,9),               -- precio simulado de salida (-12% slippage)
    amount_sol          NUMERIC(20,9) NOT NULL,       -- SOL simulados apostados
    token_amount        NUMERIC(30,9),               -- tokens simulados = amount_sol / entry_price_sol
    timestamp_wallet    TIMESTAMPTZ,                 -- block time de la compra original del wallet
    timestamp_bot       TIMESTAMPTZ,                 -- cuando el bot detectó la compra
    delay_seconds       NUMERIC(10,2),
    opened_at           TIMESTAMPTZ,
    closed_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    pnl_sol_gross       NUMERIC(20,9),               -- PnL bruto: ejecución perfecta sin costes
    pnl_sol             NUMERIC(20,9),               -- PnL neto: con slippage + fees (= pnl_sol_net)
    fees_sol            NUMERIC(20,9),               -- fees totales en SOL (2 × $0.50 convertido)
    pnl_pct             NUMERIC(10,6),               -- exit_sim / entry_sim - 1.0
    close_reason        TEXT CHECK (
                            close_reason IN ('sell_detected', 'stop_loss', 'daily_stop_loss')
                        )
);

CREATE INDEX IF NOT EXISTS idx_paper_trades_wallet   ON paper_trades (wallet_address, closed_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_trades_token    ON paper_trades (token_mint, closed_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_trades_closed   ON paper_trades (closed_at DESC);
CREATE INDEX IF NOT EXISTS idx_paper_trades_day      ON paper_trades (date_trunc('day', closed_at));

-- ── Wallet analysis ───────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS wallet_analysis (
    address                     TEXT PRIMARY KEY,
    pnl_total_sol               NUMERIC(20,9),
    win_rate                    NUMERIC(8,6),       -- 0.0–1.0
    copyable_rate               NUMERIC(8,6),       -- fraction of trades with hold > 45s
    avg_trade_duration_seconds  INTEGER,
    avg_entry_sol               NUMERIC(20,9),
    best_month_pnl              NUMERIC(20,9),
    worst_month_pnl             NUMERIC(20,9),
    consistency_score           NUMERIC(8,4),       -- 0–100, % of months profitable
    recommendation              TEXT CHECK (
                                    recommendation IN (
                                        'TIER_1', 'TIER_2', 'IGNORE', 'INSUFFICIENT_DATA', 'LIMITED_DATA'
                                    )
                                ),
    analyzed_at                 TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wallet_analysis_rec  ON wallet_analysis (recommendation);
CREATE INDEX IF NOT EXISTS idx_wallet_analysis_copy ON wallet_analysis (copyable_rate DESC NULLS LAST);
CREATE INDEX IF NOT EXISTS idx_wallet_analysis_wr   ON wallet_analysis (win_rate DESC NULLS LAST);

-- ── Migración para DBs existentes (ExecutionSimulator — 2026-04-04) ───────────
-- Ejecutar solo si la DB ya existe y tiene las tablas paper_positions / paper_trades.

ALTER TABLE paper_positions
    ADD COLUMN IF NOT EXISTS entry_price_raw NUMERIC(20,9);

ALTER TABLE paper_trades
    ADD COLUMN IF NOT EXISTS entry_price_raw  NUMERIC(20,9),
    ADD COLUMN IF NOT EXISTS exit_price_raw   NUMERIC(20,9),
    ADD COLUMN IF NOT EXISTS pnl_sol_gross    NUMERIC(20,9),
    ADD COLUMN IF NOT EXISTS fees_sol         NUMERIC(20,9);

-- Nota: entry_price_sol en paper_positions pasa a ser el precio simulado (+12% slippage).
-- Los registros anteriores conservan entry_price_sol como precio bruto (entry_price_raw = NULL).

-- ── Migración estrategia SIGNAL_FILTER (2026-04-06) ──────────────────────────
-- Ejecutar solo si la DB ya existe con las tablas anteriores.

ALTER TABLE paper_positions
    ADD COLUMN IF NOT EXISTS tp1_taken BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE paper_trades DROP CONSTRAINT IF EXISTS paper_trades_close_reason_check;
ALTER TABLE paper_trades ADD CONSTRAINT paper_trades_close_reason_check
    CHECK (close_reason IN (
        'sell_detected',      -- legacy: versión anterior copiaba sells
        'stop_loss',
        'daily_stop_loss',
        'take_profit_50',     -- cierre parcial 50% al llegar a +50%
        'take_profit_100',    -- cierre total del resto al llegar a +100%
        'timeout'             -- 4 horas sin llegar a TP ni SL
    ));
